// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import munit.ScalaCheckSuite
import org.apache.iceberg.types.Types
import org.apache.iceberg.{PartitionData, PartitionSpec, Schema}
import org.scalacheck.Prop.forAll
import org.scalacheck.{Gen, Prop}

import java.nio.{ByteBuffer, ByteOrder}
import java.time.{Duration, Instant}

/** The pure cores the reads were split around, over every input: partition keys, partition
  * totals, a storage report, a Puffin file's tail, a location's spellings. No table, no storage.
  */
class IcebergProperties extends ScalaCheckSuite:

  // -- partition keys ----------------------------------------------------------------

  private val spec = PartitionSpec
    .builderFor(Schema(Types.NestedField.optional(1, "c", Types.StringType.get())))
    .identity("c")
    .build()

  private def keyOf(value: String | Null): PartitionKey =
    val data = PartitionData(spec.partitionType)
    data.set(0, value)
    Decode.key(spec, data)

  /** Values a partition path spells alike: null and the string "null", and the empty string. */
  private val partitionValue: Gen[String | Null] =
    Gen.frequency(3 -> Gen.const(null), 3 -> Gen.const("null"), 1 -> Gen.const(""), 3 -> Gen.alphaNumStr)

  property("two partitions have one key only if their values are the same: null is not \"null\"") {
    forAll(partitionValue, partitionValue)((a, b) => (keyOf(a) == keyOf(b)) == (a == b))
  }

  // -- partition totals ----------------------------------------------------------------

  private val totals: Gen[PartitionTotals] =
    for
      counts <- Gen.listOfN(5, Gen.choose(0, 1000))
      sizes <- Gen.listOfN(3, Gen.choose(0L, 1L << 40))
    yield PartitionTotals(counts(0), sizes(0), sizes(1), counts(1), counts(2), counts(3), sizes(2), counts(4).toLong)

  property("totals add up as a monoid: empty changes nothing, and the grouping does not matter") {
    forAll(totals, totals, totals) { (a, b, c) =>
      (PartitionTotals.empty |+| a) == a && (a |+| PartitionTotals.empty) == a && ((a |+| b) |+| c) == (a |+| (b |+| c))
    }
  }

  property("the table's total is its partitions' totals added up") {
    forAll(Gen.listOf(totals)) { all =>
      val partitions = all.zipWithIndex.map((t, i) =>
        PartitionSummary(PartitionKey(0, PartitionTuple(Vector[Any](i.toString))), Nil, t)
      )
      val index = PartitionIndex(Some(1L), Map.empty, partitions.toVector, Map.empty)
      index.total.dataFiles == all.map(_.dataFiles).sum &&
      index.total.recordCount == all.map(_.recordCount).sum &&
      index.total.deleteFiles == all.map(_.deleteFiles).sum
    }
  }

  // -- a storage report ---------------------------------------------------------------

  private val location = "s3://lake/t"
  private val now = Instant.parse("2026-12-12T12:00:00Z")
  private val olderThan = Duration.ofDays(3)

  /** A file under the table or elsewhere; the same file may be spelled `s3a://`. */
  private val path: Gen[String] =
    for
      under <- Gen.frequency(9 -> true, 1 -> false)
      name <- Gen.choose(0, 40).map(i => s"f$i.parquet")
    yield if under then s"$location/data/$name" else s"s3://lake/elsewhere/$name"

  private val named: Gen[Vector[NamedFile]] =
    Gen.listOf(Gen.zip(Gen.oneOf(NamedFile.Kind.values.toSeq), path)).map(_.map(NamedFile(_, _)).toVector)

  private val listed: Gen[Vector[StoredFile]] =
    Gen
      .listOf(
        for
          at <- path.suchThat(_.startsWith(location))
          spelled <- Gen.frequency(9 -> at, 1 -> at.replace("s3://", "s3a://"))
          size <- Gen.choose(0L, 1L << 30)
          age <- Gen.option(Gen.choose(0L, Duration.ofDays(10).toMillis))
        yield StoredFile(spelled, size, age.map(now.toEpochMilli - _))
      )
      // Storage lists each object once.
      .map(_.distinctBy(file => StorageLocation(file.path).path).toVector)

  private def report(named: Vector[NamedFile], listed: Vector[StoredFile]) =
    StorageReport.compare(location, named, None, listed.iterator, now, olderThan)

  property("every listed file is counted, and is exactly one of: named, an orphan, younger, spelled otherwise") {
    forAll(named, listed) { (named, listed) =>
      val r = report(named, listed)
      r.listed == listed.size && r.listedBytes == listed.map(_.size).sum &&
      r.referenced + r.orphans.size + r.recent.size + r.mismatched.size == listed.size
    }
  }

  property("missing is what the metadata names under the table that storage does not list") {
    forAll(named, listed) { (named, listed) =>
      val r = report(named, listed)
      val stored = listed.map(file => StorageLocation(file.path).path).toSet
      val expected = named
        .filter(file => file.path.startsWith(location) && !stored(StorageLocation(file.path).path))
        .map(_.path)
        .toSet
      r.missing.map(_.path).toSet == expected && r.outside.forall(!_.path.startsWith(location))
    }
  }

  property("an orphan is older than the threshold, a younger file is not; neither is named") {
    forAll(named, listed) { (named, listed) =>
      val r = report(named, listed)
      val cutoff = now.minus(olderThan).toEpochMilli
      val names = named.map(file => StorageLocation(file.path).path).toSet
      r.orphans.forall(file => file.modifiedMs.forall(_ < cutoff) && !names(StorageLocation(file.path).path)) &&
      r.recent.forall(file => file.modifiedMs.exists(_ >= cutoff) && !names(StorageLocation(file.path).path))
    }
  }

  // -- a Puffin file's tail -------------------------------------------------------------

  private def tailOf(payload: Int, flags: Byte, magic: String): Array[Byte] =
    val buffer = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN)
    buffer.putInt(payload).put(flags).put(0.toByte).put(0.toByte).put(0.toByte).put(magic.getBytes("US-ASCII"))
    buffer.array

  property("a tail ending in PFA1 says the footer's size and whether it is compressed; any other, why not") {
    forAll(Gen.choose(0, Int.MaxValue), Gen.choose(0, 255).map(_.toByte), Gen.oneOf("PFA1", "PAR1", "PFA0")) {
      (payload, flags, magic) =>
        val read = PuffinReads.tail(tailOf(payload, flags, magic), length = 1000)
        if magic == "PFA1" then read == Right((payload.toLong + 16, (flags & 1) != 0))
        else read.left.exists(_.contains(magic))
    }
  }

  property("a file too short for a Puffin file is said to be, whatever its last bytes") {
    forAll(Gen.choose(0L, 19L))(length => PuffinReads.tail(tailOf(1, 0, "PFA1"), length).isLeft)
  }

  // -- a location's spellings ---------------------------------------------------------------

  property("one local file, however spelled, is one location; s3a and s3n are s3") {
    val segment = Gen.alphaNumStr.suchThat(_.nonEmpty)
    forAll(Gen.nonEmptyListOf(segment), segment) { (dirs, bucket) =>
      val path = dirs.mkString("/", "/", "")
      val local = List(path, s"file:$path", s"file://$path", path.replace("/", "//")).map(StorageLocation(_))
      val stores = List("s3", "s3a", "s3n").map(scheme => StorageLocation(s"$scheme://$bucket$path"))
      Prop(local.distinct.size == 1) && Prop(stores.forall(_.sameStore(stores.head))) &&
      Prop(stores.map(_.path).distinct.size == 1)
    }
  }
