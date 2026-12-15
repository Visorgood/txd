// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.orc

import io.github.visorgood.txd.*
import org.apache.orc.CompressionKind

import java.nio.file.{Files, NoSuchFileException, Path}
import java.util.Comparator
import scala.collection.mutable.ListBuffer

/** `Orc.tail`, `Orc.stripe` and `Orc.rowIndex`, on files orc-core writes here, read through plain
  * local storage.
  *
  * No table format anywhere: what Iceberg's ORC files look like inside is the app module's test.
  */
class OrcSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized
  private var path: Path = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    dir = Files.createTempDirectory("txd-orc")
    path = Written.write(dir)

  override def afterAll(): Unit =
    Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(Files.delete)

  private lazy val tail = Orc.tail(LocalStorage, path.toString)
  private def column(name: String) = tail.columns.find(_.name == name).get

  /** A column's row index in a stripe, as the explorer reads it: the stripe's footer, then it. */
  private def rowIndex(file: Path, read: OrcTail, ordinal: Int, column: Int): Vector[RowIndexEntry] =
    val footer = Orc.stripe(LocalStorage, file.toString, read, ordinal)
    Orc.rowIndex(LocalStorage, file.toString, read, ordinal, footer.rowIndexOf(column).get)

  test("stripes add up to the file's rows, and each starts where the last one ended") {
    assertEquals(tail.rowCount, Written.Rows.toLong)
    assert(tail.stripes.size > 1, tail.stripes.map(_.rowCount))
    assertEquals(tail.stripes.map(_.rowCount).sum, Written.Rows.toLong)
    assertEquals(tail.stripes.map(_.firstRow), tail.stripes.scanLeft(0L)(_ + _.rowCount).init)
    // The first stripe starts right after the leading magic, `ORC`.
    assertEquals(tail.stripes.head.offset, 3L)
    tail.stripes.zip(tail.stripes.tail).foreach((a, b) => assertEquals(b.offset, a.offset + a.length))
  }

  test("the file is the magic, the stripes, the metadata, the footer, the postscript and its length") {
    val stripes = tail.stripes.map(_.length).sum
    assertEquals(tail.fileSize, Files.size(path))
    assertEquals(
      3 + stripes + tail.metadataLength + tail.footerLength + tail.postscriptLength + 1,
      tail.fileSize
    )
    assertEquals(tail.contentLength, 3 + stripes)
  }

  test("the postscript says how the tail is compressed, and the writer says who it is") {
    assertEquals(tail.compression, "ZLIB")
    assertEquals(tail.fileVersion, "0.12")
    assertEquals(tail.writer, "ORC_JAVA")
    assert(tail.softwareVersion.exists(_.startsWith("ORC Java")), tail.softwareVersion)
    assertEquals(tail.rowIndexStride, Written.Stride)
  }

  test("every type is a column, numbered in pre-order, with ORC's own path and its attributes") {
    def id(n: Int) = Map(Written.IdAttribute -> n.toString)
    assertEquals(
      tail.columns.map(c => (c.id, c.name, c.attributes, c.typeName)),
      Vector(
        (0, "", Map.empty[String, String], "struct"),
        (1, "id", id(1), "bigint"),
        (2, "name", id(2), "string"),
        (3, "seen", id(3), "timestamp with local time zone"),
        (4, "tags", id(4), "array"),
        (5, "tags._elem", id(5), "string"),
        (6, "address", id(6), "struct"),
        (7, "address.city", id(7), "string")
      )
    )
    assertEquals(
      tail.columns.map(_.parent),
      Vector(None, Some(0), Some(0), Some(0), Some(0), Some(4), Some(0), Some(6))
    )
  }

  test("nulls are the rows less the values, except below a list, where values are per element") {
    val name = column("name").stats
    assertEquals((name.values, name.hasNull, name.nulls), (9000L, true, Some(1000L)))
    assertEquals(name.valuesWithNulls, Some(Written.Rows.toLong))
    // A null address is a null city, every seventh row, though the city itself was never null.
    val sevenths = (0 until Written.Rows).count(_ % 7 == 0).toLong
    val city = column("address.city").stats
    assertEquals((city.hasNull, city.nulls), (false, Some(sevenths)))
    assertEquals(column("address").stats.nulls, Some(sevenths))
    // Each row has i % 3 tags: their count is no row count, and nulls cannot be told from it.
    val elements = column("tags._elem").stats
    assertEquals(elements.values, (0 until Written.Rows).map(_ % 3).sum.toLong)
    assertEquals(elements.nulls, None)
  }

  test("bounds are rendered in each column's own type") {
    val id = column("id").stats
    assertEquals((id.min, id.max), (Some("0"), Some((Written.Rows - 1).toString)))
    assertEquals(id.sum, Some(Render.count((0 until Written.Rows).map(_.toLong).sum)))
    val seen = column("seen").stats
    val start = java.time.Instant.parse("2026-09-01T00:00:00Z")
    assertEquals(
      (seen.min, seen.max),
      (Some(start.toString), Some(start.plusSeconds((Written.Rows - 1) * 60L).toString))
    )
    assertEquals(column("name").stats.min, Some("person 1"))
    assertEquals(column("address.city").stats.max, Some("London"))
    assertEquals(column("tags").stats.min, None)
  }

  test("a string column's sum is its strings' length in bytes, as UTF-8, not in characters") {
    // "person 1" … "person 10000", where not null: ASCII, so a byte a character.
    val bytes = (0 until Written.Rows).filter(_ % 10 != 9).map(i => s"person ${(i + 1).toString}".length.toLong).sum
    assertEquals(column("name").stats.sum, Some(s"${Render.bytes(bytes)} in UTF-8"))
  }

  test("each stripe's statistics bound its own rows only") {
    val ids = tail.stripes.map(s => s.columns(1))
    val bounds = ids.map(s => (s.min.get.toLong, s.max.get.toLong))
    assertEquals(bounds.head._1, 0L)
    assertEquals(bounds.last._2, (Written.Rows - 1).toLong)
    bounds.zip(bounds.tail).foreach { case ((_, max), (min, _)) => assertEquals(min, max + 1) }
    tail.stripes.foreach(s => assertEquals(s.columns(0).values, s.rowCount))
  }

  private lazy val first = Orc.stripe(LocalStorage, path.toString, tail, 0)

  test("a stripe's streams fill it: the index streams first, then the data") {
    val stripe = tail.stripes.head
    assertEquals(first.streams.map(_.length).sum, stripe.indexLength + stripe.dataLength)
    assertEquals(first.streams.filter(_.isIndex).map(_.length).sum, stripe.indexLength)
    assertEquals(first.streams.head.offset, stripe.offset)
    assert(first.streams.takeWhile(_.isIndex).size == first.streams.count(_.isIndex), first.streams)
    assert(first.streams.exists(s => s.column == 2 && s.kind == "BLOOM_FILTER_UTF8"), first.streams)
    assertEquals(first.encodings.size, tail.columns.size)
  }

  test("the row index has an entry per run of rows, each bounding its own run, the last one shorter") {
    val stripe = tail.stripes.last
    val entries = rowIndex(path, tail, stripe.ordinal, 1)
    assert(stripe.rowCount % Written.Stride != 0, tail.stripes.map(_.rowCount))
    assertEquals(entries.size.toLong, (stripe.rowCount + Written.Stride - 1) / Written.Stride)
    assertEquals(entries.map(_.rows).sum, stripe.rowCount)
    assertEquals(entries.last.rows, stripe.rowCount % Written.Stride)
    assertEquals(entries.map(_.firstRow), entries.indices.map(_ * Written.Stride.toLong).toVector)
    entries.foreach(e => assertEquals(e.stats.min.map(_.toLong), Some(stripe.firstRow + e.firstRow)))
    assertEquals(rowIndex(path, tail, stripe.ordinal, 2).map(_.stats.nulls.get).sum, stripe.columns(2).nulls.get)
  }

  test("every codec's tail and row index read the same way") {
    List(CompressionKind.NONE, CompressionKind.ZLIB, CompressionKind.SNAPPY, CompressionKind.LZ4, CompressionKind.ZSTD)
      .foreach { kind =>
        val written = Written.write(dir, kind, s"people-${kind.toString}.orc")
        val read = Orc.tail(LocalStorage, written.toString)
        assertEquals(read.compression, kind.toString)
        assertEquals(read.rowCount, Written.Rows.toLong)
        assertEquals(
          rowIndex(written, read, read.stripes.size - 1, 1).map(_.rows).sum,
          read.stripes.last.rowCount,
          kind
        )
      }
  }

  test("a size the table got wrong is put right by the store; a file that is not ORC is corrupt") {
    val read = Orc.tail(LocalStorage, path.toString, Some(Files.size(path) - 10))
    assertEquals(read.fileSize, Files.size(path))
    val text = dir.resolve("not.orc")
    Files.writeString(text, "a plain text file, long enough to have an end")
    val failure = intercept[FailureException](Orc.tail(LocalStorage, text.toString)).failure
    failure match
      case Failure.Corrupt(_, detail) => assert(detail.startsWith("not an ORC file"), detail)
      case other => fail(other.toString)
    intercept[NoSuchFileException](Orc.tail(LocalStorage, dir.resolve("missing.orc").toString))
  }

  /** A copy of the file, cut or overwritten. */
  private def damaged(name: String)(change: Array[Byte] => Array[Byte]): Path =
    Files.write(dir.resolve(name), change(Files.readAllBytes(path)))

  private def corrupt(read: => Any): String =
    intercept[FailureException](read).failure match
      case Failure.Corrupt(_, detail) => detail
      case other => fail(s"not Corrupt: ${other.toString}")

  test("a file cut short is corrupt, not a store that failed: at the table's size and at its own") {
    val size = Files.size(path)
    // One byte short: the magic is still where the table's size puts it; the length after it is not.
    val lastByte = damaged("cut-1.orc")(_.dropRight(1))
    assert(corrupt(Orc.tail(LocalStorage, lastByte.toString, Some(size))).startsWith("its tail does not parse"))
    assert(corrupt(Orc.tail(LocalStorage, lastByte.toString)).startsWith("its tail does not parse"))
    // Half of it: the start still says ORC, the end says nothing.
    val half = damaged("cut-half.orc")(bytes => bytes.take(bytes.length / 2))
    assert(corrupt(Orc.tail(LocalStorage, half.toString, Some(size))).startsWith("its tail does not parse"))
  }

  test("a stripe footer that does not parse is corrupt, and names the stripe") {
    val plain = Written.write(dir, CompressionKind.NONE, "plain.orc")
    val read = Orc.tail(LocalStorage, plain.toString)
    val stripe = read.stripes.head
    // Zeros: protobuf has no field 0, so the first byte already fails.
    val zeroed = dir.resolve("zeroed-footer.orc")
    val bytes = Files.readAllBytes(plain)
    java.util.Arrays.fill(bytes, stripe.footerOffset.toInt, (stripe.footerOffset + stripe.footerLength).toInt, 0.toByte)
    Files.write(zeroed, bytes)
    val detail = corrupt(Orc.stripe(LocalStorage, zeroed.toString, read, 0))
    assert(detail.startsWith("stripe 0's footer does not parse"), detail)
  }

  /** A store that records every stretch read through it. */
  private final class Recording extends Storage:
    val opened = ListBuffer.empty[String]
    val reads = ListBuffer.empty[(Long, Long)]
    def length(path: String): Long = LocalStorage.length(path)
    def list(prefix: String): Iterator[FileInfo] = LocalStorage.list(prefix)
    def open(path: String): SeekableInputStream =
      val inner = LocalStorage.open(path)
      opened += path
      new SeekableInputStream:
        def read(): Int =
          val at = inner.position
          val byte = inner.read()
          if byte >= 0 then reads += (at -> (at + 1))
          byte
        override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
          val at = inner.position
          val n = inner.read(bytes, offset, length)
          if n > 0 then reads += (at -> (at + n))
          n
        override def close(): Unit = inner.close()
        def position: Long = inner.position
        def seek(position: Long): Unit = inner.seek(position)

  test("the tail is two requests at the end; a stripe, its footer; a column, its row index: no data") {
    val size = Files.size(path)
    val tailed = Recording()
    val read = Orc.tail(tailed, path.toString, Some(size))
    // The four bytes that say the file ends as ORC, then ORC's own read of its tail.
    assertEquals(tailed.opened.size, 2)
    assertEquals(tailed.reads.head, (size - 4) -> size)
    assert(tailed.reads.forall(_._1 >= size - 16384), tailed.reads)

    val stripe = read.stripes(1)
    val footered = Recording()
    val footer = Orc.stripe(footered, path.toString, read, 1)
    assertEquals(footered.opened.size, 1)
    assertEquals(
      footered.reads.map(_._1).min -> footered.reads.map(_._2).max,
      stripe.footerOffset -> (stripe.footerOffset + stripe.footerLength)
    )

    val indexed = Recording()
    val stream = footer.rowIndexOf(2).get
    val _ = Orc.rowIndex(indexed, path.toString, read, 1, stream)
    assertEquals(indexed.opened.size, 1)
    assertEquals(
      indexed.reads.map(_._1).min -> indexed.reads.map(_._2).max,
      stream.offset -> (stream.offset + stream.length)
    )
    // Neither touched the stripe's data, nor any other column's index or its bloom filters.
    val data = stripe.offset + stripe.indexLength
    assert((footered.reads ++ indexed.reads).forall((from, to) => to <= data || from >= data + stripe.dataLength))
  }
