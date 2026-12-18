// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.expressions.Expressions
import org.apache.iceberg.types.Types
import org.apache.iceberg.{
  DataFile,
  DataFiles,
  ExpireSnapshots,
  FileFormat,
  FileMetadata,
  PartitionSpec,
  Schema,
  SnapshotUpdate,
  SortOrder,
  Table,
  TableProperties
}

import java.nio.file.{Files, Path}
import java.time.{LocalDate, YearMonth, ZoneOffset}
import scala.jdk.CollectionConverters.*
import scala.util.{Random, Using}

/** A table written every way a production table is, for looking at its health (R17): metadata
  * only, no data file exists.
  *
  * Not a test. Built by hand:
  * {{{
  * sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.ProductionTable /tmp/prod"
  * }}}
  * makes `prod.events` under `/tmp/prod`, a year of one event a row, in the order it was written:
  *
  *   - two months backfilled by Spark under the first spec, `month(event_ts)`, unsorted, files of
  *     200–700 MiB; one of them compacted since (a `replace`);
  *   - the spec moved to `day(event_ts)`, and the table sorted by `event_ts`;
  *   - eight months of Spark's weekly appends, sorted and compacted to the target: 350–600 MiB;
  *   - two months written by a job whose target was 128 MiB, unsorted: 90–140 MiB;
  *   - ten days streamed by Flink, a commit an hour of 40 files of a few MiB, each a fast append,
  *     which merges no manifests; equality deletes twice a day for the first five;
  *   - thirty files of 1–3 GiB a backfill overwrote into old days, and deletion vectors on 1 500
  *     of Spark's files, 300 of them past 30 % of their rows – both while Flink streamed, between
  *     its fifth day and its sixth; each of those commits merges manifests, and none comes after,
  *     so the last five days' 120 manifests stay small and apart: more than
  *     `commit.manifest.min-count-to-merge`;
  *   - the oldest snapshots expired, so who wrote the oldest files is no longer known.
  *
  * A commit cannot be dated back, so all of them are seconds old: the table keeps snapshots a minute
  * (`history.expire.max-snapshot-age-ms`), and a minute after it is built most of them are past it.
  * 120 columns, so that Iceberg's writers keep bounds for the first 100 only.
  */
object ProductionTable:

  val id: TableIdentifier = TableIdentifier.of(Namespace.of("prod"), "events")

  private val MiB = 1024L * 1024
  private val Columns = 120

  val schema: Schema = Schema(
    (Types.NestedField.required(1, "event_ts", Types.TimestampType.withZone()) ::
      Types.NestedField.optional(2, "country", Types.StringType.get()) ::
      Types.NestedField.optional(3, "user_id", Types.LongType.get()) ::
      (4 to Columns).toList.map(i => Types.NestedField.optional(i, s"c$i", Types.LongType.get())))*
  )

  def main(args: Array[String]): Unit =
    args.toList match
      case dir :: Nil =>
        val path = Path.of(dir)
        if Files.exists(path) && Using.resource(Files.list(path))(_.findAny.isPresent) then
          System.err.println(s"${path.toString} already has contents. To rebuild it:  rm -rf ${path.toString}")
          sys.exit(1)
        val started = System.nanoTime
        val table = create(Files.createDirectories(path), LocalDate.now(ZoneOffset.UTC))
        val live = table.currentSnapshot.summary.asScala
        println(
          s"${table.location}: ${live.getOrElse("total-data-files", "?")} data files, " +
            s"${live.getOrElse("total-delete-files", "?")} delete files, ${table.snapshots.asScala.size.toString} " +
            s"snapshots kept, ${((System.nanoTime - started) / 1_000_000).toString} ms"
        )
      case _ =>
        System.err.println("usage: ProductionTable <directory>")
        sys.exit(1)

  def create(warehouse: Path, today: LocalDate): Table =
    val random = Random(17)
    Using.resource(Warehouse.open(warehouse)) { catalog =>
      catalog.createNamespace(id.namespace)
      val monthly = PartitionSpec.builderFor(schema).month("event_ts").build()
      val table = catalog
        .buildTable(id, schema)
        .withPartitionSpec(monthly)
        .withProperty(TableProperties.FORMAT_VERSION, "3")
        .withProperty(TableProperties.MAX_SNAPSHOT_AGE_MS, (60L * 1000).toString)
        .create()
      val first = today.minusDays(365)
      def day(n: Int) = first.plusDays(n.toLong)
      var serial = 0
      def file(partition: String, size: Long, order: SortOrder): DataFile =
        serial += 1
        DataFiles
          .builder(table.spec)
          .withPath(s"${table.location}/data/$partition/${serial.toString}.parquet")
          .withPartitionPath(partition)
          .withFormat(FileFormat.PARQUET)
          .withFileSizeInBytes(size)
          .withRecordCount((size / 600).max(1))
          .withSortOrder(order)
          .build()
      def between(low: Long, high: Long) = low + (random.nextDouble() * (high - low)).toLong
      def by[U <: SnapshotUpdate[U]](update: U, engine: String, version: String): U =
        update.set("engine-name", engine).set("engine-version", version)

      // Two months backfilled under month(event_ts), unsorted; one compacted since.
      val backfill = (0 until 60).toList.flatMap { n =>
        // A month's partition value is months since 1970-01, which is how its path spells it too.
        val month = YearMonth.from(day(n))
        val months = (month.getYear - 1970) * 12 + month.getMonthValue - 1
        List.fill(20)(file(s"event_ts_month=${months.toString}", between(200 * MiB, 700 * MiB), SortOrder.unsorted()))
      }
      backfill.grouped(600).foreach { files =>
        val append = by(table.newFastAppend(), "spark", "3.5.4")
        files.foreach(append.appendFile)
        append.commit()
      }
      val compacted = backfill.take(8)
      val rewrite = by(table.newRewrite(), "spark", "3.5.4")
      compacted.foreach(rewrite.deleteFile)
      rewrite.addFile(file(partitionOf(compacted.head), 1400 * MiB, SortOrder.unsorted())).commit()
      table.manageSnapshots().createTag("end-of-backfill", table.currentSnapshot.snapshotId).commit()

      // The spec moves to days, and the table is sorted from now on.
      table.updateSpec().removeField("event_ts_month").addField(Expressions.day("event_ts")).commit()
      table.replaceSortOrder().asc("event_ts").commit()
      val sorted = table.sortOrder
      def daily(n: Int) = s"event_ts_day=${day(n).toString}"

      // Eight months of weekly appends, compacted to the target and sorted.
      val compactedWeeks = (60 until 300).grouped(7).toList.map { days =>
        val append = by(table.newFastAppend(), "spark", "3.5.4")
        val files = days.toList.flatMap(n => List.fill(25)(file(daily(n), between(350 * MiB, 600 * MiB), sorted)))
        files.foreach(append.appendFile)
        append.commit()
        files
      }

      // Two months by a job whose target was 128 MiB, unsorted.
      val smallTarget = (300 until 355).grouped(7).toList.map { days =>
        val append = by(table.newFastAppend(), "spark", "3.5.4")
        val files =
          days.toList.flatMap(n => List.fill(100)(file(daily(n), between(90 * MiB, 140 * MiB), SortOrder.unsorted())))
        files.foreach(append.appendFile)
        append.commit()
        files
      }

      // Ten days streamed: a fast append an hour, 40 files of a few MiB, and equality deletes twice
      // a day while the job wrote them.
      def stream(days: Range, equalityDeletes: Boolean) = for n <- days; hour <- 0 until 24 do
        val append = by(table.newFastAppend(), "flink", "1.19.1")
        List
          .fill(40)(
            file(
              daily(n),
              (math.exp(random.nextGaussian() * 0.8) * 2 * MiB).toLong.max(64 * 1024),
              SortOrder.unsorted()
            )
          )
          .foreach(append.appendFile)
        append.commit()
        if equalityDeletes && hour % 12 == 11 then
          by(table.newRowDelta(), "flink", "1.19.1")
            .addDeletes(
              FileMetadata
                .deleteFileBuilder(table.spec)
                .ofEqualityDeletes(3)
                .withPath(s"${table.location}/data/${daily(n)}/eq-${hour.toString}.parquet")
                .withPartitionPath(daily(n))
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(between(64 * 1024, 512 * 1024))
                .withRecordCount(between(100, 5000))
                .build()
            )
            .commit()
      stream(355 until 360, equalityDeletes = true)

      // A backfill overwrote thirty giant files into old days.
      val overwrite = by(table.newOverwrite(), "spark", "3.5.4")
      (0 until 30).foreach(i => overwrite.addFile(file(daily(100 + i * 5), between(1024 * MiB, 3072 * MiB), sorted)))
      overwrite.commit()

      // Deletion vectors on 1 500 of Spark's files: 300 of them delete 30 % of the rows or more.
      val spark = (compactedWeeks ++ smallTarget).flatten
      val deletes = by(table.newRowDelta(), "spark", "3.5.4")
      random.shuffle(spark).take(1500).zipWithIndex.foreach { (data, i) =>
        val share = if i < 300 then 0.3 + random.nextDouble() * 0.6 else random.nextDouble() * 0.2
        deletes.addDeletes(
          FileMetadata
            .deleteFileBuilder(table.specs.get(data.specId))
            .ofPositionDeletes()
            .withPath(s"${table.location}/data/dv-${(i / 50).toString}.puffin")
            .withPartition(data.partition)
            .withFormat(FileFormat.PUFFIN)
            .withFileSizeInBytes(64 * 1024)
            .withRecordCount((data.recordCount * share).toLong.max(1))
            .withReferencedDataFile(data.location)
            .withContentOffset(4L + (i % 50) * 1024L)
            .withContentSizeInBytes(1024)
            .build()
        )
      }
      deletes.commit()

      // The last five days streamed with no commit that merges manifests after them.
      stream(360 until 365, equalityDeletes = false)

      // The oldest snapshots expired, their files kept: who wrote the backfill is no longer known.
      table
        .expireSnapshots()
        .retainLast(table.snapshots.asScala.size - 40)
        .expireOlderThan(System.currentTimeMillis + 1)
        .cleanupLevel(ExpireSnapshots.CleanupLevel.NONE)
        .commit()
      table.refresh()
      table
    }

  private def partitionOf(file: DataFile): String =
    file.location.split('/').dropRight(1).last
