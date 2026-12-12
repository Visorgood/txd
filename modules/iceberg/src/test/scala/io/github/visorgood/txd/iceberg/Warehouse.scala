// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.{
  DataFile,
  DataFiles,
  DeleteFile,
  FileFormat,
  FileMetadata,
  GenericBlobMetadata,
  GenericStatisticsFile,
  PartitionData,
  PartitionSpec,
  PartitionStatsHandler,
  Schema,
  Snapshot,
  SortOrder,
  Table,
  TableProperties
}
import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.data.parquet.GenericParquetWriter
import org.apache.iceberg.data.{GenericRecord, Record}
import org.apache.iceberg.deletes.PositionDelete
import org.apache.iceberg.expressions.{Expressions, Literal}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.parquet.Parquet as IcebergParquet
import org.apache.iceberg.puffin.{Blob, Puffin}
import org.apache.iceberg.types.Types

import java.nio.ByteBuffer
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path}
import java.time.{Duration, Instant, OffsetDateTime, ZoneOffset}
import java.util.Comparator
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Builds a throwaway Hadoop catalog on the local filesystem.
  *
  * To get a warehouse you can point the CLI at by hand:
  * {{{
  * sbt "Test/runMain io.github.visorgood.txd.Warehouse /tmp/wh"
  * }}}
  */
object Warehouse:

  /** Namespace levels paired with the tables created inside them, in creation order.
    *
    * Nested (`prod.events`) and flat (`staging`) namespaces are both present because
    * HadoopCatalog treats them as directories and the difference has bitten us before.
    */
  val layout: List[(List[String], List[String])] = List(
    List("prod") -> Nil,
    List("prod", "events") -> List("clicks", "impressions"),
    List("staging") -> List("raw", "events_v3", "pageviews")
  )

  /** The one table that carries a partition spec, a sort order and properties.
    *
    * The others are left bare so that both shapes are covered – `describe` has to render an
    * unpartitioned, unsorted table without properties just as readably.
    */
  val configured: TableIdentifier =
    TableIdentifier.of(Namespace.of("prod", "events"), "clicks")

  /** A format v3 table that has been deleted from under merge-on-read: see [[writeWithDeletes]]. */
  val lineage: TableIdentifier =
    TableIdentifier.of(Namespace.of("staging"), "events_v3")

  /** The one table whose files exist: real Parquet, written by Iceberg. See [[writeParquet]]. */
  val parquet: TableIdentifier =
    TableIdentifier.of(Namespace.of("staging"), "pageviews")

  /** A table whose metadata has a past: schema, spec and sort-order changes, a rollback and
    * statistics files. See [[writeEvolution]].
    */
  val evolved: TableIdentifier =
    TableIdentifier.of(Namespace.of("staging"), "raw")

  /** A table left with no spec, no sort order and no properties of its own. */
  val plain: TableIdentifier =
    TableIdentifier.of(Namespace.of("prod", "events"), "impressions")

  val schema: Schema = new Schema(
    Types.NestedField.required(1, "id", Types.LongType.get()),
    Types.NestedField.optional(2, "event_ts", Types.TimestampType.withZone()),
    Types.NestedField.optional(3, "country", Types.StringType.get())
  )

  private def specOf(s: Schema) =
    PartitionSpec.builderFor(s).day("event_ts").identity("country").build()

  private def sortOrderOf(s: Schema) =
    SortOrder.builderFor(s).asc("country").desc("event_ts").build()

  /** Real Iceberg property names, so the values mean something to `diagnose` later. */
  val properties: Map[String, String] = Map(
    "write.target-file-size-bytes" -> "134217728",
    "history.expire.max-snapshot-age-ms" -> "604800000"
  )

  def open(warehouse: Path): HadoopCatalog =
    val catalog = new HadoopCatalog()
    catalog.setConf(new Configuration())
    catalog.initialize("test", Map("warehouse" -> warehouse.toString).asJava)
    catalog

  /** Creates the namespaces and tables of [[layout]] under an existing directory. */
  def populate(warehouse: Path): Unit =
    Using.resource(open(warehouse)) { catalog =>
      for (levels, tables) <- layout do
        val ns = Namespace.of(levels*)
        catalog.createNamespace(ns)
        for table <- tables do
          val id = TableIdentifier.of(ns, table)
          if id == configured then
            val table = catalog
              .buildTable(id, schema)
              .withPartitionSpec(specOf(schema))
              .withSortOrder(sortOrderOf(schema))
              .withProperties(properties.asJava)
              .create()
            appendFiles(table, day = "2026-09-06", count = 2)
            val firstSnapshot = table.currentSnapshot.snapshotId
            appendFiles(table, day = "2026-09-07", count = 3)
            addRefs(table, firstSnapshot)
          else if id == lineage then
            writeWithDeletes(catalog.buildTable(id, schema).withProperty(TableProperties.FORMAT_VERSION, "3").create())
          else if id == parquet then
            val table = createPageviews(catalog, id)
            val stats = PartitionStatsHandler.computeAndWriteStatsFile(table)
            table.updatePartitionStatistics().setPartitionStatistics(stats).commit()
            leaveOrphans(table)
          else if id == evolved then writeEvolution(catalog.createTable(id, schema))
          else
            // Discarded so this branch is Unit like the other; otherwise the loop element
            // type is inferred as `Unit | Table`.
            val _ = catalog.createTable(id, schema)
    }

  /** Commits metadata about data files that do not exist.
    *
    * Nothing reads those files: the counts and sizes `R3` reports come from the totals Iceberg
    * keeps in each snapshot summary. This gives the fixture real snapshots without a Parquet
    * writer, which would mean two more dependencies.
    */
  private def appendFiles(table: Table, day: String, count: Int): Unit =
    val append = table.newAppend()
    for i <- 0 until count do
      append.appendFile(
        DataFiles
          .builder(table.spec)
          .withPath(s"${table.location}/data/$day-$i.parquet")
          .withPartitionPath(s"event_ts_day=$day/country=US")
          .withFileSizeInBytes((i + 1) * 4L * 1024 * 1024)
          .withRecordCount((i + 1) * 10_000L)
          .withFormat(FileFormat.PARQUET)
          .build()
      )
    append.commit()

  /** Three commits that leave a v3 table with deletes of every kind it can carry.
    *
    *   1. append two data files, 10 000 and 20 000 rows;
    *   1. delete 5 rows of the first through a deletion vector – what `DELETE` does under
    *      merge-on-read in v3;
    *   1. add a one-row data file, a deletion vector for 1 row of the second file and an
    *      equality-delete file with 3 predicates – what an `UPDATE` plus a streaming upsert leave.
    *
    * As in [[appendFiles]], nothing here is read: a deletion vector's offset and length point
    * into a Puffin file that does not exist, and the summary counts come from the record counts
    * given below.
    */
  private def writeWithDeletes(table: Table): Unit =
    val first = unpartitionedFile(table, "first", 10_000)
    val second = unpartitionedFile(table, "second", 20_000)
    table.newAppend().appendFile(first).appendFile(second).commit()
    table.newRowDelta().addDeletes(deletionVector(table, first, deleted = 5)).commit()
    table
      .newRowDelta()
      .addRows(unpartitionedFile(table, "third", 1))
      .addDeletes(deletionVector(table, second, deleted = 1))
      .addDeletes(
        FileMetadata
          .deleteFileBuilder(table.spec)
          .ofEqualityDeletes(schema.findField("id").fieldId)
          .withPath(s"${table.location}/data/eq-deletes.parquet")
          .withFormat(FileFormat.PARQUET)
          .withFileSizeInBytes(1024)
          .withRecordCount(3)
          .build()
      )
      .commit()
    // A v3 column default, added after the files: what they read as for it, and what a writer
    // fills in when given nothing.
    table.updateSchema().addColumn("region", Types.StringType.get(), Literal.of("eu")).commit()

  /** Changes that leave `metadata.json` with a past to show:
    *
    *   1. append two files under the first schema;
    *   1. add `url` and `visits int` (schema 1); rename `country` to `country_code` and widen
    *      `visits` to `long` (schema 2); drop `url` (schema 3);
    *   1. partition by `day(event_ts)` (spec 1) and sort by `event_ts` (sort order 1);
    *   1. overwrite one of the first two files with a new one – the manifest that held them is
    *      rewritten, the one deleted and the other existing – then append another, and roll
    *      `main` back to the overwrite;
    *   1. a statistics file for each of those two snapshots: one current, one not.
    *
    * The data files do not exist, as in [[appendFiles]]; the statistics files do.
    */
  private def writeEvolution(table: Table): Unit =
    val before = unpartitionedFile(table, "before", 100)
    table.newAppend().appendFile(before).appendFile(unpartitionedFile(table, "before-kept", 100)).commit()
    table.updateSchema().addColumn("url", Types.StringType.get()).addColumn("visits", Types.IntegerType.get()).commit()
    table.updateSchema().renameColumn("country", "country_code").updateColumn("visits", Types.LongType.get()).commit()
    table.updateSchema().deleteColumn("url").commit()
    table.updateSpec().addField(Expressions.day("event_ts")).commit()
    table.replaceSortOrder().asc("event_ts").commit()
    def dayFile(day: String) =
      DataFiles
        .builder(table.spec)
        .withPath(s"${table.location}/data/event_ts_day=$day/$day.parquet")
        .withPartitionPath(s"event_ts_day=$day")
        .withFileSizeInBytes(4096)
        .withRecordCount(100)
        .withFormat(FileFormat.PARQUET)
        .build()
    table.newOverwrite().deleteFile(before).addFile(dayFile("2026-09-07")).commit()
    val kept = table.currentSnapshot
    table.newAppend().appendFile(dayFile("2026-09-08")).commit()
    val rolledBack = table.currentSnapshot
    table.manageSnapshots().rollbackTo(kept.snapshotId).commit()
    List(kept, rolledBack).foreach(addStatistics(table, _))

  /** A Puffin file with one blob of the kind engines write for distinct counts. The sketch is a
    * stand-in: nothing here reads it, only the metadata that points at it.
    */
  private[iceberg] def addStatistics(table: Table, snapshot: Snapshot): Unit =
    val path = s"${table.location}/metadata/stats-${snapshot.snapshotId}.puffin"
    val writer = Puffin.write(table.io.newOutputFile(path)).createdBy("txd fixture").build()
    Using.resource(writer)(
      _.add(
        Blob(
          "apache-datasketches-theta-v1",
          List(Integer.valueOf(1)).asJava,
          snapshot.snapshotId,
          snapshot.sequenceNumber,
          ByteBuffer.wrap(Array[Byte](1, 2, 3, 4))
        )
      )
    )
    table
      .updateStatistics()
      .setStatistics(
        GenericStatisticsFile(
          snapshot.snapshotId,
          path,
          writer.fileSize,
          writer.footerSize,
          GenericBlobMetadata.from(writer.writtenBlobsMetadata)
        )
      )
      .commit()

  /** What a failed write leaves under a table: files nothing names. Two old enough to call
    * orphans, one too new to tell from a commit still being written.
    */
  private def leaveOrphans(table: Table): Unit =
    val root = Path.of(table.location.stripPrefix("file:"))
    def leave(relative: String, bytes: Int, age: Duration): Unit =
      val file = Files.write(
        Files.createDirectories(root.resolve(relative).getParent).resolve(root.resolve(relative).getFileName),
        Array.fill[Byte](bytes)(0)
      )
      Files.setLastModifiedTime(file, FileTime.from(Instant.now.minus(age))): Unit
    leave("data/country=DE/00000-9-failed.parquet", 2048, Duration.ofDays(10))
    leave("metadata/snap-0-1-failed.avro", 512, Duration.ofDays(10))
    leave("data/country=US/00001-in-flight.parquet", 1024, Duration.ZERO)

  private def unpartitionedFile(table: Table, name: String, rows: Long): DataFile =
    DataFiles
      .builder(table.spec)
      .withPath(s"${table.location}/data/$name.parquet")
      .withFileSizeInBytes(rows * 100)
      .withRecordCount(rows)
      .withFormat(FileFormat.PARQUET)
      .build()

  /** A DV is a position-delete file in Puffin format that names the one data file it applies to. */
  private def deletionVector(table: Table, target: DataFile, deleted: Long): DeleteFile =
    FileMetadata
      .deleteFileBuilder(table.spec)
      .ofPositionDeletes()
      .withPath(s"${table.location}/data/dv-${target.recordCount}.puffin")
      .withFormat(FileFormat.PUFFIN)
      .withFileSizeInBytes(256)
      .withRecordCount(deleted)
      .withReferencedDataFile(target.location)
      .withContentOffset(4)
      .withContentSizeInBytes(64)
      .build()

  val pageviews: Schema = new Schema(
    Types.NestedField.required(1, "id", Types.LongType.get()),
    Types.NestedField.optional(2, "event_ts", Types.TimestampType.withZone()),
    Types.NestedField.optional(3, "country", Types.StringType.get()),
    Types.NestedField.optional(4, "url", Types.StringType.get())
  )

  /** Small enough that a few hundred rows make several row groups and pages.
    *
    * The size is checked every 10 to 50 rows rather than Iceberg's default of 100 to 10 000, or
    * the first check would come after the whole file. `url` keeps counts but no bounds, so the
    * per-column metrics mode shows up in the file's metrics. The bloom filter is on `id`:
    * parquet-mr skips it for a chunk whose pages are all dictionary-encoded, which `country` is.
    */
  val parquetProperties: Map[String, String] = Map(
    TableProperties.FORMAT_VERSION -> "2",
    TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES -> "2048",
    TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT -> "10",
    TableProperties.PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT -> "50",
    TableProperties.PARQUET_PAGE_ROW_LIMIT -> "50",
    s"${TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX}id" -> "true",
    // Without an expected NDV a filter takes the whole `bloom-filter-max-bytes`, 1 MiB by
    // default – per column, per row group – and would outweigh this fixture's data 500 to 1.
    s"${TableProperties.PARQUET_BLOOM_FILTER_COLUMN_NDV_PREFIX}id" -> "300",
    s"${TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX}url" -> "counts"
  )

  /** Four commits of real files across a partition-spec change.
    *
    *   1. append two files under spec 0, `identity(country)`: 600 rows for `DE`, 400 for `US`;
    *   1. delete two `DE` rows by equality on `id`;
    *   1. evolve the spec to `identity(country), day(event_ts)` – spec 1 – and append 300 `US`
    *      rows for 2026-09-07, every tenth with a null `url`;
    *   1. delete the first three rows of that file by position.
    *
    * So the table has three partitions under two specs, and one delete file of each Parquet kind.
    */
  /** `staging.pageviews` in any catalog: in this warehouse, or behind an S3 endpoint in a test.
    *
    * Every file goes through `table.io`, so whatever FileIO the catalog gives the table – local
    * files here, memory under an `s3://` location in `StorageSuite` – holds the result.
    */
  def createPageviews(catalog: org.apache.iceberg.catalog.Catalog, id: TableIdentifier): Table =
    val table = catalog
      .buildTable(id, pageviews)
      .withPartitionSpec(PartitionSpec.builderFor(pageviews).identity("country").build())
      .withProperties(parquetProperties.asJava)
      .create()
    writeParquet(table)
    table

  private def writeParquet(table: Table): Unit =
    val initial = table.spec
    val de =
      writeData(table, initial, "country=DE", "de", rows(600, "DE", firstId = 0, start = day(6), stepMinutes = 1))
    val us = writeData(
      table,
      initial,
      "country=US",
      "us",
      rows(400, "US", firstId = 1000, start = day(6).plusHours(8), stepMinutes = 2)
    )
    table.newAppend().appendFile(de).appendFile(us).commit()

    val ids = pageviews.select("id")
    val equality = IcebergParquet
      .writeDeletes(table.io.newOutputFile(s"${table.location}/data/country=DE/eq-deletes.parquet"))
      .forTable(table)
      .rowSchema(ids)
      .equalityFieldIds(pageviews.findField("id").fieldId)
      .createWriterFunc((schema, message) => GenericParquetWriter.create(schema, message))
      .withSpec(initial)
      .withPartition(DataFiles.data(initial, "country=DE"))
      .overwrite()
      .buildEqualityWriter[Record]()
    Using.resource(equality)(writer =>
      List(3L, 4L).foreach(id => writer.write(GenericRecord.create(ids).copy("id", id)))
    )
    table.newRowDelta().addDeletes(equality.toDeleteFile).commit()

    table.updateSpec().addField(Expressions.day("event_ts")).commit()
    val evolved = table.spec
    val partition = "country=US/event_ts_day=2026-09-07"
    val late = writeData(
      table,
      evolved,
      partition,
      "us-late",
      rows(300, "US", firstId = 2000, start = day(7), stepMinutes = 3, nullUrlEvery = 10)
    )
    table.newAppend().appendFile(late).commit()

    val positions = IcebergParquet
      .writeDeletes(table.io.newOutputFile(s"${table.location}/data/$partition/pos-deletes.parquet"))
      .setAll(table.properties)
      .withSpec(evolved)
      .withPartition(DataFiles.data(evolved, partition))
      .overwrite()
      .buildPositionWriter[Record]()
    Using.resource(positions)(writer =>
      (0L to 2L).foreach(pos => writer.write(PositionDelete.create[Record]().set(late.location, pos)))
    )
    table.newRowDelta().addDeletes(positions.toDeleteFile).commit()

  private def day(dayOfMonth: Int) = OffsetDateTime.of(2026, 9, dayOfMonth, 0, 0, 0, 0, ZoneOffset.UTC)

  private def rows(
      count: Int,
      country: String,
      firstId: Long,
      start: OffsetDateTime,
      stepMinutes: Int,
      nullUrlEvery: Int = 0
  ): Seq[Record] =
    val template = GenericRecord.create(pageviews)
    (0 until count).map { i =>
      val record = template.copy()
      record.setField("id", Long.box(firstId + i))
      record.setField("event_ts", start.plusMinutes(i.toLong * stepMinutes))
      record.setField("country", country)
      record.setField("url", if nullUrlEvery > 0 && i % nullUrlEvery == nullUrlEvery - 1 then null else s"/p/${i % 37}")
      record
    }

  private def writeData(table: Table, spec: PartitionSpec, partition: String, name: String, records: Seq[Record]) =
    val writer = IcebergParquet
      .writeData(table.io.newOutputFile(s"${table.location}/data/$partition/$name.parquet"))
      .forTable(table)
      .withSpec(spec)
      .withPartition(DataFiles.data(spec, partition): PartitionData)
      .createWriterFunc((schema, message) => GenericParquetWriter.create(schema, message))
      .overwrite()
      .build[Record]()
    Using.resource(writer)(w => records.foreach(w.write))
    writer.toDataFile

  /** A branch and a tag with retention of their own, so `refs` has something to show.
    *
    * `main` deliberately keeps no settings: an unset ref falls back to the table property, and
    * both cases need to render.
    */
  private def addRefs(table: Table, snapshotId: Long): Unit =
    table
      .manageSnapshots()
      .createBranch(backfillBranch, snapshotId)
      .setMinSnapshotsToKeep(backfillBranch, 5)
      .setMaxSnapshotAgeMs(backfillBranch, 30L * 24 * 60 * 60 * 1000)
      .createTag(weeklyTag, snapshotId)
      .setMaxRefAgeMs(weeklyTag, 365L * 24 * 60 * 60 * 1000)
      .commit()

  val backfillBranch = "backfill"
  val weeklyTag = "weekly-2026-09-06"

  /** A populated warehouse in a fresh temp directory. The caller deletes it. */
  def createTemporary(): Path =
    val dir = Files.createTempDirectory("txd-")
    populate(dir)
    dir

  def deleteRecursively(dir: Path): Unit =
    if Files.exists(dir) then
      Using.resource(Files.walk(dir))(_.sorted(Comparator.reverseOrder()).forEach(Files.delete(_)))

  /** Builds a warehouse by hand, for pointing the CLI at.
    *
    * Refuses a directory that already holds something. [[populate]] creates its namespaces
    * unconditionally, so a second run would otherwise fail deep inside Iceberg with
    * "Namespace already exists". Deleting is left to the caller: this is given a path typed on
    * a command line, and wiping it unasked is the wrong default.
    */
  def main(args: Array[String]): Unit =
    args.toList match
      case dir :: Nil =>
        val path = Path.of(dir)
        if Files.exists(path) && Using.resource(Files.list(path))(_.findAny.isPresent) then
          val shown = path.toString
          System.err.println(s"$shown already has contents. To rebuild it:  rm -rf $shown")
          sys.exit(1)
        populate(Files.createDirectories(path))
        println(s"populated ${path.toString}")
      case _ =>
        System.err.println("usage: Warehouse <directory>")
        sys.exit(1)
