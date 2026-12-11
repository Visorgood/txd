// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.{
  DataFile,
  DataFiles,
  DeleteFile,
  FileFormat,
  FileMetadata,
  PartitionSpec,
  Schema,
  SortOrder,
  Table,
  TableProperties
}
import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.types.Types

import java.nio.file.{Files, Path}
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
    List("staging") -> List("raw", "events_v3")
  )

  /** The one table that carries a partition spec, a sort order and properties.
    *
    * The others are left bare so that both shapes are covered — `describe` has to render an
    * unpartitioned, unsorted table without properties just as readably.
    */
  val configured: TableIdentifier =
    TableIdentifier.of(Namespace.of("prod", "events"), "clicks")

  /** A format v3 table that has been deleted from under merge-on-read: see [[writeWithDeletes]]. */
  val lineage: TableIdentifier =
    TableIdentifier.of(Namespace.of("staging"), "events_v3")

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
    *   1. delete 5 rows of the first through a deletion vector — what `DELETE` does under
    *      merge-on-read in v3;
    *   1. add a one-row data file, a deletion vector for 1 row of the second file and an
    *      equality-delete file with 3 predicates — what an `UPDATE` plus a streaming upsert leave.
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
