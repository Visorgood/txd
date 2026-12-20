// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.catalog.{Catalog, Namespace, SupportsNamespaces, TableIdentifier}
import org.apache.iceberg.data.parquet.GenericParquetWriter
import org.apache.iceberg.data.{GenericRecord, Record}
import org.apache.iceberg.deletes.PositionDelete
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.parquet.Parquet as IcebergParquet
import org.apache.iceberg.puffin.{Blob, Puffin}
import org.apache.iceberg.types.Types
import org.apache.iceberg.{
  DataFile,
  DataFiles,
  GenericBlobMetadata,
  GenericStatisticsFile,
  PartitionSpec,
  PartitionStatsHandler,
  Schema,
  Snapshot,
  SortOrder,
  StructLike,
  Table,
  TableProperties
}

import java.nio.ByteBuffer
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path}
import java.time.{Duration, Instant, OffsetDateTime, ZoneOffset}
import java.util.UUID
import java.util.concurrent.{Callable, ExecutorService, Executors}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** A table that looks lived in, big enough to explore at scale, with every file real: what
  * `txd demo` makes, and what the fixture's warehouse gets next to its own tables.
  *
  * In main, not in tests, for `txd demo`. Also built by hand:
  * {{{
  * sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Lake /tmp/wh 20000"
  * txd explore /tmp/wh
  * }}}
  * adds `lake.pageviews` under `/tmp/wh`: that many real Parquet files of 500 rows, and the
  * history a table of web events gathers in three months.
  *
  *   - Streaming appends, about sixty files each, every one its own manifest, never merged:
  *     hundreds of snapshots and manifests, each spanning the partitions of its day.
  *   - Partitioned by `day(event_ts)` for 30 days, then by `day(event_ts), identity(country)`
  *     too: a tag `before-country` marks the last snapshot under the old spec, and the table's
  *     partitions are under two specs – about 1 200, for twenty countries.
  *   - A column, `referrer`, added halfway: older files do not have it.
  *   - Position deletes every twentieth commit, and one equality delete.
  *   - The first four days compacted into one file each, of several row groups and pages: a
  *     `replace` snapshot, with a tag `before-compaction` on the one before it.
  *   - Partition statistics and a Puffin statistics file for the current snapshot; three files
  *     no snapshot names – two old enough to be orphans, one in flight.
  */
object Lake:

  val id: TableIdentifier = TableIdentifier.of(Namespace.of("lake"), "pageviews")

  val countries: Vector[String] =
    Vector(
      "US",
      "DE",
      "GB",
      "FR",
      "IN",
      "BR",
      "JP",
      "CA",
      "AU",
      "ES",
      "IT",
      "NL",
      "SE",
      "PL",
      "MX",
      "KR",
      "TR",
      "AR",
      "ZA",
      "SG"
    )
  private val devices = Vector("mobile", "desktop", "tablet")
  private val paths = Vector("/", "/search", "/product", "/cart", "/checkout", "/help", "/account", "/blog")
  private val referrers = Vector("google", "direct", "newsletter", "partner", "social")

  private val start = OffsetDateTime.of(2026, 9, 1, 0, 0, 0, 0, ZoneOffset.UTC)
  private val Days = 90
  private val CountryFrom = 30
  private val Compacted = 4
  private val Rows = 500

  val schema: Schema = new Schema(
    Types.NestedField.required(1, "id", Types.LongType.get()),
    Types.NestedField.optional(2, "event_ts", Types.TimestampType.withZone()),
    Types.NestedField.optional(3, "country", Types.StringType.get()),
    Types.NestedField.optional(4, "device", Types.StringType.get()),
    Types.NestedField.optional(5, "url", Types.StringType.get()),
    Types.NestedField.optional(6, "duration_ms", Types.IntegerType.get()),
    Types.NestedField.optional(7, "revenue", Types.DecimalType.of(10, 2))
  )

  def main(args: Array[String]): Unit =
    args.toList match
      case dir :: rest if rest.size <= 1 && rest.forall(_.toIntOption.exists(_ > 0)) =>
        val files = rest.headOption.fold(20_000)(_.toInt)
        val path = Files.createDirectories(Path.of(dir))
        Using.resource(open(path)) { catalog =>
          if catalog.tableExists(id) then
            val shown = path.resolve("lake/pageviews").toString
            System.err.println(s"lake.pageviews is already in ${path.toString}. To build it again:  rm -rf $shown")
            sys.exit(1)
          val started = System.nanoTime
          val table = create(catalog, files)
          val live = table.currentSnapshot.summary.asScala
          println(
            s"${table.location}: ${live.getOrElse("total-data-files", "?")} data files, " +
              s"${live.getOrElse("total-delete-files", "?")} delete files, ${table.snapshots.asScala.size} snapshots, " +
              s"${(System.nanoTime - started) / 1_000_000_000} s"
          )
        }
      case _ =>
        System.err.println("usage: Lake <warehouse directory> [files, 20000 by default]")
        sys.exit(1)

  /** A warehouse directory as a Hadoop catalog: namespaces are directories, tables too. */
  def open(warehouse: Path): HadoopCatalog =
    val catalog = new HadoopCatalog()
    catalog.setConf(new Configuration())
    catalog.initialize("lake", Map("warehouse" -> warehouse.toString).asJava)
    catalog

  /** One data file's place in the story: which file it is, of which day, and for which country
    * once the table is partitioned by one. Its rows follow from these alone.
    */
  private final case class Planned(index: Int, day: Int, country: String)

  def create(catalog: Catalog & SupportsNamespaces, files: Int): Table =
    if !catalog.namespaceExists(id.namespace) then catalog.createNamespace(id.namespace)
    val table = catalog
      .buildTable(id, schema)
      .withPartitionSpec(PartitionSpec.builderFor(schema).day("event_ts").build())
      .withSortOrder(SortOrder.builderFor(schema).asc("event_ts").build())
      .withProperty(TableProperties.FORMAT_VERSION, "2")
      // As a streaming writer leaves a table no maintenance has run on: a manifest per commit,
      // never merged – the shape `rewrite_manifests` exists for.
      .withProperty(TableProperties.MANIFEST_MERGE_ENABLED, "false")
      .create()
    val pool = Executors.newFixedThreadPool(Runtime.getRuntime.availableProcessors.max(2))
    try
      val commits = (files / 60).max(1)
      val perCommit = (files / commits).max(1)
      val early = mutable.Map.empty[Int, Vector[(DataFile, Planned)]]
      for commit <- 0 until commits do
        val day = commit * Days / commits
        if day >= CountryFrom && table.spec.fields.size == 1 then
          table.manageSnapshots().createTag("before-country", table.currentSnapshot.snapshotId).commit()
          table.updateSpec().addField("country").commit()
        if commit == commits / 2 then table.updateSchema().addColumn("referrer", Types.StringType.get()).commit()
        val planned =
          (0 until perCommit).toVector.map(k => Planned(commit * perCommit + k, day, countries(k % countries.size)))
        val written = inParallel(pool, planned)(plan => writeData(table, plan))
        val append = table.newFastAppend()
        written.foreach(append.appendFile)
        append.commit()
        if day < Compacted then early(day) = early.getOrElse(day, Vector.empty) ++ written.zip(planned)
        if commit % 20 == 19 then deletePositions(table, written.take(3))
        if commit == commits * 2 / 3 then deleteByEquality(table, written.head, planned.head)
      table.manageSnapshots().createTag("before-compaction", table.currentSnapshot.snapshotId).commit()
      compact(table, early.toMap, pool)
      val stats = PartitionStatsHandler.computeAndWriteStatsFile(table)
      table.updatePartitionStatistics().setPartitionStatistics(stats).commit()
      addStatistics(table, table.currentSnapshot, "txd demo")
      leaveOrphans(table)
      table
    finally pool.shutdown()

  /** `event_ts_day=2026-09-01`, or with the country after it once the spec has one. */
  private def partitionPath(table: Table, plan: Planned): String =
    val day = s"event_ts_day=${start.plusDays(plan.day.toLong).toLocalDate.toString}"
    if table.spec.fields.size == 1 then day else s"$day/country=${plan.country}"

  /** The rows of one planned file: what its index, day and country say, every time – with the
    * table's spec and schema as they were when it was written.
    */
  private def rows(schema: Schema, plan: Planned, byCountry: Boolean, withReferrer: Boolean): Iterator[Record] =
    val template = GenericRecord.create(schema)
    Iterator.range(0, Rows).map { row =>
      val id = plan.index.toLong * Rows + row
      val record = template.copy()
      record.setField("id", Long.box(id))
      record.setField("event_ts", start.plusDays(plan.day.toLong).plusSeconds((id * 7919) % 86_400))
      record.setField("country", if byCountry then plan.country else countries((id % countries.size).toInt))
      record.setField("device", devices((id % devices.size).toInt))
      record.setField("url", if id % 50 == 0 then null else paths(((id * 31) % paths.size).toInt))
      record.setField("duration_ms", Int.box(((id * 2654435761L) % 30_000).toInt.abs))
      record.setField(
        "revenue",
        if id % 10 == 0 then java.math.BigDecimal.valueOf((id * 37) % 100_000, 2) else null
      )
      if withReferrer then record.setField("referrer", referrers((id % referrers.size).toInt))
      record
    }

  private def writeData(table: Table, plan: Planned): DataFile =
    val partition = partitionPath(table, plan)
    val name = UUID.nameUUIDFromBytes(s"${plan.index}-${plan.day}".getBytes)
    val writer = IcebergParquet
      .writeData(
        table.io.newOutputFile(f"${table.location}/data/$partition/${plan.index}%05d-${name.toString}.parquet")
      )
      .forTable(table)
      .withSpec(table.spec)
      .withPartition(DataFiles.data(table.spec, partition))
      .createWriterFunc((schema, message) => GenericParquetWriter.create(schema, message))
      .overwrite()
      .build[Record]()
    val byCountry = table.spec.fields.size > 1
    val withReferrer = table.schema.findField("referrer") != null
    Using.resource(writer)(w => rows(table.schema, plan, byCountry, withReferrer).foreach(w.write))
    writer.toDataFile

  /** The first rows of a few files, deleted by position: one delete file per partition. */
  private def deletePositions(table: Table, files: Vector[DataFile]): Unit =
    val delta = table.newRowDelta()
    for (_, inPartition) <- files.groupBy(file => table.specs.get(file.specId).partitionToPath(file.partition)) do
      val spec = table.specs.get(inPartition.head.specId)
      val path = s"${table.location}/data/${spec.partitionToPath(inPartition.head.partition)}/" +
        s"pos-deletes-${UUID.randomUUID.toString}.parquet"
      val writer = IcebergParquet
        .writeDeletes(table.io.newOutputFile(path))
        .setAll(table.properties)
        .withSpec(spec)
        .withPartition(inPartition.head.partition: StructLike)
        .overwrite()
        .buildPositionWriter[Record]()
      Using.resource(writer)(w =>
        for file <- inPartition.sortBy(_.location); position <- 0L until 5L do
          w.write(PositionDelete.create[Record]().set(file.location, position))
      )
      delta.addDeletes(writer.toDeleteFile)
    delta.commit()

  /** Ten rows of one file, deleted by their `id`. */
  private def deleteByEquality(table: Table, file: DataFile, plan: Planned): Unit =
    val spec = table.specs.get(file.specId)
    val ids = table.schema.select("id")
    val writer = IcebergParquet
      .writeDeletes(
        table.io.newOutputFile(s"${table.location}/data/${spec.partitionToPath(file.partition)}/eq-deletes.parquet")
      )
      .forTable(table)
      .rowSchema(ids)
      .equalityFieldIds(table.schema.findField("id").fieldId)
      .createWriterFunc((schema, message) => GenericParquetWriter.create(schema, message))
      .withSpec(spec)
      .withPartition(file.partition)
      .overwrite()
      .buildEqualityWriter[Record]()
    Using.resource(writer)(w =>
      (0L until 10L).foreach(row =>
        w.write(GenericRecord.create(ids).copy("id", Long.box(plan.index.toLong * Rows + row)))
      )
    )
    table.newRowDelta().addDeletes(writer.toDeleteFile).commit()

  /** The first days rewritten into one file each, as a compaction would: the same rows, in row
    * groups of 512 KiB, so a file has several row groups and each column chunk several pages.
    */
  private def compact(table: Table, early: Map[Int, Vector[(DataFile, Planned)]], pool: ExecutorService): Unit =
    val days = early.keys.toVector.sorted
    val rewritten = inParallel(pool, days) { day =>
      val planned = early(day).map(_._2)
      val partition = s"event_ts_day=${start.plusDays(day.toLong).toLocalDate.toString}"
      val spec = table.specs.get(0)
      val writer = IcebergParquet
        .writeData(
          table.io.newOutputFile(s"${table.location}/data/$partition/compacted-${UUID.randomUUID.toString}.parquet")
        )
        .forTable(table)
        .withSpec(spec)
        .withPartition(DataFiles.data(spec, partition))
        .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, (512 * 1024).toString)
        .set(TableProperties.PARQUET_PAGE_SIZE_BYTES, (64 * 1024).toString)
        .createWriterFunc((schema, message) => GenericParquetWriter.create(schema, message))
        .overwrite()
        .build[Record]()
      // The rows as they were written: before the country partition and the `referrer` column.
      Using.resource(writer)(w =>
        planned.foreach(plan => rows(table.schema, plan, byCountry = false, withReferrer = false).foreach(w.write))
      )
      writer.toDataFile
    }
    val rewrite = table.newRewrite()
    days.flatMap(early).foreach((file, _) => rewrite.deleteFile(file))
    rewritten.foreach(rewrite.addFile)
    rewrite.commit()

  /** A Puffin file with one blob of the kind engines write for distinct counts. The sketch is a
    * stand-in: nothing reads it, only the metadata that points at it.
    */
  private[iceberg] def addStatistics(table: Table, snapshot: Snapshot, createdBy: String): Unit =
    val path = s"${table.location}/metadata/stats-${snapshot.snapshotId}.puffin"
    val writer = Puffin.write(table.io.newOutputFile(path)).createdBy(createdBy).build()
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

  /** What failed writes leave: two files old enough to be orphans, one too new to tell. */
  private def leaveOrphans(table: Table): Unit =
    val root = Path.of(table.location.stripPrefix("file:"))
    def leave(relative: String, bytes: Int, age: Duration): Unit =
      val file = root.resolve(relative)
      val _ = Files.createDirectories(file.getParent)
      val _ = Files.write(file, Array.fill[Byte](bytes)(0))
      Files.setLastModifiedTime(file, FileTime.from(Instant.now.minus(age))): Unit
    leave("data/event_ts_day=2026-10-15/country=DE/99999-failed-task.parquet", 4096, Duration.ofDays(20))
    leave("metadata/snap-0-1-failed-commit.avro", 1024, Duration.ofDays(20))
    leave("data/event_ts_day=2026-11-29/country=US/99998-in-flight.parquet", 2048, Duration.ZERO)

  private def inParallel[A, B](pool: ExecutorService, items: Vector[A])(f: A => B): Vector[B] =
    pool.invokeAll(items.map(item => (() => f(item)): Callable[B]).asJava).asScala.toVector.map(_.get)
