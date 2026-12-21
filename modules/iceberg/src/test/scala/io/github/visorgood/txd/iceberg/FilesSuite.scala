// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** The partitions (R7) and their files (R6), read as `explore` reads them: the index, then one
  * partition's files, then their metrics (decision 6). Against the fixture's tables.
  *
  * The warehouse is built once for the suite: every test here only reads it.
  */
class FilesSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized
  private var catalog: HadoopCatalog = scala.compiletime.uninitialized

  /** The partition the late file is in: `US` on day 20703, under spec 1. */
  private val lateKey = PartitionKey(1, PartitionTuple(Vector[Any]("US", 20703)))

  override def beforeAll(): Unit =
    dir = Warehouse.createTemporary()
    catalog = Warehouse.open(dir)

  override def afterAll(): Unit =
    catalog.close()
    Warehouse.deleteRecursively(dir)

  private lazy val pageviews = Gathered.of(catalog, Warehouse.parquet)
  private lazy val lineage = Gathered.of(catalog, Warehouse.lineage)

  private def named(files: Gathered, name: String): FileRow = files.named(name)

  // -- what is listed --------------------------------------------------------

  test("every live file of the current snapshot, data and deletes, each once") {
    assertEquals(
      pageviews.files.map(file => file.name -> file.content).sortBy(_._1),
      Vector(
        "de.parquet" -> Content.Data,
        "eq-deletes.parquet" -> Content.EqualityDeletes,
        "pos-deletes.parquet" -> Content.PositionDeletes,
        "us-late.parquet" -> Content.Data,
        "us.parquet" -> Content.Data
      )
    )
    assertEquals(pageviews.snapshotId, Some(catalog.loadTable(Warehouse.parquet).currentSnapshot.snapshotId))
  }

  test("a table never written to has a spec but no snapshot and no files") {
    val plain = Gathered.of(catalog, Warehouse.plain)
    assertEquals(plain.snapshotId, None)
    assertEquals(plain.files, Vector.empty)
    assertEquals(plain.specs, Map(0 -> "unpartitioned"))
  }

  test("a deletion vector is told apart from a position-delete file, and names its data file") {
    val dvs = lineage.files.filter(_.content == Content.DeletionVector)
    assertEquals(dvs.map(_.format).distinct, Vector("puffin"))
    assertEquals(
      dvs.flatMap(_.referencedDataFile).map(_.split('/').last).sorted,
      Vector("first.parquet", "second.parquet")
    )
    assertEquals(dvs.flatMap(_.contentOffset).distinct, Vector(4L))
  }

  // -- which deletes apply where: Iceberg's matching, not ours ----------------

  test("each data file is paired with the delete files a reader merges into it") {
    def deletesOf(name: String) = pageviews.deletesOf.getOrElse(named(pageviews, name).path, Nil).map(_.split('/').last)
    assertEquals(deletesOf("de.parquet"), List("eq-deletes.parquet"))
    assertEquals(deletesOf("us.parquet"), Nil)
    assertEquals(deletesOf("us-late.parquet"), List("pos-deletes.parquet"))
  }

  test("an equality delete does not apply to a file committed with it: same sequence number, not older") {
    def deletesOf(name: String) =
      lineage.deletesOf
        .getOrElse(named(lineage, name).path, Nil)
        .map(_.replaceFirst("#[0-9]+$", "").split('/').last)
        .sorted
    assertEquals(deletesOf("first.parquet"), List("dv-10000.puffin", "eq-deletes.parquet"))
    assertEquals(deletesOf("second.parquet"), List("dv-20000.puffin", "eq-deletes.parquet"))
    assertEquals(deletesOf("third.parquet"), Nil)
    assertEquals(
      named(lineage, "third.parquet").dataSequenceNumber,
      named(lineage, "eq-deletes.parquet").dataSequenceNumber
    )
  }

  test("the deletion vectors of one Puffin file are each their own: each for the one data file it names") {
    import org.apache.iceberg.{DataFiles, FileFormat, FileMetadata, PartitionSpec, Schema, TableProperties}
    import org.apache.iceberg.catalog.{Namespace as IcebergNamespace, TableIdentifier}
    import org.apache.iceberg.inmemory.InMemoryCatalog
    import org.apache.iceberg.types.Types
    val memory = InMemoryCatalog()
    memory.initialize("memory", Map.empty[String, String].asJava)
    memory.createNamespace(IcebergNamespace.of("db"))
    val table = memory.createTable(
      TableIdentifier.of("db", "dvs"),
      Schema(Types.NestedField.required(1, "id", Types.LongType.get)),
      PartitionSpec.unpartitioned,
      Map(TableProperties.FORMAT_VERSION -> "3").asJava
    )
    def data(name: String) = DataFiles
      .builder(table.spec)
      .withPath(s"memory://db/dvs/data/$name")
      .withFileSizeInBytes(10_000)
      .withRecordCount(1000)
      .withFormat(FileFormat.PARQUET)
      .build()
    val (first, second) = (data("first.parquet"), data("second.parquet"))
    table.newAppend().appendFile(first).appendFile(second).commit()
    def vector(target: org.apache.iceberg.DataFile, offset: Long, deleted: Long) = FileMetadata
      .deleteFileBuilder(table.spec)
      .ofPositionDeletes()
      .withPath("memory://db/dvs/data/shared.puffin")
      .withFormat(FileFormat.PUFFIN)
      .withFileSizeInBytes(20_000)
      .withRecordCount(deleted)
      .withReferencedDataFile(target.location)
      .withContentOffset(offset)
      .withContentSizeInBytes(64)
      .build()
    table.newRowDelta().addDeletes(vector(first, 4, 10)).addDeletes(vector(second, 68, 500)).commit()
    val context = TableContext(table)
    val index = PartitionReads.partitions(context)
    val shared = "memory://db/dvs/data/shared.puffin"
    assertEquals(index.deletesOf(first.location), List(s"$shared#4"))
    assertEquals(index.deletesOf(second.location), List(s"$shared#68"))
    assertEquals(index.appliesTo(s"$shared#68"), List(second.location))
    val vectors = PartitionReads.files(context, index.partitions.head.key).files.filter(_.content.isDelete)
    assertEquals(
      vectors.toList.map(v => (v.ref, v.recordCount, v.size)),
      List((s"$shared#4", 10L, 64L), (s"$shared#68", 500L, 64L))
    )
    // A manifest's entries, and a snapshot's changes, keep them apart too, each the size of its blob.
    val deletes = ManifestReads.current(context).get.manifests.find(_.isDelete).get
    val entries = ManifestReads.entries(context, deletes.path)
    assertEquals(
      entries.toList.map(e => (e.records, e.size, e.file.map(_.ref))),
      List((Some(10L), Some(64L), Some(s"$shared#4")), (Some(500L), Some(64L), Some(s"$shared#68")))
    )
  }

  test("turned around, a delete file lists the data files it deletes from") {
    val eq = named(lineage, "eq-deletes.parquet").path
    assertEquals(lineage.appliesTo(eq).map(_.split('/').last), List("first.parquet", "second.parquet"))
  }

  // -- partitions ----------------------------------------------------------------

  test("partitions are keyed by spec as well as by value, and the table knows it has evolved") {
    assertEquals(
      pageviews.index.partitions.toList.map(p => p.key -> (p.dataFiles, p.recordCount)),
      List(
        PartitionKey(0, PartitionTuple(Vector("DE"))) -> (1, 600L),
        PartitionKey(0, PartitionTuple(Vector("US"))) -> (1, 400L),
        // `day` is stored as days since 1970: 2026-09-07 is day 20 703.
        PartitionKey(1, PartitionTuple(Vector[Any]("US", 20703))) -> (1, 300L)
      )
    )
    assert(pageviews.isEvolved)
    assertEquals(pageviews.specs, Map(0 -> "identity(country)", 1 -> "identity(country), day(event_ts)"))
  }

  test("a partition's values are spelled out field by field, as Iceberg prints them") {
    val late = pageviews.index.partitions.last
    assertEquals(
      late.values,
      List(
        PartitionValue("country", "identity", "country", "US"),
        PartitionValue("event_ts_day", "day", "event_ts", "2026-09-07")
      )
    )
  }

  test("deletes are counted per partition by kind: rows by position, predicates by equality") {
    val byKey = pageviews.index.partitions.map(p => p.label -> p).toMap
    val de = byKey("country=DE")
    assertEquals((de.equalityDeleteFiles, de.equalityDeletes, de.positionDeletes), (1, 2L, 0L))
    val late = byKey("country=US/event_ts_day=2026-09-07")
    assertEquals((late.positionDeleteFiles, late.positionDeletes, late.equalityDeletes), (1, 3L, 0L))
    assertEquals(lineage.index.partitions.size, 1)
    val unpartitioned = lineage.index.partitions.head
    assertEquals(unpartitioned.key, PartitionKey(0, PartitionTuple.empty))
    assertEquals(unpartitioned.label, "unpartitioned")
    assertEquals(
      (unpartitioned.deletionVectors, unpartitioned.positionDeleteFiles, unpartitioned.positionDeletes),
      (2, 0, 6L)
    )
  }

  test("a table that only appended under one spec has one partition per tuple") {
    val clicks = Gathered.of(catalog, Warehouse.configured)
    assertEquals(
      clicks.index.partitions.toList.map(p => p.label -> p.dataFiles),
      List("event_ts_day=2026-09-06/country=US" -> 2, "event_ts_day=2026-09-07/country=US" -> 3)
    )
    assert(!clicks.isEvolved)
  }

  // -- metrics ---------------------------------------------------------------------

  test("column metrics are read by field id and spelled as Bounds spells values of their type") {
    val metrics = named(pageviews, "us-late.parquet").columns.map(m => m.name -> m).toMap
    assertEquals(metrics.keySet, Set("id", "event_ts", "country", "url"))
    assertEquals((metrics("id").lowerBound, metrics("id").upperBound), (Some("2000"), Some("2299")))
    assertEquals(metrics("event_ts").lowerBound, Some("2026-09-07T00:00:00Z"))
    assertEquals(metrics("event_ts").typeName, "timestamptz")
  }

  test("a column in `counts` mode has counts and no bounds") {
    val url = named(pageviews, "us-late.parquet").columns.find(_.name == "url").get
    assertEquals((url.valueCount, url.nullValueCount), (Some(300L), Some(30L)))
    assertEquals((url.lowerBound, url.upperBound), (None, None))
  }

  test("an equality-delete file names its equality fields by id") {
    assertEquals(named(pageviews, "eq-deletes.parquet").equalityIds, List(1))
  }

  // -- reading one partition at a time (decision 6) ------------------------------

  test("the index keeps sums and the delete pairs; each partition's label is its values, spelled out") {
    assertEquals(pageviews.index.byKey(lateKey).label, "country=US/event_ts_day=2026-09-07")
    assertEquals(pageviews.index.total.dataFiles, 3)
    assertEquals(pageviews.index.total.deleteFiles, 2)
  }

  test("a null and the string \"null\" are two partitions, though Iceberg's path spells both c=null") {
    val schema = new org.apache.iceberg.Schema(
      org.apache.iceberg.types.Types.NestedField.optional(1, "c", org.apache.iceberg.types.Types.StringType.get())
    )
    val spec = org.apache.iceberg.PartitionSpec.builderFor(schema).identity("c").build()
    Using.resource(org.apache.iceberg.inmemory.InMemoryCatalog()) { memory =>
      memory.initialize("memory", Map("warehouse" -> "memory://nulls").asJava)
      memory.createNamespace(org.apache.iceberg.catalog.Namespace.of("n"))
      val id = org.apache.iceberg.catalog.TableIdentifier.of("n", "t")
      val table = memory.createTable(id, schema, spec)
      def file(name: String, value: String | Null, rows: Long) =
        val partition = org.apache.iceberg.PartitionData(spec.partitionType)
        partition.set(0, value)
        org.apache.iceberg.DataFiles
          .builder(spec)
          .withPath(s"memory://nulls/t/data/$name")
          .withFileSizeInBytes(10)
          .withRecordCount(rows)
          .withPartition(partition)
          .build()
      table.newAppend().appendFile(file("a.parquet", null, 10)).appendFile(file("b.parquet", "null", 20)).commit()
      val index = Read.partitions(table)
      assertEquals(spec.partitionToPath(table.newScan().planFiles().iterator.next.file.partition), "c=null")
      assertEquals(
        index.partitions.map(p => p.key.tuple -> p.recordCount).toSet,
        Set(PartitionTuple(Vector(null)) -> 10L, PartitionTuple(Vector("null")) -> 20L)
      )
      assertEquals(
        index.partitions.map(p => Read.partitionFiles(table, p.key).files.map(_.name)).toSet,
        Set(Vector("a.parquet"), Vector("b.parquet"))
      )
    }
  }

  test("partitions go by their values, not their text: bucket 2 before bucket 10, a null last") {
    val schema = new org.apache.iceberg.Schema(
      org.apache.iceberg.types.Types.NestedField.optional(1, "id", org.apache.iceberg.types.Types.LongType.get()),
      org.apache.iceberg.types.Types.NestedField.optional(2, "c", org.apache.iceberg.types.Types.StringType.get())
    )
    val spec = org.apache.iceberg.PartitionSpec.builderFor(schema).bucket("id", 16).identity("c").build()
    Using.resource(org.apache.iceberg.inmemory.InMemoryCatalog()) { memory =>
      memory.initialize("memory", Map("warehouse" -> "memory://order").asJava)
      memory.createNamespace(org.apache.iceberg.catalog.Namespace.of("n"))
      val table = memory.createTable(org.apache.iceberg.catalog.TableIdentifier.of("n", "t"), schema, spec)
      val append = table.newAppend()
      for (bucket, c) <- List(10 -> "b", 2 -> "b", 2 -> null, 2 -> "a", 1 -> "a") do
        val partition = org.apache.iceberg.PartitionData(spec.partitionType)
        partition.set(0, bucket)
        partition.set(1, c)
        append.appendFile(
          org.apache.iceberg.DataFiles
            .builder(spec)
            .withPath(s"memory://order/t/data/$bucket-$c.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartition(partition)
            .build()
        )
      append.commit()
      val index = Read.partitions(table)
      assertEquals(
        index.partitions.map(_.key.tuple.values.toList).toList,
        List[List[Any]](List[Any](1, "a"), List[Any](2, "a"), List[Any](2, "b"), List[Any](2, null), List[Any](10, "b"))
      )
      val top = index.levels(PartitionPrefix(spec.specId, Vector.empty)).map(_.value.value).toList
      assertEquals(top, List("1", "2", "10"))
    }
  }

  test("a partition's files are read from the manifests of its spec only, without metrics") {
    val table = catalog.loadTable(Warehouse.parquet)
    val listed = Read.partitionFiles(table, lateKey)
    assertEquals(listed.files.map(_.name), Vector("us-late.parquet", "pos-deletes.parquet"))
    assert(listed.files.forall(_.columns.isEmpty), listed.files)
    val specOne = table.currentSnapshot.allManifests(table.io).asScala.filter(_.partitionSpecId == 1).map(_.path).toSet
    assert(listed.files.flatMap(_.manifest).forall(specOne), listed.files.flatMap(_.manifest))
  }

  test("a partition with the same values under another spec is another partition") {
    val table = catalog.loadTable(Warehouse.parquet)
    val us = PartitionKey(0, PartitionTuple(Vector("US")))
    assertEquals(Read.partitionFiles(table, us).files.map(_.name), Vector("us.parquet"))
  }

  test("a file's metrics come from the manifest that lists it; a file not there has none") {
    val table = catalog.loadTable(Warehouse.parquet)
    val late = Read.partitionFiles(table, lateKey).files.head
    val metrics = Read.fileMetrics(table, late.manifest.get, lateKey, late.path)
    assertEquals(metrics.map(_.name), List("id", "event_ts", "country", "url"))
    assertEquals(Read.fileMetrics(table, late.manifest.get, lateKey, "s3://elsewhere.parquet"), Nil)
  }

  test("a partition whose values cannot be put into a filter is still found, by reading its spec's manifests") {
    val table = catalog.loadTable(Warehouse.parquet)
    val de = PartitionKey(0, PartitionTuple(Vector("DE")))
    val unfilterable = PartitionKey(0, PartitionTuple(Vector(new Object)))
    assertEquals(Read.partitionFiles(table, de).files.map(_.name).head, "de.parquet")
    assertEquals(Read.partitionFiles(table, unfilterable).files, Vector.empty)
  }
