// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/** The partitions (R7) and their files (R6), read as `explore` reads them: the index, then one
  * partition's files, then their metrics (decision 6). Against the fixture's tables.
  *
  * The warehouse is built once for the suite: every test here only reads it.
  */
class FilesSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized
  private var catalog: HadoopCatalog = scala.compiletime.uninitialized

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
      lineage.deletesOf.getOrElse(named(lineage, name).path, Nil).map(_.split('/').last).sorted
    assertEquals(deletesOf("first.parquet"), List("dv-10000.puffin", "eq-deletes.parquet"))
    assertEquals(deletesOf("second.parquet"), List("dv-20000.puffin", "eq-deletes.parquet"))
    assertEquals(deletesOf("third.parquet"), Nil)
    assertEquals(
      named(lineage, "third.parquet").dataSequenceNumber,
      named(lineage, "eq-deletes.parquet").dataSequenceNumber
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
        PartitionKey(0, "country=DE") -> (1, 600L),
        PartitionKey(0, "country=US") -> (1, 400L),
        PartitionKey(1, "country=US/event_ts_day=2026-09-07") -> (1, 300L)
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
    val byKey = pageviews.index.partitions.map(p => p.key.path -> p).toMap
    val de = byKey("country=DE")
    assertEquals((de.equalityDeleteFiles, de.equalityDeletes, de.positionDeletes), (1, 2L, 0L))
    val late = byKey("country=US/event_ts_day=2026-09-07")
    assertEquals((late.positionDeleteFiles, late.positionDeletes, late.equalityDeletes), (1, 3L, 0L))
    assertEquals(lineage.index.partitions.size, 1)
    val unpartitioned = lineage.index.partitions.head
    assertEquals(unpartitioned.key, PartitionKey(0, ""))
    assertEquals(
      (unpartitioned.deletionVectors, unpartitioned.positionDeleteFiles, unpartitioned.positionDeletes),
      (2, 0, 6L)
    )
  }

  test("a table that only appended under one spec has one partition per tuple") {
    val clicks = Gathered.of(catalog, Warehouse.configured)
    assertEquals(
      clicks.index.partitions.toList.map(p => p.key.path -> p.dataFiles),
      List("event_ts_day=2026-09-06/country=US" -> 2, "event_ts_day=2026-09-07/country=US" -> 3)
    )
    assert(!clicks.isEvolved)
  }

  // -- metrics ---------------------------------------------------------------------

  test("column metrics are read by field id and rendered as Iceberg renders values of their type") {
    val metrics = named(pageviews, "us-late.parquet").columns.map(m => m.name -> m).toMap
    assertEquals(metrics.keySet, Set("id", "event_ts", "country", "url"))
    assertEquals((metrics("id").lowerBound, metrics("id").upperBound), (Some("2000"), Some("2299")))
    assertEquals(metrics("event_ts").lowerBound, Some("2026-09-07T00:00:00+00:00"))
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

  test("the index keeps sums and the delete pairs, and the partition's values as Iceberg stores them") {
    val late = pageviews.index.byKey(PartitionKey(1, "country=US/event_ts_day=2026-09-07"))
    // `day` is stored as days since 1970: 2026-09-07 is day 20 703.
    assertEquals(late.tuple, PartitionTuple(Vector("US", 20703)))
    assertEquals(pageviews.index.total.dataFiles, 3)
    assertEquals(pageviews.index.total.deleteFiles, 2)
  }

  test("a partition's files are read from the manifests of its spec only, without metrics") {
    val table = catalog.loadTable(Warehouse.parquet)
    val summary = pageviews.index.byKey(PartitionKey(1, "country=US/event_ts_day=2026-09-07"))
    val listed = Iceberg.partitionFiles(table, summary.key, summary.tuple)
    assertEquals(listed.files.map(_.name), Vector("us-late.parquet", "pos-deletes.parquet"))
    assert(listed.files.forall(_.columns.isEmpty), listed.files)
    val specOne = table.currentSnapshot.allManifests(table.io).asScala.filter(_.partitionSpecId == 1).map(_.path).toSet
    assert(listed.files.flatMap(_.manifest).forall(specOne), listed.files.flatMap(_.manifest))
  }

  test("a partition with the same values under another spec is another partition") {
    val table = catalog.loadTable(Warehouse.parquet)
    val us = pageviews.index.byKey(PartitionKey(0, "country=US"))
    assertEquals(Iceberg.partitionFiles(table, us.key, us.tuple).files.map(_.name), Vector("us.parquet"))
  }

  test("a file's metrics come from the manifest that lists it; a file not there has none") {
    val table = catalog.loadTable(Warehouse.parquet)
    val summary = pageviews.index.byKey(PartitionKey(1, "country=US/event_ts_day=2026-09-07"))
    val late = Iceberg.partitionFiles(table, summary.key, summary.tuple).files.head
    val metrics = Iceberg.fileMetrics(table, late.manifest.get, summary.key, summary.tuple, late.path)
    assertEquals(metrics.map(_.name), List("id", "event_ts", "country", "url"))
    assertEquals(
      Iceberg.fileMetrics(table, late.manifest.get, summary.key, summary.tuple, "s3://elsewhere.parquet"),
      Nil
    )
  }

  test("a partition whose values cannot be put into a filter is still found, by reading its spec's manifests") {
    val table = catalog.loadTable(Warehouse.parquet)
    val de = pageviews.index.byKey(PartitionKey(0, "country=DE"))
    val unfilterable = PartitionTuple(Vector(new Object))
    assertEquals(Iceberg.partitionFiles(table, de.key, de.tuple).files.map(_.name).head, "de.parquet")
    assertEquals(Iceberg.partitionFiles(table, de.key, unfilterable).files, Vector.empty)
  }
