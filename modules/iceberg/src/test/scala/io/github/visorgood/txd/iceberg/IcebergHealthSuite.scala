// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.View
import org.apache.iceberg.catalog.{Namespace as IcebergNamespace, TableIdentifier}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.inmemory.InMemoryCatalog
import org.apache.iceberg.types.Types
import org.apache.iceberg.{DataFiles, FileFormat, FileMetadata, PartitionSpec, Schema, Table, TableProperties}

import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/** An Iceberg table's health (R17): what it declares, what the planning pass counts, and what the
  * checks make of the two – over the fixture's tables, and over tables in memory for what the
  * fixture cannot hold, such as snapshots old enough to expire.
  */
class IcebergHealthSuite extends munit.FunSuite:

  private val MiB = 1024L * 1024
  private val KiB = 1024L

  private var dir: Path = scala.compiletime.uninitialized
  private var catalog: HadoopCatalog = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    dir = Warehouse.createTemporary()
    catalog = Warehouse.open(dir)

  override def afterAll(): Unit =
    catalog.close()
    Warehouse.deleteRecursively(dir)

  private def context(id: TableIdentifier) = TableContext(catalog.loadTable(id))
  private def facts(id: TableIdentifier) = HealthReads.facts(context(id), id.toString, System.currentTimeMillis)
  private def results(id: TableIdentifier) =
    HealthChecks.results(facts(id), PartitionReads.partitions(context(id)), id.toString)

  private def byCheck(results: List[CheckResult]): Map[String, CheckResult] =
    results.map {
      case result @ CheckResult.Applicable(check, _, _, _) => check -> result
      case result @ CheckResult.NotApplicable(check, _) => check -> result
      case result @ CheckResult.Failed(check, _) => check -> result
    }.toMap

  private def found(result: Option[CheckResult]): List[Finding] = result match
    case Some(CheckResult.Applicable(_, _, findings, _)) => findings
    case other => fail(s"not a checked result: ${other.toString}")

  // -- what the table declares ---------------------------------------------

  test("a threshold is the table's where it sets one, Iceberg's default otherwise, and says which") {
    val t = HealthReads.thresholds(context(Warehouse.configured))
    assertEquals(t.target, Declared("write.target-file-size-bytes", 128 * MiB, Threshold.Source.TableProperty))
    assertEquals(t.maxSnapshotAgeMs.value, 7L * 24 * 60 * 60 * 1000)
    assertEquals(t.maxSnapshotAgeMs.source, Threshold.Source.TableProperty)
    assertEquals(t.openFileCost, Declared("read.split.open-file-cost", 4 * MiB, Threshold.Source.Default("iceberg")))
    // rewrite_data_files' defaults: 75 % and 180 % of the target.
    assertEquals(t.minFileSize, 96 * MiB)
    assertEquals(t.maxFileSize, (128 * MiB * 1.8).toLong)
    assertEquals(t.deleteRatio, 0.3)
    assertEquals(t.minInputFiles, 5)
  }

  // -- what the pass counts --------------------------------------------------

  test("the planning pass counts every live data file once: its size, order and spec") {
    val layout = PartitionReads.partitions(context(Warehouse.configured)).layout.get
    // Five files of 4, 8, 4, 8 and 12 MiB, all under 96 MiB, none under the 4 MiB it costs to open one.
    assertEquals(layout.sizes.files, Vector(0L, 5L, 0L, 0L))
    assertEquals(layout.sizes.totalBytes, 36 * MiB)
    // A writer that names no sort order writes 0, Iceberg's unsorted order: not the table's.
    assertEquals(layout.sortOrders, Map(Option(0) -> (5L, 36 * MiB)))
    assertEquals(layout.specs, Map(0 -> (5L, 36 * MiB)))
    assertEquals(layout.withDeletes, 0L)
  }

  test("a partition sums the files a rewrite would take, as its other totals") {
    val index = PartitionReads.partitions(context(Warehouse.configured))
    assertEquals(
      index.partitions.map(p => (p.label, p.candidates, p.candidateBytes)).sortBy(_._1),
      Vector(
        ("event_ts_day=2026-09-06/country=US", 2, 12 * MiB),
        ("event_ts_day=2026-09-07/country=US", 3, 24 * MiB)
      )
    )
    assertEquals(index.total.candidates, 5)
  }

  test("a partition's files are rewritten as rewrite_data_files' planner takes a group of them") {
    val t = HealthReads.thresholds(context(Warehouse.configured))
    // min-input-files, 5, and no fewer than two.
    assert(HealthChecks.rewrites(t, 5, 5 * MiB))
    assert(!HealthChecks.rewrites(t, 4, 4 * MiB))
    // More than one file, with more bytes than the target, 128 MiB.
    assert(HealthChecks.rewrites(t, 2, 129 * MiB))
    assert(!HealthChecks.rewrites(t, 1, 129 * MiB))
    // More bytes than max-file-size-bytes, 180 % of the target: one file is enough.
    assert(HealthChecks.rewrites(t, 1, 231 * MiB))
  }

  test("deletes are matched as rewrite_data_files' planner matches them") {
    val layout = PartitionReads.partitions(context(Warehouse.lineage)).layout.get
    // Deletion vectors delete 5 of 10 000 rows and 1 of 20 000: far below 30 %.
    assertEquals(layout.highDeleteRatio, 0L)
    assertEquals(layout.withScopedDeletes, 2L)
    assert(layout.withDeletes >= 2)
    assert(layout.withEqualityDeletes >= 1)
  }

  test("the Deletes tab sets the files with deletes of their own against delete-ratio-threshold") {
    val index = PartitionReads.partitions(context(Warehouse.lineage))
    val tabs = HealthTabs.tabs(
      Warehouse.lineage.toString,
      Some(Loadable.Loaded(facts(Warehouse.lineage))),
      Some(Loadable.Loaded(index))
    )
    val deletes = View.lines(tabs.find(_.name == "Deletes").get, 160).toList.map(View.plain)
    val against = deletes.dropWhile(_ != "AGAINST THE DELETE RATIO")
    assert(
      against(1).startsWith("the 2 data files with deletes of their own, against delete-ratio-threshold, 0.3"),
      deletes.mkString("\n")
    )
    assert(against(3).matches("  under 30 % of rows deleted +2 +100.0%.*"), deletes.mkString("\n"))
    assert(against(4).matches("  30 % or more .* 0 +0.0%.*"), deletes.mkString("\n"))
  }

  // -- findings ----------------------------------------------------------------

  /** A table of files of the sizes given, by the partition they are in – `p`, an identity
    * partition, or none – with a target of 1 MiB: the range is 768 KiB to 1.8 MiB.
    */
  private def sized(files: List[(Option[String], Long)]): Table =
    val memory = InMemoryCatalog()
    memory.initialize("memory", Map.empty[String, String].asJava)
    memory.createNamespace(IcebergNamespace.of("db"))
    val schema = Schema(
      Types.NestedField.required(1, "id", Types.LongType.get),
      Types.NestedField.required(2, "p", Types.StringType.get)
    )
    val spec =
      if files.exists(_._1.isDefined) then PartitionSpec.builderFor(schema).identity("p").build
      else PartitionSpec.unpartitioned
    val table = memory.createTable(
      TableIdentifier.of("db", "s"),
      schema,
      spec,
      Map(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES -> MiB.toString).asJava
    )
    val append = table.newAppend()
    files.zipWithIndex.foreach { case ((partition, size), i) =>
      val builder = DataFiles
        .builder(table.spec)
        .withPath(s"memory://db/s/data/${i.toString}.parquet")
        .withFileSizeInBytes(size)
        .withRecordCount(1)
        .withFormat(FileFormat.PARQUET)
      append.appendFile(partition.fold(builder)(p => builder.withPartitionPath(s"p=$p")).build())
    }
    append.commit()
    table

  private def sizeCheck(table: Table): CheckResult =
    val context = TableContext(table)
    byCheck(
      HealthChecks.results(
        HealthReads.facts(context, "db.s", System.currentTimeMillis),
        PartitionReads.partitions(context),
        "db.s"
      )
    )("write.target-file-size-bytes")

  test("a finding tells how much, how widely, and what rewrite_data_files would do") {
    // Partition a holds 1 000 KiB, enough for a file in the range; b holds 30 KiB, which is not.
    val table = sized(List.fill(10)(Some("a") -> 100 * KiB) ::: List.fill(3)(Some("b") -> 10 * KiB))
    val finding = found(Some(sizeCheck(table))).head
    assertEquals(finding.threshold, Threshold("1.0 MiB", Threshold.Source.TableProperty))
    assertEquals(finding.headline, "76.9 % of data files outside 75–180 % of the target, 1.0 MiB")
    assertEquals(
      finding.what,
      s"10 of 13 data files, ${Render.bytes(1000 * KiB)}, outside 768.0 KiB – 1.8 MiB; " +
        "3 more in 1 partition of less than 768.0 KiB, where no file can reach the range; " +
        "13 under read.split.open-file-cost, 4.0 MiB"
    )
    assertEquals(finding.where, Some("in 1 of 2 partitions"))
    assertEquals(
      finding.remedy,
      Some(s"rewrite_data_files would rewrite ≈ 10 files, ${Render.bytes(1000 * KiB)}, in 1 partition")
    )
    assertEquals(finding.impact, Impact(bytes = Some(1000 * KiB), files = Some(10L)))
  }

  test("files that cannot reach the range are still a finding when rewrite_data_files would merge them") {
    val finding = found(Some(sizeCheck(sized(List.fill(10)(None -> 10 * KiB))))).head
    assertEquals(
      finding.headline,
      "rewrite_data_files would merge 10 of 10 data files, outside 75–180 % of the target, 1.0 MiB"
    )
    assertEquals(
      finding.what,
      s"10 of 10 data files, ${Render.bytes(100 * KiB)}, in a table of ${Render.bytes(100 * KiB)}: merged into fewer " +
        "files, which still cannot reach the range; 10 under read.split.open-file-cost, 4.0 MiB"
    )
    assertEquals(finding.where, None)
    assertEquals(
      finding.remedy,
      Some(s"rewrite_data_files would rewrite ≈ 10 files, ${Render.bytes(100 * KiB)}, in 1 partition")
    )
  }

  test("where rewrite_data_files would merge only some small files, the finding counts those, not all outside") {
    // Both partitions are too small to reach the range; only the one with five files is merged.
    val files = List.fill(5)(Some("a") -> 10 * KiB) ::: List.fill(2)(Some("b") -> 10 * KiB)
    val finding = found(Some(sizeCheck(sized(files)))).head
    assertEquals(
      finding.headline,
      "rewrite_data_files would merge 5 of 7 data files, outside 75–180 % of the target, 1.0 MiB"
    )
    assertEquals(finding.where, Some("in 1 of 2 partitions"))
  }

  test("files that cannot reach the range, and that rewrite_data_files would not merge, are no finding") {
    sizeCheck(sized(List.fill(3)(None -> 10 * KiB))) match
      case CheckResult.Applicable(_, _, Nil, seen) =>
        assertEquals(
          seen,
          "3 of 3 data files outside 75–180 % of the target, 1.0 MiB, all in a table of 30.0 KiB, " +
            "too small for any file to reach the range, and none rewrite_data_files would merge"
        )
      case other => fail(other.toString)
    // The fixture's two partitions hold 36 MiB, under 96 MiB; rewrite_data_files would leave them be.
    byCheck(results(Warehouse.configured))("write.target-file-size-bytes") match
      case CheckResult.Applicable(_, _, Nil, seen) =>
        assertEquals(
          seen,
          "5 of 5 data files outside 75–180 % of the target, 128.0 MiB, all in 2 partitions of less than " +
            "96.0 MiB, where no file can reach the range, and none rewrite_data_files would merge"
        )
      case other => fail(other.toString)
  }

  test("the sort order a table declares is checked against the order its files say they are in") {
    val checks = byCheck(results(Warehouse.configured))
    val finding = found(checks.get("default-sort-order-id")).head
    assertEquals(finding.headline, "5 data files do not record sort order 1 (country, event_ts)")
    assertEquals(finding.what, "5 of 5 data files, 36.0 MiB, in sort order 0, unsorted")
    // rewrite-all takes every file the call selects: what that is, said beside it.
    assert(
      finding.remedy.exists(
        _.contains("rewrite-all takes every file the call selects – without a where, all 5, 36.0 MiB")
      ),
      finding.remedy.toString
    )
    assert(finding.remedy.exists(_.contains("Iceberg 1.11")), finding.remedy.toString)
    assertEquals(
      checks("default-spec-id"),
      CheckResult.Applicable(
        "default-spec-id",
        Threshold("0", Threshold.Source.TableMetadata),
        Nil,
        "every data file under spec 0, the default"
      )
    )
  }

  test("checked and fine, and not applicable, on the table with real files") {
    val checks = byCheck(results(Warehouse.parquet))
    assertEquals(
      checks("default-sort-order-id"),
      CheckResult.NotApplicable("default-sort-order-id", "no sort order declared to check files against")
    )
    val spec = found(checks.get("default-spec-id")).head
    assert(spec.what.startsWith("2 of 3 data files, 23.1 KiB, under spec 0"), spec.what)
    assert(spec.headline.startsWith("2 data files, 23.1 KiB, still under old spec 0: "), spec.headline)
    assert(
      spec.remedy.exists(
        _.startsWith("rewrite_data_files with rewrite-all, and a where on the 2 partitions under spec 0,")
      ),
      spec.remedy.toString
    )
    // Its deletes are equality deletes and position deletes over several files: none weighed.
    assertEquals(
      checks("delete-ratio-threshold"),
      CheckResult.NotApplicable(
        "delete-ratio-threshold",
        "no data file with deletes of its own, the only ones rewrite_data_files weighs"
      )
    )
    assertEquals(
      found(byCheck(results(Warehouse.lineage)).get("delete-ratio-threshold")),
      Nil,
      "two data files with deletion vectors of their own, far under 30 %"
    )
    assertEquals(found(checks.get("history.expire.max-snapshot-age-ms")), Nil)
    assertEquals(found(checks.get("commit.manifest.target-size-bytes")), Nil)
    assertEquals(
      checks.keySet,
      Set(
        "write.target-file-size-bytes",
        "default-sort-order-id",
        "default-spec-id",
        "delete-ratio-threshold",
        "write.delete.mode",
        "write.update.mode, write.merge.mode",
        "history.expire.max-snapshot-age-ms",
        "commit.manifest.target-size-bytes"
      ),
      "every check, and no check that cannot fail: Iceberg trims the metadata log itself"
    )
  }

  test("a planning pass that fails – a manifest missing – fails the checks that wait for it, and no others") {
    val missing = io.github.visorgood.txd.Failure.FileMissing("/wh/t/metadata/0001-m0.avro")
    val tabs = HealthTabs.tabs(
      Warehouse.configured.toString,
      Some(Loadable.Loaded(facts(Warehouse.configured))),
      Some(Loadable.Failed(missing))
    )
    val summary = View.lines(tabs.head, 160).toList.map(View.plain)
    val checks = summary.dropWhile(_ != "CHECKS").drop(3).takeWhile(_.nonEmpty).map(_.trim.take(1))
    assertEquals(checks.count(_ == "✗"), 4, summary.mkString("\n"))
    assertEquals(checks.size, 8, summary.mkString("\n"))
    val data = View.lines(tabs.find(_.name == "Data").get, 160).toList.map(View.plain)
    assert(data.exists(_.contains("/wh/t/metadata/0001-m0.avro")), data.mkString("\n"))
  }

  test("delete files that apply to no live data file are counted, and said in the Summary") {
    val memory = InMemoryCatalog()
    memory.initialize("memory", Map.empty[String, String].asJava)
    memory.createNamespace(IcebergNamespace.of("db"))
    val table = memory.createTable(
      TableIdentifier.of("db", "d"),
      Schema(Types.NestedField.required(1, "id", Types.LongType.get)),
      PartitionSpec.unpartitioned,
      Map(TableProperties.FORMAT_VERSION -> "2").asJava
    )
    def data(name: String) = DataFiles
      .builder(table.spec)
      .withPath(s"memory://db/d/data/$name")
      .withFileSizeInBytes(1000)
      .withRecordCount(10)
      .withFormat(FileFormat.PARQUET)
      .build()
    val (gone, kept) = (data("gone.parquet"), data("kept.parquet"))
    table.newAppend().appendFile(gone).appendFile(kept).commit()
    val deletes = FileMetadata
      .deleteFileBuilder(table.spec)
      .ofPositionDeletes()
      .withPath("memory://db/d/data/pos.parquet")
      .withFormat(FileFormat.PARQUET)
      .withFileSizeInBytes(100)
      .withRecordCount(2)
      .withReferencedDataFile(gone.location)
      .build()
    table.newRowDelta().addDeletes(deletes).commit()
    table.newDelete().deleteFile(gone).commit()
    val tableContext = TableContext(table)
    val index = PartitionReads.partitions(tableContext)
    assertEquals((index.total.deleteFiles, index.dangling), (1, 1))
    val tabs = HealthTabs.tabs(
      "db.d",
      Some(Loadable.Loaded(HealthReads.facts(tableContext, "db.d", 0L))),
      Some(Loadable.Loaded(index))
    )
    val summary = View.lines(tabs.head, 160).toList.map(View.plain)
    assert(summary.exists(_.contains("1 delete file applies to no live data file")), summary.mkString("\n"))
  }

  test("the Summary weighs the checks by how much data there is and how it is written") {
    val tabs = HealthTabs.tabs(
      Warehouse.configured.toString,
      Some(Loadable.Loaded(facts(Warehouse.configured))),
      Some(Loadable.Loaded(PartitionReads.partitions(context(Warehouse.configured))))
    )
    val summary = View.lines(tabs.head, 160).toList.map(View.plain)
    assert(summary.contains("  data     36.0 MiB, 5 data files, 2 partitions"), summary.mkString("\n"))
    // What storage holds is said once `storage` has listed it, and not before.
    assert(
      summary.contains("  storage  not listed yet: open storage to compare it with the metadata"),
      summary.mkString("\n")
    )
    assert(summary.exists(_.startsWith("  writes   2 commits in the week to the last")), summary.mkString("\n"))
    assert(summary.contains("  delete mode  copy-on-write  iceberg-default"), summary.mkString("\n"))
    val checks = summary.dropWhile(_ != "CHECKS")
    // Every check a line: findings, then what passed, then what had nothing to check.
    assertEquals(checks.drop(3).takeWhile(_.nonEmpty).map(_.trim.take(1)), List("!", "✓", "✓", "✓", "✓", "✓", "✓", "–"))
    assert(checks(3).matches("  !  5 data files do not record sort order 1 .* Sorting"), checks.mkString("\n"))
  }

  // -- expire_snapshots, asked ---------------------------------------------

  private def inMemory(properties: Map[String, String], commits: Int): Table =
    val memory = InMemoryCatalog()
    memory.initialize("memory", Map.empty[String, String].asJava)
    memory.createNamespace(IcebergNamespace.of("db"))
    val schema = Schema(Types.NestedField.required(1, "id", Types.LongType.get))
    val table =
      memory.createTable(TableIdentifier.of("db", "t"), schema, PartitionSpec.unpartitioned, properties.asJava)
    (1 to commits).foreach { i =>
      table
        .newAppend()
        .appendFile(
          DataFiles
            .builder(table.spec)
            .withPath(s"memory://db/t/data/$i.parquet")
            .withFileSizeInBytes(1024)
            .withRecordCount(1)
            .withFormat(FileFormat.PARQUET)
            .build()
        )
        .commit()
    }
    table

  test("what expire_snapshots would remove is Iceberg's own count, and nothing is committed") {
    val table = inMemory(Map(TableProperties.MAX_SNAPSHOT_AGE_MS -> "1"), commits = 3)
    Thread.sleep(5)
    val read = HealthReads.facts(TableContext(table), "db.t", System.currentTimeMillis)
    assertEquals(read.expiry match { case Expiry.Removes(n, _) => n; case other => fail(other.toString) }, 2)
    assertEquals(table.snapshots.asScala.size, 3, "applied, never committed")
    val finding = found(
      Some(
        HealthChecks
          .results(read, PartitionReads.partitions(TableContext(table)), "db.t")
          .collectFirst { case result @ CheckResult.Applicable("history.expire.max-snapshot-age-ms", _, _, _) =>
            result
          }
          .get
      )
    ).head
    assert(finding.what.startsWith("2 of 3 snapshots, as expire_snapshots counts them"), finding.what)
    assertEquals(finding.headline, "2 snapshots older than 1 ms, which expire_snapshots would remove")
    assertEquals(finding.remedy, Some("expire_snapshots"))
  }

  // -- the manifest merge -----------------------------------------------------

  /** A table whose manifests nothing merges: each fast append writes one, under spec 0, then
    * under spec 1, partitioned by `kind`.
    */
  private def fastAppended(properties: Map[String, String], perSpec: Int): Table =
    val memory = InMemoryCatalog()
    memory.initialize("memory", Map.empty[String, String].asJava)
    memory.createNamespace(IcebergNamespace.of("db"))
    val schema = Schema(
      Types.NestedField.required(1, "id", Types.LongType.get),
      Types.NestedField.required(2, "kind", Types.StringType.get)
    )
    val table =
      memory.createTable(TableIdentifier.of("db", "m"), schema, PartitionSpec.unpartitioned, properties.asJava)
    (1 to perSpec).foreach(i => table.newFastAppend().appendFile(dataFile(table, i, None)).commit())
    table.updateSpec().addField("kind").commit()
    (1 to perSpec).foreach(i => table.newFastAppend().appendFile(dataFile(table, perSpec + i, Some("kind=a"))).commit())
    table

  private def dataFile(table: Table, i: Int, partition: Option[String]) =
    val file = DataFiles
      .builder(table.spec)
      .withPath(s"memory://db/m/data/$i.parquet")
      .withFileSizeInBytes(1024)
      .withRecordCount(1)
      .withFormat(FileFormat.PARQUET)
    partition.foreach(file.withPartitionPath)
    file.build()

  private def manifestCheck(table: Table) =
    HealthChecks
      .results(
        HealthReads.facts(TableContext(table), "db.m", System.currentTimeMillis),
        PartitionReads.partitions(TableContext(table)),
        "db.m"
      )
      .find(_.check == "commit.manifest.target-size-bytes")
      .get

  test("what a merging commit would merge is a finding: by spec, as Iceberg packs them") {
    // Two fast appends under each spec, the newest under spec 1. A merging commit would merge the
    // two of spec 0, whose bin does not hold the newest; the two of spec 1 are fewer than four.
    val table = fastAppended(Map(TableProperties.MANIFEST_MIN_MERGE_COUNT -> "4"), perSpec = 2)
    val finding = found(Some(manifestCheck(table))).head
    assertEquals(finding.headline, "a merging commit would merge 2 of the 4 data manifests into 1 manifest")
    assertEquals(finding.where, Some("spec 0: 2 into 1; a filter on kind=a reads 2 of its 2 data manifests"))
    assertEquals(finding.remedy, Some("rewrite_manifests"))
    // And so a merging commit does: its own manifest, the two of spec 1 kept, spec 0's two as one.
    table.newAppend().appendFile(dataFile(table, 99, Some("kind=a"))).commit()
    val after = table.currentSnapshot.dataManifests(table.io).asScala.toList
    assertEquals(after.groupMapReduce(_.partitionSpecId.toInt)(_ => 1)(_ + _), Map(0 -> 1, 1 -> 3))
  }

  test("manifests merged as far as they go are no finding, though each is under the target") {
    // Merging appends of one file each, with a target under two manifests: no two fit a bin, so
    // a merging commit keeps every one – all under the target, and nothing for a merge to do.
    val memory = InMemoryCatalog()
    memory.initialize("memory", Map.empty[String, String].asJava)
    memory.createNamespace(IcebergNamespace.of("db"))
    val schema = Schema(Types.NestedField.required(1, "id", Types.LongType.get))
    val table = memory.createTable(
      TableIdentifier.of("db", "m"),
      schema,
      PartitionSpec.unpartitioned,
      Map(TableProperties.MANIFEST_MIN_MERGE_COUNT -> "3").asJava
    )
    table.newAppend().appendFile(dataFile(table, 0, None)).commit()
    val one = table.currentSnapshot.dataManifests(table.io).asScala.head.length
    table.updateProperties().set(TableProperties.MANIFEST_TARGET_SIZE_BYTES, (one * 3 / 2).toString).commit()
    (1 to 5).foreach(i => table.newAppend().appendFile(dataFile(table, i, None)).commit())
    assertEquals(table.currentSnapshot.dataManifests(table.io).size, 6)
    assertEquals(
      manifestCheck(table),
      CheckResult.Applicable(
        "commit.manifest.target-size-bytes",
        Threshold(Render.bytes(one * 3 / 2), Threshold.Source.TableProperty),
        Nil,
        "a merging commit would merge none of the 6 data manifests"
      )
    )
  }

  test("a table whose appends do not merge manifests has no count to check them against") {
    assertEquals(
      manifestCheck(fastAppended(Map(TableProperties.MANIFEST_MERGE_ENABLED -> "false"), perSpec = 1)),
      CheckResult.NotApplicable(
        "commit.manifest.target-size-bytes",
        "commit.manifest-merge.enabled is false: appends do not merge manifests, so nothing to check against"
      )
    )
  }

  // -- write modes -------------------------------------------------------------

  test("commits that wrote delete files are a finding where the table declares copy-on-write") {
    val checks = byCheck(results(Warehouse.lineage))
    val deleted = found(checks.get("write.delete.mode"))
    assertEquals(
      deleted.map(_.headline),
      List("1 delete commit wrote delete files; write.delete.mode is copy-on-write")
    )
    assertEquals(
      deleted.head.remedy,
      Some(
        "the writer, if it does not follow write.delete.mode; none, if the mode was changed since these " +
          "commits; the table's mode, if it is to be written merge-on-read"
      )
    )
    assert(deleted.head.what.startsWith("engine not named: 1 commit, 1 deletion vector; the last "), deleted.head.what)
    assertEquals(deleted.head.threshold, Threshold("copy-on-write", Threshold.Source.Default("iceberg")))
    // An overwrite with deletes: an update or a merge, which a snapshot does not tell apart.
    val changed = found(checks.get("write.update.mode, write.merge.mode"))
    assertEquals(
      changed.map(_.headline),
      List("1 update or merge commit wrote delete files; write.update.mode and write.merge.mode are copy-on-write")
    )
    assert(
      changed.head.what.startsWith("engine not named: 1 commit, 1 deletion vector, 1 equality delete file;"),
      changed.head.what
    )
  }

  test("a table that declares merge-on-read has nothing to check its commits against") {
    val table = inMemory(Map(TableProperties.DELETE_MODE -> "merge-on-read"), commits = 1)
    val checks = byCheck(
      HealthChecks.results(
        HealthReads.facts(TableContext(table), "db.t", System.currentTimeMillis),
        PartitionReads.partitions(TableContext(table)),
        "db.t"
      )
    )
    assertEquals(
      checks("write.delete.mode"),
      CheckResult.NotApplicable(
        "write.delete.mode",
        "write.delete.mode is merge-on-read: nothing to check against"
      )
    )
    assertEquals(
      checks("write.update.mode, write.merge.mode"),
      CheckResult.Applicable(
        "write.update.mode, write.merge.mode",
        Threshold("copy-on-write", Threshold.Source.Default("iceberg")),
        Nil,
        "no update or merge wrote delete files: copy-on-write, as declared"
      )
    )
  }

  test("a table with no snapshot, or of format v1, has no commits to check its modes against") {
    def modes(table: Table) =
      byCheck(
        HealthChecks.results(
          HealthReads.facts(TableContext(table), "db.t", System.currentTimeMillis),
          PartitionReads.partitions(TableContext(table)),
          "db.t"
        )
      )
    assertEquals(
      modes(inMemory(Map.empty, commits = 0))("write.delete.mode"),
      CheckResult.NotApplicable("write.delete.mode", "no snapshot, so no commits to check write.delete.mode against")
    )
    assertEquals(
      modes(inMemory(Map(TableProperties.FORMAT_VERSION -> "1"), commits = 1))("write.update.mode, write.merge.mode"),
      CheckResult.NotApplicable(
        "write.update.mode, write.merge.mode",
        "format v1: no row-level deletes to check write.update.mode and write.merge.mode against"
      )
    )
  }

  test("a mode Iceberg does not know is its default, and says so") {
    val t = HealthReads.thresholds(TableContext(inMemory(Map(TableProperties.UPDATE_MODE -> "bogus"), commits = 1)))
    assertEquals(t.updateMode, Declared("write.update.mode", "copy-on-write", Threshold.Source.Default("iceberg")))
    assertEquals(t.deleteMode.source, Threshold.Source.Default("iceberg"))
  }

  test("a table that forbids garbage collection is not expired, and says why") {
    val table = inMemory(Map(TableProperties.GC_ENABLED -> "false"), commits = 1)
    assertEquals(
      HealthReads.facts(TableContext(table), "db.t", System.currentTimeMillis).expiry,
      Expiry.Refuses("gc.enabled is false: expire_snapshots refuses to run")
    )
  }

  // -- where it is ---------------------------------------------------------------

  test("a table's health is its first child, with its own tabs") {
    val loaded = catalog.loadTable(Warehouse.parquet)
    val registry = Registry(List(HadoopConnector), List(IcebergFormat), Nil, Nil, List(IcebergFailures, JvmFailures))
    val session = Session(IcebergConnection(CatalogRef.at(dir.toString), catalog), registry)
    val table = IcebergTable(IcebergTableRef(TableName.parse(Warehouse.parquet.toString), loaded), session)
    val node = TableNode(session, TableName.parse(Warehouse.parquet.toString))
    val loads = Loads.empty.updated(Opened(session, node.table), Loadable.Loaded(table))
    val health = IcebergNode.Health(table)
    assertEquals(node.children(loads).head, health)
    assertEquals(health.needs(loads), List(IcebergSource.Health(table), IcebergSource.Partitions(table)))
    val read = loads
      .updated(IcebergSource.Health(table), Loadable.Loaded(IcebergSource.Health(table).fetch()))
      .updated(IcebergSource.Partitions(table), Loadable.Loaded(IcebergSource.Partitions(table).fetch()))
    assertEquals(health.tabs(read).map(_.name), HealthTabs.Names)
    assertEquals(HealthTabs.Names, List("Summary", "Metadata", "Data", "Partitioning", "Sorting", "Deletes", "History"))
  }
