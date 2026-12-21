// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.{View, Panel}
import org.apache.iceberg.Table
import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path
import java.time.{Duration, Instant}

/** Iceberg's metadata layer over the fixture's tables: manifests, a snapshot in full, what
  * `metadata.json` keeps of the past, and the location against the metadata.
  */
class MetadataSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized
  private var catalog: HadoopCatalog = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    dir = Warehouse.createTemporary()
    catalog = Warehouse.open(dir)

  override def afterAll(): Unit =
    catalog.close()
    Warehouse.deleteRecursively(dir)

  private lazy val pageviews: Table = catalog.loadTable(Warehouse.parquet)
  private lazy val evolved: Table = catalog.loadTable(Warehouse.evolved)
  private lazy val clicks: Table = catalog.loadTable(Warehouse.configured)

  private def report(table: Table) =
    Read.storageReport(table, FileIOStorage(table.io), Instant.now, Duration.ofDays(3))

  private def text(tabs: List[Tab], name: String): List[String] =
    View.lines(tabs.find(_.name == name).getOrElse(fail(s"no tab $name")), 200).toList.map(View.plain)

  private def name(path: String) = path.substring(path.lastIndexOf('/') + 1)

  // -- manifests ---------------------------------------------------------------

  test("the current manifest list holds a data and a delete manifest under each of the two specs") {
    val list = Read.manifests(pageviews).get
    assertEquals(list.snapshotId, pageviews.currentSnapshot.snapshotId)
    assertEquals(
      list.manifests.map(m => (m.content.label, m.specId)).sorted,
      Vector(("data", 0), ("data", 1), ("deletes", 0), ("deletes", 1))
    )
    val late = list.manifests.find(m => m.content == ManifestRow.Content.Data && m.specId == 1).get
    assertEquals(
      late.partitions.map(p => (p.field, p.lower, p.upper)),
      List(("country", Some("US"), Some("US")), ("event_ts_day", Some("2026-09-07"), Some("2026-09-07")))
    )
    assertEquals((late.addedFiles, late.addedRows), (Some(1), Some(300L)))
  }

  test("a manifest's partition bounds are printed under their transforms, and NaN only for floats") {
    import org.apache.iceberg.types.Types
    val schema = org.apache.iceberg.Schema(
      Types.NestedField.optional(1, "y", Types.TimestampType.withZone()),
      Types.NestedField.optional(2, "m", Types.TimestampType.withZone()),
      Types.NestedField.optional(3, "h", Types.TimestampType.withZone()),
      Types.NestedField.optional(4, "score", Types.DoubleType.get)
    )
    // One source column each: Iceberg will not partition one column by both year and month.
    val spec =
      org.apache.iceberg.PartitionSpec.builderFor(schema).year("y").month("m").hour("h").identity("score").build()
    scala.util.Using.resource(org.apache.iceberg.inmemory.InMemoryCatalog()) { memory =>
      memory.initialize("memory", java.util.Map.of("warehouse", "memory://months"))
      memory.createNamespace(org.apache.iceberg.catalog.Namespace.of("n"))
      val table = memory.createTable(org.apache.iceberg.catalog.TableIdentifier.of("n", "t"), schema, spec)
      // 2026-09-06T10:00Z: year 56, month 680, hour 496858 since 1970.
      val partition = org.apache.iceberg.PartitionData(spec.partitionType)
      List[Any](56, 680, 496858, 1.5).zipWithIndex.foreach((value, i) => partition.set(i, value))
      table
        .newAppend()
        .appendFile(
          org.apache.iceberg.DataFiles
            .builder(spec)
            .withPath("memory://months/t/data/a.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartition(partition)
            .build()
        )
        .commit()
      val summaries = Read.manifests(table).get.manifests.head.partitions
      assertEquals(
        summaries.map(p => (p.field, p.lower, p.containsNaN)),
        List(
          ("y_year", Some("2026"), None),
          ("m_month", Some("2026-09"), None),
          ("h_hour", Some("2026-09-06-10"), None),
          ("score", Some("1.5"), Some(false))
        )
      )
    }
  }

  test("a manifest's entries are its files, each with what the snapshot that wrote it did to it") {
    val first =
      Read.manifests(pageviews).get.manifests.find(m => m.content == ManifestRow.Content.Data && m.specId == 0).get
    val entries = Read.manifestEntries(pageviews, first.path)
    assertEquals(
      entries.map(e => (e.name, e.status.label)).sorted,
      Vector(("de.parquet", "added"), ("us.parquet", "added"))
    )
    // Added by the first commit: the snapshot and sequence number are inherited from the manifest.
    assertEquals(entries.map(_.snapshotId).distinct, Vector(first.addedSnapshotId))
    assertEquals(entries.map(_.dataSequenceNumber).distinct, Vector(Some(first.sequenceNumber)))
    assert(entries.forall(_.file.isDefined))
    // Listed, not checked: read without the column metrics, which are most of a manifest.
    assert(entries.forall(e => e.records.isDefined && e.size.isDefined && e.file.exists(_.columns.isEmpty)), entries)
    val added = Read.snapshot(pageviews, first.addedSnapshotId.get).addedData
    assert(added.nonEmpty && added.forall(_.columns.isEmpty), added)
    val deletes = Read
      .manifests(pageviews)
      .get
      .manifests
      .find(m => m.content == ManifestRow.Content.Deletes && m.specId == 0)
      .get
    assertEquals(Read.manifestEntries(pageviews, deletes.path).map(_.content), Vector(Content.EqualityDeletes))
  }

  test("an overwrite rewrites the manifest it deletes from: the file it deleted is a tombstone, the other existing") {
    val rewritten = Read
      .manifests(evolved)
      .get
      .manifests
      .find(_.deletedFiles.exists(_ > 0))
      .getOrElse(fail("no manifest with a deleted entry"))
    val entries = Read.manifestEntries(evolved, rewritten.path)
    assertEquals(
      entries.map(e => (e.name, e.status.label)).sorted,
      Vector(("before-kept.parquet", "existing"), ("before.parquet", "deleted"))
    )
    val tombstone = entries.find(_.status == ManifestEntryRow.Status.Deleted).get
    assertEquals(tombstone.file, None)
    assertEquals(
      tombstone.snapshotId,
      Some(evolved.currentSnapshot.snapshotId),
      "the overwrite, which main was rolled back to"
    )
    assertEquals(tombstone.records, Some(100L))
  }

  test("a manifest the current snapshot does not list is the tool's own check, stated, and names it") {
    intercept[FailureException](Read.manifestEntries(pageviews, "/nowhere-m0.avro")).failure match
      case Failure.Corrupt(_, detail) => assert(detail.contains("/nowhere-m0.avro"), detail)
      case other => fail(other.toString)
  }

  // -- a snapshot in full ------------------------------------------------------

  test("the first commit added the two files and removed none, and every summary key is kept") {
    val first = Read.snapshots(pageviews).last
    val detail = Read.snapshot(pageviews, first.id)
    assertEquals(detail.addedData.map(_.name).sorted, Vector("de.parquet", "us.parquet"))
    assertEquals(detail.removedData ++ detail.addedDeletes ++ detail.removedDeletes, Vector.empty)
    assertEquals(detail.summary.toMap.get("added-records"), Some("1000"))
    assert(detail.manifestList.exists(_.contains("snap-")), detail.manifestList)
  }

  test("a delete commit adds its delete file, and lists the manifests it kept as well as the one it wrote") {
    val last = Read.snapshots(pageviews).head
    val detail = Read.snapshot(pageviews, last.id)
    assertEquals(detail.addedDeletes.map(_.name), Vector("pos-deletes.parquet"))
    assertEquals(detail.manifests.size, 4)
  }

  test("a snapshot that is not there says it has been expired, as the tool's own check") {
    intercept[FailureException](Read.snapshot(pageviews, 42L)).failure match
      case Failure.Corrupt(_, detail) => assert(detail.contains("expired"), detail)
      case other => fail(other.toString)
  }

  // -- metadata.json -----------------------------------------------------------

  test("every schema change is spelled out against the schema before it") {
    val history = Read.history(evolved)
    assertEquals(
      history.schemas.map(s => (s.schemaId, s.isCurrent, s.changes)),
      List(
        (0, false, Nil),
        (1, false, List("added url string", "added visits int")),
        (2, false, List("renamed country → country_code", "visits: int → long")),
        (3, true, List("dropped url"))
      )
    )
  }

  test("specs and sort orders keep every version, the default marked") {
    val history = Read.history(evolved)
    assertEquals(history.specs, List(VersionRow(0, None, false), VersionRow(1, Some("day(event_ts)"), true)))
    assertEquals(history.sortOrders.map(o => (o.id, o.isDefault)), List((0, false), (1, true)))
    assertEquals(history.sortOrders(1).fields, Some("event_ts asc nulls first"))
  }

  test("the snapshot log tells a rollback from a commit") {
    assertEquals(Read.history(evolved).snapshotLog.map(_.move.label), List("first", "commit", "commit", "rollback"))
    assertEquals(Read.history(pageviews).snapshotLog.map(_.move.label).distinct, List("first", "commit"))
  }

  test("statistics files are listed with their blobs, and which snapshot they are for") {
    val history = Read.history(evolved)
    assertEquals(history.statistics.size, 2)
    assertEquals(history.statistics.count(file => history.currentSnapshotId.contains(file.snapshotId)), 1)
    assertEquals(
      history.statistics.head.blobs.map(b => (b.kind, b.fields)),
      List(("apache-datasketches-theta-v1", List("id")))
    )
    val pageviewsHistory = Read.history(pageviews)
    assertEquals(pageviewsHistory.partitionStatistics.map(_.snapshotId), pageviewsHistory.currentSnapshotId.toList)
  }

  test("the metadata log lists every earlier metadata.json, oldest first") {
    val history = Read.history(evolved)
    assertEquals(name(history.metadataFile), s"v${history.previousFiles.size + 1}.metadata.json")
    assertEquals(history.previousFiles.map(entry => name(entry.file)).head, "v1.metadata.json")
  }

  // -- Puffin ------------------------------------------------------------------

  test("a statistics file's Puffin footer lists its blob, and agrees with metadata.json on the footer's size") {
    val stats = Read.history(evolved).statistics.head
    val footer = PuffinReads.footer(FileIOStorage(evolved.io), stats.path, Some(stats.size))
    assertEquals(footer.footerSize, stats.footerSize)
    assertEquals(footer.fileSize, stats.size)
    assertEquals(
      footer.blobs.map(b => (b.kind, b.fields, b.snapshotId)),
      Vector(("apache-datasketches-theta-v1", List(1), stats.snapshotId))
    )
    assertEquals(footer.properties.get("created-by"), Some("txd fixture"))
    assertEquals(footer.footerCompressed, false)
  }

  test("a file that is not Puffin is reported as corrupt, by its own last bytes") {
    val notPuffin = dir.resolve("not.puffin")
    java.nio.file.Files.writeString(notPuffin, "a text file that ends without the Puffin magic\n")
    val thrown = intercept[FailureException](PuffinReads.footer(LocalStorage, notPuffin.toString, None))
    thrown.failure match
      case Failure.Corrupt(subject, detail) =>
        assertEquals(subject, notPuffin.toString)
        assert(detail.contains("not a Puffin file"), detail)
      case other => fail(other.toString)
  }

  test("both kinds of statistics file are listed by the format that opens them") {
    assertEquals(
      Read.history(evolved).statisticsFiles.map(f => (f.kind.label, f.format)).distinct,
      List(("statistics", "puffin"))
    )
    assertEquals(
      Read.history(pageviews).statisticsFiles.map(f => (f.kind.label, f.format)),
      List(("partition statistics", "parquet"))
    )
  }

  test("a Puffin file's tabs list its blobs by the columns the table calls them") {
    val stats = Read.history(evolved).statistics.head
    val footer = PuffinReads.footer(FileIOStorage(evolved.io), stats.path, Some(stats.size))
    val tabs = PuffinPanels.file(footer, FileHints(columns = Decode.columns(evolved)))
    assertEquals(tabs.map(_.name), PuffinPanels.FileTabs)
    val blobs = text(tabs, "Blobs")
    assert(
      blobs.exists(line => line.contains("apache-datasketches-theta-v1") && line.contains(" id ")),
      blobs.mkString("\n")
    )
    assert(text(tabs, "Footer").exists(_.matches("  created by +txd fixture")), text(tabs, "Footer").mkString("\n"))
  }

  // -- storage -----------------------------------------------------------------

  test("files nothing names are orphans once old enough; a new one may still be a commit in flight") {
    val found = report(pageviews)
    assertEquals(found.orphans.map(f => name(f.path)), Vector("00000-9-failed.parquet", "snap-0-1-failed.avro"))
    assertEquals(found.recent.map(f => name(f.path)), Vector("00001-in-flight.parquet"))
    assertEquals((found.missing, found.outside, found.mismatched), (Vector.empty, Vector.empty, Vector.empty))
    assertEquals(found.referenced + found.orphans.size + found.recent.size, found.listed)
  }

  test("files the metadata names that storage does not have are missing, by what names them") {
    val found = report(clicks)
    assertEquals(found.missing.map(_.kind).distinct, Vector(NamedFile.Kind.Data))
    assertEquals(found.missing.size, 5)
    assertEquals(found.orphans, Vector.empty)
  }

  test("a location is compared by its path, its scheme and authority after") {
    val local = List("/tmp/wh/t/a.parquet", "file:/tmp/wh/t/a.parquet", "file:///tmp/wh/t/a.parquet").map(
      StorageLocation(_)
    )
    assertEquals(local.map(_.path).distinct, List("/tmp/wh/t/a.parquet"))
    assert(local.forall(_.sameStore(local.head)))
    val s3 = StorageLocation("s3://lake/t//a.parquet")
    val s3a = StorageLocation("s3a://lake/t/a.parquet")
    assertEquals(s3.path, s3a.path)
    assert(s3.sameStore(s3a))
    assert(!s3.sameStore(StorageLocation("s3://other/t/a.parquet")))
    assert(!s3.sameStore(StorageLocation("gs://lake/t/a.parquet")))
  }

  // -- panels ------------------------------------------------------------------

  test("the metadata panel shows the rollback and the schema changes") {
    val tabs = MetadataPanels.metadata(Read.history(evolved))
    assertEquals(tabs.map(_.name), MetadataPanels.MetadataTabs)
    assert(text(tabs, "Log").exists(_.trim.endsWith("rollback")), text(tabs, "Log").mkString("\n"))
    assert(
      text(tabs, "Schemas").exists(_.trim.endsWith("renamed country → country_code")),
      text(tabs, "Schemas").mkString("\n")
    )
  }

  test("the storage panel counts orphans and groups them by directory") {
    val summary = text(MetadataPanels.storage(report(pageviews)), "Summary")
    assert(summary.exists(_.matches("  orphans +2 +2\\.5 KiB .*")), summary.mkString("\n"))
    assert(summary.exists(_.trim.startsWith("data/country=DE")), summary.mkString("\n"))
  }

  test("a manifest of more entries than a panel shows lists the first, and says of how many") {
    val entry = ManifestEntryRow(
      ManifestEntryRow.Status.Added,
      None,
      None,
      None,
      "/t/data/f.parquet",
      Content.Data,
      Some(1L),
      Some(1L),
      None
    )
    val rows = Vector.tabulate(Panels.Shown + 5)(i => entry.copy(path = f"/t/data/f$i%05d.parquet"))
    val lines = text(List(Tab("Entries", MetadataPanels.entries(rows))), "Entries")
    assertEquals(lines.count(_.contains(".parquet")), Panels.Shown)
    val note = s"the first ${Render.count(Panels.Shown.toLong)} of ${Render.count(rows.size.toLong)}"
    assert(lines(1).contains(note), lines.take(3).mkString("\n"))
  }

  test("a snapshot's panel has its facts and summary, its changes, its manifests") {
    val detail = Read.snapshot(pageviews, Read.snapshots(pageviews).head.id)
    val tabs = MetadataPanels.snapshot(detail)
    assertEquals(tabs.map(_.name), MetadataPanels.SnapshotTabs)
    assert(text(tabs, "Changes").exists(_.trim.startsWith("pos-deletes.parquet")), text(tabs, "Changes").mkString("\n"))
    assertEquals(View.text(Panel("", tabs)).count(_.startsWith("MANIFESTS")), 1)
  }
