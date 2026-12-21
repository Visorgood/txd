// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Render.lines
import io.github.visorgood.txd.app.S3Server.all
import io.github.visorgood.txd.iceberg.*
import io.github.visorgood.txd.parquet.Parquet
import org.apache.iceberg.{HasTableOperations, Table}
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.inmemory.InMemoryCatalog

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.{Duration, Instant}
import java.util.UUID
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** A table with no catalog: found by its directory, or by one of its metadata files (R13). */
class PathSuite extends munit.FunSuite:

  /** A command pointed at a location, run as the command line would run it. */
  private def attempt(invocation: Invocation[CatalogRef]): Either[Failure, Unit] =
    Main.attempt(invocation.map(Target.At(_)))

  private var dir: Path = scala.compiletime.uninitialized

  override def beforeAll(): Unit = dir = Warehouse.createTemporary()
  override def afterAll(): Unit = Warehouse.deleteRecursively(dir)

  private def directoryOf(id: TableIdentifier): Path =
    id.namespace.levels.foldLeft(dir)(_.resolve(_)).resolve(id.name)

  private def session[A](ref: CatalogRef)(body: Session => A): A =
    Using.resource(Modules.registry.connect(ref))(catalog => body(Session(catalog, Modules.registry)))

  /** The one table at `ref`, opened, and what is wanted of it. */
  private def opened[A](ref: CatalogRef)(body: IcebergTable => A): A =
    session(ref)(s => body(s.open(Main.named(s, None)).asInstanceOf[IcebergTable]))

  private def metadataLocation(table: Table): String =
    table.asInstanceOf[HasTableOperations].operations.current.metadataFileLocation

  private def describe(location: String): Either[Failure, Unit] =
    attempt(Invocation.Describe(CatalogRef.at(location), None))

  test("a table's directory is a catalog of that one table, taken before a directory catalog would take it") {
    val ref = CatalogRef.at(directoryOf(Warehouse.configured).toString)
    assertEquals(Modules.registry.connectorFor(ref).map(_.name), Some("path"))
    assertEquals(Modules.registry.connectorFor(CatalogRef.at(dir.toString)).map(_.name), Some("hadoop"))
    session(ref) { s =>
      assertEquals(s.catalog.list(Namespace.root), List(CatalogEntry.TableEntry(TableName(Namespace.root, "clicks"))))
      assertEquals(s.catalog.list(Namespace.of("prod")), Nil)
    }
  }

  test("a location in a store this build cannot read is a directory catalog's: Hadoop's file systems reach it") {
    for location <- List("hdfs://namenode:8020/warehouse", "abfss://lake@account.dfs.core.windows.net/warehouse") do
      assertEquals(Modules.registry.connectorFor(CatalogRef.at(location)).map(_.name), Some("hadoop"), location)
    assertEquals(Modules.registry.connectorFor(CatalogRef.at("s3://bucket/warehouse")).map(_.name), Some("path"))
  }

  test("described by its directory, a table prints what its catalog prints, under the directory's name") {
    val name = TableName.parse(Warehouse.configured.toString)
    for part <- List(None, Some("snapshots"), Some("refs")) do
      val byCatalog = session(CatalogRef.at(dir.toString))(Main.show(_, name, part, 0))
      val byPath = session(CatalogRef.at(directoryOf(Warehouse.configured).toString))(s =>
        Main.show(s, Main.named(s, None), part, 0)
      )
      assertEquals(byPath.head, byCatalog.head.replace("prod.events.clicks", "clicks"))
      assertEquals(byPath.tail, byCatalog.tail)
  }

  test("a metadata file opens that version of the table, whatever is newer") {
    val metadata = directoryOf(Warehouse.configured).resolve("metadata")
    val first = metadata.resolve("v1.metadata.json").toString
    val newest = opened(CatalogRef.at(metadata.getParent.toString)) { table =>
      assertEquals(table.loaded.snapshots.asScala.size, 2)
      assertEquals(TableContext(table.loaded).newerMetadata, None)
      metadataLocation(table.loaded)
    }
    opened(CatalogRef.at(first)) { table =>
      assertEquals(table.name, "clicks")
      assertEquals(metadataLocation(table.loaded), first)
      assertEquals(table.loaded.currentSnapshot, null)
      // And it knows it is not the table now: what it says of the table has to say so.
      assertEquals(TableContext(table.loaded).newerMetadata, Some(newest))
    }
  }

  test("opened at an older metadata file, its storage counts the newest's files as named, not as orphans") {
    val table = directoryOf(Warehouse.parquet)
    def report(location: String) = opened(CatalogRef.at(location)) { opened =>
      StorageReads.report(TableContext(opened.loaded), LocalStorage, Instant.now, Duration.ofDays(3))
    }
    val now = report(table.toString)
    val first = report(table.resolve("metadata/v1.metadata.json").toString)
    assert(now.orphans.nonEmpty)
    assertEquals(first.orphans.map(_.path), now.orphans.map(_.path))
    assertEquals(first.recent.map(_.path), now.recent.map(_.path))
    assertEquals((now.newerMetadata, first.newerMetadata.map(_.split('/').last)), (None, Some("v7.metadata.json")))
  }

  test("the version hint names the current version, or the versions after it; without one, the highest") {
    val copy = Files.createTempDirectory("txd-path-")
    try
      val source = directoryOf(Warehouse.configured).resolve("metadata")
      val metadata = Files.createDirectories(copy.resolve("clicks/metadata"))
      Using
        .resource(Files.list(source))(_.iterator.asScala.toList)
        .foreach(file => Files.copy(file, metadata.resolve(file.getFileName.toString)))
      val newest = Using
        .resource(Files.list(metadata))(_.iterator.asScala.toList)
        .map(_.getFileName.toString)
        .flatMap(name => IcebergPath.version(name).filter(_ => name.endsWith(".metadata.json")))
        .max
      val table = copy.resolve("clicks").toString
      def current = opened(CatalogRef.at(table))(t => metadataLocation(t.loaded).split('/').last)
      assertEquals(current, s"v$newest.metadata.json")
      // A hint written before the last commits is behind: the versions after it are read, as
      // Iceberg reads them – up to the first one missing, so a stray file past a gap is not.
      Files.writeString(metadata.resolve("version-hint.text"), "1", UTF_8)
      assertEquals(current, s"v$newest.metadata.json")
      val stray = newest + 2
      Files.copy(metadata.resolve(s"v$newest.metadata.json"), metadata.resolve(s"v$stray.metadata.json"))
      assertEquals(current, s"v$newest.metadata.json")
      Files.delete(metadata.resolve("version-hint.text"))
      assertEquals(current, s"v$stray.metadata.json")
    finally Warehouse.deleteRecursively(copy)
  }

  test("metadata files are numbered by version, as a Hadoop table or a catalog names them") {
    assertEquals(IcebergPath.version("s3://b/t/metadata/v12.metadata.json"), Some(12L))
    assertEquals(IcebergPath.version("v3.gz.metadata.json"), Some(3L))
    assertEquals(IcebergPath.version("/t/metadata/00042-6b1c0a1e-0f0e-4b5c-9d3a-1c2b3a4d5e6f.metadata.json"), Some(42L))
    assertEquals(IcebergPath.version("snap-1-1-x.avro"), None)
    assertEquals(PathConnector.root("/t/metadata/v1.metadata.json"), "/t")
    assertEquals(PathConnector.root("s3://b/t/"), "s3://b/t")
  }

  test("opened by path, a table is read through the tool's own storage: files, footers, orphans") {
    opened(CatalogRef.at(directoryOf(Warehouse.parquet).toString)) { table =>
      assertEquals(table.storage, LocalStorage)
      val files = Gathered.of(table.loaded)
      assertEquals(files.index.partitions.size, 3)
      val late = files.named("us-late.parquet")
      assertEquals(Parquet.footer(table.storage, late.path).rowCount, 300L)
      val report = Read.storageReport(table.loaded, table.storage, Instant.now, Duration.ofDays(3))
      assertEquals(report.orphans.map(_.path.split('/').last), Vector("00000-9-failed.parquet", "snap-0-1-failed.avro"))
      assertEquals(report.missing, Vector.empty)
      // Hadoop wrote a checksum beside every metadata file; neither lists them.
      assertEquals(report.recent.map(_.path.split('/').last), Vector("00001-in-flight.parquet"))
    }
  }

  test("through a catalog too, local files are read with the tool's local store, the rest with the table's FileIO") {
    session(CatalogRef.at(dir.toString)) { s =>
      val table = s.open(TableName.parse(Warehouse.parquet.toString)).asInstanceOf[IcebergTable]
      table.storage match
        case LocalFirst(local, rest) =>
          assertEquals(local, LocalStorage)
          assert(rest.isInstanceOf[FileIOStorage], rest)
        case other => fail(s"expected local files apart, got ${other.toString}")
      val report = Read.storageReport(table.loaded, table.storage, Instant.now, Duration.ofDays(3))
      assertEquals(report.orphans.map(_.path.split('/').last), Vector("00000-9-failed.parquet", "snap-0-1-failed.avro"))
    }
  }

  test("read-only by construction: the table refuses a commit, and its storage a write") {
    opened(CatalogRef.at(directoryOf(Warehouse.configured).toString)) { table =>
      val _ = intercept[UnsupportedOperationException](table.loaded.updateProperties().set("k", "v").commit())
      val _ = intercept[UnsupportedOperationException](table.loaded.io.newOutputFile("/tmp/never"))
    }
  }

  test("a location with no table is said to be none; a catalog of many tables asks for a name") {
    val missing = directoryOf(Warehouse.configured).resolve("metadata/v99.metadata.json").toString
    assertEquals(describe(missing), Left(Failure.NoTable(missing, List("iceberg"))))
    val notATable = CatalogRef.at(dir.resolve("prod").toString).updated(CatalogRef.Type, "path")
    assertEquals(
      attempt(Invocation.Describe(notATable, None)),
      Left(Failure.NoTable(dir.resolve("prod").toString, List("iceberg")))
    )
    assertEquals(
      Failure.NoTable("/x", List("iceberg")).lines,
      List(
        "error: no table at /x",
        "       no iceberg metadata there: name a table's directory, or a metadata file in it"
      )
    )
    val warehouse = CatalogRef.at(dir.toString)
    val shown = dir.toString
    assertEquals(describe(dir.toString), Left(Failure.TableNotNamed(warehouse)))
    assertEquals(
      Failure.TableNotNamed(warehouse).lines,
      List(s"error: name a table: $shown is a catalog, not one table", s"       list what is there: txd ls $shown")
    )
  }

  test("in S3, a table no catalog vends keys for is read with the client's own, from its metadata to a footer") {
    val keys = S3Server.Keys("own-key", "own-secret", "own-token")
    val s3 = S3Server.start(keys)
    try
      val id = TableIdentifier.of(org.apache.iceberg.catalog.Namespace.of("staging"), "pageviews")
      // Its own bucket: InMemoryFileIO keeps one map for the whole JVM.
      val bucket = s"lake-${UUID.randomUUID.toString.take(8)}"
      val written = Using.resource(InMemoryCatalog()) { backend =>
        backend.initialize("memory", Map("warehouse" -> s"s3://$bucket").asJava)
        backend.createNamespace(id.namespace)
        Warehouse.createPageviews(backend, id)
      }
      // A catalog writes `00002-<uuid>.metadata.json` and no version hint: the number decides.
      assert(metadataLocation(written).matches(".*/metadata/\\d{5}-.*\\.metadata\\.json"), metadataLocation(written))
      val ref = CatalogRef(Map(CatalogRef.Warehouse -> written.location) ++ keys.vendedFor(s3))
      assertEquals(Modules.registry.connectorFor(ref).map(_.name), Some("path"))
      opened(ref) { table =>
        assertEquals(table.name, "pageviews")
        assertEquals(metadataLocation(table.loaded), metadataLocation(written))
        assertEquals(table.loaded.currentSnapshot.snapshotId, written.currentSnapshot.snapshotId)
        val late = Gathered.of(table.loaded).named("us-late.parquet")
        assertEquals(Parquet.footer(table.storage, late.path).rowCount, 300L)
      }
      val requests = s3.requests.all
      assert(requests.exists(request => request.method == "GET" && request.path == bucket), "the metadata is listed")
      assertEquals(requests.flatMap(_.accessKeyId).distinct, List("own-key"))
    finally s3.close()
  }
