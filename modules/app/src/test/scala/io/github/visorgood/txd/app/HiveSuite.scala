// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.hive.Metastore
import io.github.visorgood.txd.iceberg.Warehouse
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.{HasTableOperations, Table}

import java.nio.file.Path
import scala.util.Using

/** The fixture's tables, registered in a metastore as Iceberg's catalog for Hive registers them,
  * and read through it: what the metastore resolves a name to, the table's format opens.
  */
class HiveSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized
  private var metastore: Metastore = scala.compiletime.uninitialized

  private def metadataOf(id: TableIdentifier): String =
    Using.resource(Warehouse.open(dir)) { catalog =>
      catalog.loadTable(id).asInstanceOf[Table & HasTableOperations].operations.current.metadataFileLocation
    }

  override def beforeAll(): Unit =
    dir = Warehouse.createTemporary()
    val clicks = metadataOf(Warehouse.configured)
    val pageviews = metadataOf(TableIdentifier.of("staging", "pageviews"))
    metastore = Metastore.start(
      List("prod", "staging"),
      List(
        // One level of namespace in a metastore: `prod.events.clicks` is registered as `prod.clicks`.
        Metastore.iceberg("prod", "clicks", clicks.stripSuffix("/metadata/" + clicks.split('/').last), clicks),
        // As a metastore on a local warehouse writes it: a `file:` URI.
        Metastore.iceberg("staging", "pageviews", "file:" + dir.resolve("staging/pageviews"), "file:" + pageviews),
        Metastore.table(
          "staging",
          "orders",
          dir.resolve("staging/orders").toString,
          Map("spark.sql.sources.provider" -> "delta")
        )
      )
    )

  override def afterAll(): Unit =
    metastore.close()
    Warehouse.deleteRecursively(dir)

  private def ref = CatalogRef.at(metastore.uri.toString)

  private def session[A](body: Session => A): A =
    Using.resource(Modules.registry.connect(ref))(catalog => body(Session(catalog, Modules.registry)))

  test("a metastore's address, typed as the location, is taken by the hive connector") {
    assertEquals(Modules.registry.connectorFor(ref).map(_.name), Some("hive"))
  }

  test("ls lists the databases, then each database's Iceberg tables") {
    session { s =>
      assertEquals(s.catalog.list(Namespace.root).map(_.fullName), List("prod", "staging"))
      assertEquals(s.catalog.list(Namespace.of("staging")).map(_.fullName), List("staging.pageviews"))
    }
  }

  test("described through the metastore, a table prints what the warehouse prints, under its name there") {
    for part <- List(None, Some("snapshots"), Some("refs")) do
      val byMetastore = session(Main.show(_, TableName.parse("prod.clicks"), part, 0))
      val byWarehouse =
        Using.resource(Modules.registry.connect(CatalogRef.at(dir.toString)))(c =>
          Main.show(Session(c, Modules.registry), TableName.parse(Warehouse.configured.toString), part, 0)
        )
      assertEquals(byMetastore.head, byWarehouse.head.replace("prod.events.clicks", "prod.clicks"), part)
      assertEquals(byMetastore.tail, byWarehouse.tail, part)
  }

  test("a metadata location given as a file: URI is read from the local disk") {
    assert(session(Main.show(_, TableName.parse("staging.pageviews"), None, 0)).nonEmpty)
    assertEquals(
      Main.attempt(Invocation.Describe(Target.At(ref), Some(TableName.parse("staging.pageviews")))),
      Right(())
    )
  }

  test("a table of a format this build does not read says which formats it reads") {
    assertEquals(
      Main.attempt(Invocation.Describe(Target.At(ref), Some(TableName.parse("staging.orders")))),
      Left(Failure.Unsupported("table format", "delta", List("iceberg")))
    )
  }

  test("the stand's catalogs file names its two metastores, the first the default") {
    val path = java.nio.file.Path.of("dev/hive-metastore/catalogs.yaml")
    val text = java.nio.file.Files.readString(
      if java.nio.file.Files.exists(path) then path else java.nio.file.Path.of("../..").resolve(path)
    )
    val file = CatalogsFile.parse(path, text).fold(problems => fail(problems.toList.mkString("\n")), identity)
    assertEquals(file.default, Some("hms4"))
    assertEquals(
      file.catalogs.map((name, ref) => name -> ref.uri),
      Map("hms4" -> Some("thrift://localhost:9083"), "hms3" -> Some("thrift://localhost:9084"))
    )
    assertEquals(file.catalogs("hms3").get(io.github.visorgood.txd.hive.HiveConnector.ListAllTables), Some("true"))
  }
