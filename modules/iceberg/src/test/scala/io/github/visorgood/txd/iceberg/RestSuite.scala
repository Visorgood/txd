// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.{Panel, View}
import org.apache.iceberg.catalog.{Catalog, Namespace, SupportsNamespaces}

import java.nio.file.Path
import scala.util.Using

/** The read commands against a REST catalog, over real HTTP.
  *
  * The same warehouse is read twice — from disk through `HadoopCatalog`, and over HTTP through
  * [[RestCatalog]] — and the two answers must agree. What this suite checks is the REST path:
  * what each command reads is checked by that command's own suite, against disk.
  */
class RestSuite extends munit.FunSuite:

  private case class Fixture(dir: Path, server: RestCatalog)

  private val rest = FunFixture[Fixture](
    setup = _ =>
      val dir = Warehouse.createTemporary()
      Fixture(dir, RestCatalog.start(dir, "demo"))
    ,
    teardown = fixture =>
      fixture.server.close()
      Warehouse.deleteRecursively(fixture.dir)
  )

  // Both a v2 table with refs and a v3 table with deletion vectors: v3 metadata carries fields
  // of its own, such as next-row-id, that have to survive the REST response too. Declared above
  // every test, because each test body captures `this` and -Wsafe-init checks it is complete.
  private val tables = List(Warehouse.configured, Warehouse.lineage)

  /** One read, done through both catalogs: first from disk, then over HTTP. */
  private def both[A](fixture: Fixture)(read: Catalog & SupportsNamespaces => A): (A, A) =
    val fromDisk = Using.resource(Iceberg.open(CatalogRef.at(fixture.dir.toString)))(read)
    val overHttp = Using.resource(Iceberg.open(fixture.server.ref))(read)
    (fromDisk, overHttp)

  // -- the same answers as from disk -----------------------------------------

  rest.test("ls sees the same namespaces and tables at every level") { fixture =>
    for namespace <- List(Namespace.empty, Namespace.of("prod"), Namespace.of("prod", "events")) do
      val (fromDisk, overHttp) = both(fixture)(Iceberg.list(_, namespace))
      assertEquals(overHttp, fromDisk, s"at '${namespace.toString}'")
  }

  rest.test("a nested namespace survives the %1F encoding of its levels") { fixture =>
    // `prod.events` travels as `prod%1Fevents` in both the path and the `parent` parameter.
    val (_, overHttp) = both(fixture)(Iceberg.list(_, Namespace.of("prod", "events")))
    assertEquals(
      overHttp,
      List(
        CatalogEntry.TableEntry(TableName.parse("prod.events.clicks")),
        CatalogEntry.TableEntry(TableName.parse("prod.events.impressions"))
      )
    )
  }

  rest.test("describe renders the same tables") { fixture =>
    for table <- tables do
      val (fromDisk, overHttp) = both(fixture) { catalog =>
        val description = Iceberg.describe(catalog, table)
        View.text(Panel(description.name, IcebergPanels.table(description)))
      }
      assertEquals(overHttp, fromDisk, table.toString)
  }

  rest.test("snapshots reads the same histories") { fixture =>
    for table <- tables do
      val (fromDisk, overHttp) = both(fixture)(Iceberg.snapshots(_, table))
      assertEquals(overHttp, fromDisk, table.toString)
      assert(overHttp.nonEmpty, s"${table.toString} has commits")
  }

  rest.test("refs reads the same branches and tags") { fixture =>
    val (fromDisk, overHttp) = both(fixture)(Iceberg.refs(_, Warehouse.configured))
    assertEquals(overHttp, fromDisk)
  }

  // -- no storage needed -----------------------------------------------------

  rest.test("the client was handed the FileIO that refuses storage") { fixture =>
    // Without this, every test above would pass vacuously if the client ignored `io-impl`:
    // the warehouse is on local disk, so a stray read would simply succeed.
    Using.resource(Iceberg.open(fixture.server.ref)) { catalog =>
      assertEquals(catalog.loadTable(Warehouse.configured).io.getClass, classOf[NoStorage])
    }
  }

  rest.test("reading a manifest list does touch storage, so R6 will need a real FileIO") { fixture =>
    // The boundary the read commands so far stay inside: everything in `metadata.json` comes
    // with the REST response, nothing below it does.
    Using.resource(Iceberg.open(fixture.server.ref)) { catalog =>
      val table = catalog.loadTable(Warehouse.configured)
      intercept[UnsupportedOperationException](table.currentSnapshot.allManifests(table.io))
    }
  }
