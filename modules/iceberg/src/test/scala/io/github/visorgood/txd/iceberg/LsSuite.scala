// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Render.lines
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path

/** Tests `Iceberg.list`, `Render.limitNote` and the `Render` instance for a listing — R1. */
class LsSuite extends munit.FunSuite:

  private case class Fixture(dir: Path, catalog: HadoopCatalog)

  private val warehouse = FunFixture[Fixture](
    setup = _ =>
      val dir = Warehouse.createTemporary()
      Fixture(dir, Warehouse.open(dir))
    ,
    teardown = fixture =>
      fixture.catalog.close()
      Warehouse.deleteRecursively(fixture.dir)
  )

  private def namespaceEntry(text: String) = CatalogEntry.NamespaceEntry(io.github.visorgood.txd.Namespace.parse(text))
  private def tableEntry(text: String) = CatalogEntry.TableEntry(TableName.parse(text))

  // -- listing one level at a time -------------------------------------------

  warehouse.test("the root lists top-level namespaces only") { fixture =>
    assertEquals(
      Iceberg.list(fixture.catalog, Namespace.empty),
      List(namespaceEntry("prod"), namespaceEntry("staging"))
    )
  }

  warehouse.test("a namespace lists its own children, not its grandchildren") { fixture =>
    assertEquals(
      Iceberg.list(fixture.catalog, Namespace.of("prod")),
      List(namespaceEntry("prod.events"))
    )
  }

  warehouse.test("tables are listed with their full name") { fixture =>
    assertEquals(
      Iceberg.list(fixture.catalog, Namespace.of("prod", "events")),
      List(
        tableEntry("prod.events.clicks"),
        tableEntry("prod.events.impressions")
      )
    )
  }

  test("namespaces sort above tables, so the limit keeps the same rows each run") {
    // The catalog returns filesystem order; the ordering below is ours.
    val mixed = List(
      tableEntry("a.t"),
      namespaceEntry("a.z"),
      namespaceEntry("a.b")
    ).sortBy(entry => (entry.ordinal, entry.fullName))
    assertEquals(mixed.map(_.fullName), List("a.b", "a.z", "a.t"))
  }

  // -- rendering and paging --------------------------------------------------

  test("a listing renders as aligned name and kind") {
    val entries = List(
      namespaceEntry("prod.events"),
      tableEntry("prod.events.clicks")
    )
    assertEquals(
      entries.lines,
      List(
        "prod.events         namespace",
        "prod.events.clicks  table"
      )
    )
  }

  test("an empty listing renders as nothing") {
    assertEquals(List.empty[CatalogEntry].lines, Nil)
  }

  test("no note when everything fits") {
    assertEquals(Render.limitNote(total = 3, limit = 10), None)
  }

  test("the note says how much was cut off") {
    assertEquals(
      Render.limitNote(total = 312, limit = 10),
      Some("showing 10 of 312 — raise --limit to see the rest")
    )
  }

  test("no note when the total exactly fills the limit") {
    assertEquals(Render.limitNote(total = 10, limit = 10), None)
  }

  test("limit 0 means all, so there is nothing to note") {
    assertEquals(Render.limitNote(total = 312, limit = 0), None)
  }

  test("a row shorter than the others is padded rather than crashing the aligner") {
    // `transpose` throws on ragged input, so a command with an optional trailing column would
    // otherwise crash instead of leaving the cell blank.
    assertEquals(
      Render.columns(List(List("a", "long-value"), List("bb"))),
      List("a   long-value", "bb")
    )
  }

  test("alignment uses the widest cell in each column") {
    assertEquals(
      Render.columns(List(List("a", "1"), List("bbb", "22"))),
      List("a    1", "bbb  22")
    )
  }
