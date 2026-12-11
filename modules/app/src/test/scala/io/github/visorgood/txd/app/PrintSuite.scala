// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Render.lines
import io.github.visorgood.txd.iceberg.Warehouse

import java.nio.file.Path
import scala.util.Using

/** `describe`, `snapshots` and `refs`: a table's panels, printed as text (docs/architecture.md, decision 7). */
class PrintSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized

  override def beforeAll(): Unit = dir = Warehouse.createTemporary()
  override def afterAll(): Unit = Warehouse.deleteRecursively(dir)

  private val clicks = TableName.parse(Warehouse.configured.toString)
  private val impressions = TableName.parse(Warehouse.plain.toString)

  private def show(table: TableName, part: Option[String], limit: Int = 0): List[String] =
    Using.resource(Modules.registry.connect(CatalogRef.at(dir.toString))) { catalog =>
      Main.show(Session(catalog, Modules.registry), table, part, limit)
    }

  /** The unindented lines, up to the note beside a heading: the title, then the section headings. */
  private def headings(printed: List[String]): List[String] =
    printed.filter(line => line.nonEmpty && !line.startsWith(" ")).map(_.split("  ").head)

  test("describe prints the table's title, then the sections of every tab in the order the TUI has them") {
    val printed = show(clicks, None)
    assertEquals(printed.head, "prod.events.clicks")
    assertEquals(
      headings(printed).drop(1),
      List("TABLE", "CURRENT SNAPSHOT", "SCHEMA", "PARTITION SPEC", "SORT ORDER", "PROPERTIES")
    )
    assert(
      printed.exists(_.matches("  partitioned by +day\\(event_ts\\), identity\\(country\\)")),
      printed.mkString("\n")
    )
  }

  test("snapshots and refs print the node of that name right under the table") {
    val snapshots = show(clicks, Some("snapshots"))
    assertEquals(snapshots.head, "prod.events.clicks · snapshots")
    assertEquals(headings(snapshots).drop(1), List("SNAPSHOTS"))
    val refs = show(clicks, Some("refs"))
    assertEquals(refs.head, "prod.events.clicks · refs")
    assert(refs.exists(_.trim.startsWith(Warehouse.weeklyTag)), refs.mkString("\n"))
  }

  test("--limit keeps the first rows of a grid and says how many were left out") {
    val printed = show(clicks, Some("snapshots"), limit = 1)
    assertEquals(printed.last, "showing 1 of 2 — raise --limit to see the rest")
    assertEquals(printed.count(_.matches("  \\d+ .*")), 1, printed.mkString("\n"))
    assertEquals(show(clicks, Some("snapshots"), limit = 2).count(_.matches("  \\d+ .*")), 2)
  }

  test("a table never written to prints its panel all the same") {
    assertEquals(show(impressions, Some("snapshots")).last, "SNAPSHOTS  none — the table has never been written to")
  }

  test("a part the table's format does not have is the format's answer, with describe as the way on") {
    val session = Toy.session()
    val table = TableName.parse("db.t")
    val failure = intercept[FailureException](Main.show(session, table, Some("snapshots"), 0)).failure
    assertEquals(failure, Failure.NotInFormat("snapshots", "toy", "db.t", Toy.ref))
    assertEquals(
      failure.lines,
      List(
        "error: toy tables have no snapshots",
        "       see what this one has: txd describe http://localhost:8181/catalog --warehouse demo db.t"
      )
    )
  }
