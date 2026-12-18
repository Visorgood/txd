// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.orc

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*

import java.nio.file.{Files, Path}
import java.util.Comparator

/** An ORC file in the tree: its stripes and their columns, and the panels drawn from its tail and
  * a stripe's own read – on a file orc-core writes here.
  */
class OrcTreeSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized
  private var orc: OrcFile = scala.compiletime.uninitialized

  // The table renamed `name` since the file was written; it still knows it by its field id, in
  // the attribute it names.
  private val hints = FileHints(
    columns = List(
      ColumnHint(Some(1), None, "id", "long", valueCount = Some(Written.Rows.toLong), nullCount = Some(0)),
      ColumnHint(Some(2), None, "full_name", "string", valueCount = Some(Written.Rows.toLong), nullCount = Some(999))
    ),
    properties = Written.idHints,
    records = Some(Written.Rows.toLong)
  )

  override def beforeAll(): Unit =
    dir = Files.createTempDirectory("txd-orc-tree")
    orc = OrcFile(LocalStorage, Written.write(dir).toString, Toy.session())(hints)

  override def afterAll(): Unit =
    Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(Files.delete)

  private def run[A](loads: Loads, source: Source[A]): Loads = loads.updated(source, Loadable.Loaded(source.fetch()))
  private lazy val read = run(Loads.empty, orc.tail)
  private def text(tabs: List[Tab], name: String): List[String] =
    View.lines(tabs.find(_.name == name).get, 200).toList.map(View.plain)

  test("opening a file reads nothing: it is a value, equal to the same file opened again") {
    assertEquals(OrcFormat.open(LocalStorage, orc.path, FileHints.none, orc.session), orc)
    assertEquals(orc.needs(Loads.empty), List(TailSource(orc)))
    assertEquals(orc.feeds(Loads.empty), Some(TailSource(orc)))
    assertEquals(orc.tabs(Loads.empty).map(_.name), OrcPanels.FileTabs)
  }

  test("a file's parts are its stripes, once its tail is read") {
    assertEquals(orc.parts(Loads.empty), Nil)
    val stripes = read.loaded(orc.tail).get.stripes
    assertEquals(orc.parts(read), stripes.toList.map(s => OrcNode.Stripe(orc, s.ordinal)))
  }

  test("a stripe opens onto every column below the root, and reads its own footer when selected") {
    val stripe = OrcNode.Stripe(orc, 1)
    assert(stripe.isExpandable(read))
    assertEquals(stripe.children(read).map(_.label(read)), read.loaded(orc.tail).get.leaves.toList.map(_.name))
    assertEquals(stripe.needs(Loads.empty), List(TailSource(orc)))
    val source = orc.stripe(read, 1).get
    assertEquals(stripe.needs(read), List(TailSource(orc), source))
    // Until the stripe's own read lands, what comes from it says it is on its way.
    val waiting = text(stripe.tabs(read), "")
    assert(waiting.exists(_.startsWith("COLUMNS")), waiting.mkString("\n"))
    assert(waiting.exists(_.contains("loading…")), waiting.mkString("\n"))
    val shown = text(stripe.tabs(run(read, source)), "")
    // Three cities, distinct names: a dictionary for the one, none for the other.
    assert(
      shown.exists(line => line.trim.startsWith("address.city") && line.contains("dictionary_v2, 3 entries")),
      shown.mkString("\n")
    )
    assert(shown.exists(line => line.trim.startsWith("name ") && line.contains("direct_v2")), shown.mkString("\n"))
    assert(shown.exists(_.startsWith("  writer time zone")), shown.mkString("\n"))
  }

  test("the stripe's statistics bound its own rows, with a bloom filter where the writer kept one") {
    val stripe = OrcNode.Stripe(orc, 0)
    val loads = run(read, orc.stripe(read, 0).get)
    val stats = text(stripe.tabs(loads), "").dropWhile(!_.startsWith("STATISTICS")).drop(3).takeWhile(_.nonEmpty)
    val rows = read.loaded(orc.tail).get.stripes(0).rowCount
    // Column, values, nulls, min, max.
    val id = stats.find(_.trim.startsWith("id")).get.trim.split(" +").toList
    assertEquals(id.take(5), List("id", Render.count(rows), "0", "0", (rows - 1).toString))
    assert(stats.find(_.trim.startsWith("name")).exists(!_.trim.endsWith("–")), stats.mkString("\n"))
  }

  test("a column in a stripe shows its streams and its row index") {
    val column = OrcNode.Column(orc, 0, 1)
    val footered = run(read, orc.stripe(read, 0).get)
    val loads = run(footered, orc.rowIndex(footered, 0, 1).get)
    assertEquals(column.needs(loads), List(orc.tail, orc.stripe(read, 0).get, orc.rowIndex(footered, 0, 1).get))
    val tabs = column.tabs(loads)
    assertEquals(tabs.map(_.name), OrcPanels.ColumnTabs)
    val facts = text(tabs, "Column")
    assert(facts.exists(_.matches("  encoding +direct_v2")), facts.mkString("\n"))
    assert(facts.exists(_.trim.startsWith("ROW_INDEX")), facts.mkString("\n"))
    assert(facts.exists(_.matches("  field id +1  id, long")), facts.mkString("\n"))
    assert(facts.exists(_.matches("  attributes +iceberg.id=1")), facts.mkString("\n"))
    val index = text(tabs, "Row index")
    val entries = loads.loaded(orc.rowIndex(footered, 0, 1).get).get
    val noun = if entries.size == 1 then "entry" else "entries"
    assertEquals(index.head, "ROW INDEX")
    assert(index(1).startsWith(s"${entries.size.toString} $noun of up to"), index.mkString("\n"))
  }

  test("the footer accounts for the tail; the schema shows the table's name for each field id") {
    val tabs = orc.tabs(read)
    val footer = text(tabs, "Footer")
    assert(footer.exists(_.matches("  compression +zlib  in blocks of .*")), footer.mkString("\n"))
    assert(footer.exists(_.startsWith("  metadata")), footer.mkString("\n"))
    val name = footer.dropWhile(!_.startsWith("SCHEMA")).find(_.contains(" name "))
    assert(name.exists(_.contains("full_name")), footer.mkString("\n"))
  }

  private def counts(properties: Map[String, String]): List[String] =
    val other = OrcFile(orc.storage, orc.path, orc.session)(hints.copy(properties = properties))
    text(other.tabs(run(Loads.empty, other.tail)), "Check")
      .dropWhile(!_.startsWith("COUNTS"))
      .drop(3)
      .takeWhile(_.nonEmpty)

  test("a table that keeps field ids in another attribute finds none here: each column is told so") {
    val rows = counts(Map(OrcFormat.FieldIdAttribute -> "writer.id"))
    assert(rows.nonEmpty && rows.forall(_.trim.endsWith("no field id")), rows.mkString("\n"))
  }

  test("with no attribute named, no column has a field id: ORC has none of its own, and that is no news") {
    val rows = counts(Map.empty)
    assert(rows.nonEmpty && rows.forall(_.trim.endsWith("no table column of this name")), rows.mkString("\n"))
    val unnamed = OrcFile(orc.storage, orc.path, orc.session)(hints.copy(properties = Map.empty))
    val loads = run(Loads.empty, unnamed.tail)
    // A table format's other keys are no field id either.
    val other = OrcFormat.fieldId(
      loads.loaded(unnamed.tail).get.columns(1),
      FileHints(properties = Map("avro.x" -> "iceberg.id"))
    )
    assertEquals(other, None)
  }

  test("the Check tab compares counts with the table's, and says where they differ") {
    val check = text(orc.tabs(read), "Check")
    val rows = Render.count(Written.Rows.toLong)
    assert(check.contains(s"  records  $rows  in the table, $rows  in the tail  same"), check.mkString("\n"))
    val counts = check.dropWhile(!_.startsWith("COUNTS")).drop(3).takeWhile(_.nonEmpty)
    assert(counts.find(_.trim.startsWith("id")).exists(_.trim.endsWith("same")), counts.mkString("\n"))
    // The table says 999 nulls, the file has a thousand.
    assert(counts.find(_.trim.startsWith("name")).exists(_.trim.endsWith("differs by 1")), counts.mkString("\n"))
    assert(counts.find(_.trim.startsWith("tags._elem")).exists(_.contains("no metrics")), counts.mkString("\n"))
  }
