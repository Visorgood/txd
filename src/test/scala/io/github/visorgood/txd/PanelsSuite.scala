// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path

/** `Panels`: what each node's panel says, built from what the fixture's tables really hold. */
class PanelsSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized
  private var catalog: HadoopCatalog = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    dir = Warehouse.createTemporary()
    catalog = Warehouse.open(dir)

  override def afterAll(): Unit =
    catalog.close()
    Warehouse.deleteRecursively(dir)

  private val pageviews = Warehouse.parquet.toString
  private val lineage = Warehouse.lineage.toString

  /** The state with these loads done and this node selected. Nothing else is needed to draw. */
  private def at(node: Node, loads: Loads): Explorer =
    Explorer(CatalogRef(dir.toString, None), loads, Set.empty, node, None, 0, running = true)

  private def filesOf(table: String) = Iceberg.files(catalog, org.apache.iceberg.catalog.TableIdentifier.parse(table))

  private lazy val files = filesOf(pageviews)
  private lazy val loads = Loads.empty.updated(Source.Files(pageviews), Loadable.Loaded(files))
  private def path(name: String) = files.files.find(_.name == name).get.path

  private def text(panel: Panel, tab: String): List[String] =
    val found =
      panel.tabs.find(_.name == tab).getOrElse(fail(s"no tab $tab in ${panel.tabs.map(_.name).mkString(", ")}"))
    View.lines(found, 160).toList.map(View.plain)

  private def cells(panel: Panel): List[Cell] =
    panel.tabs.flatMap(_.sections).flatMap {
      case Section.Facts(_, _, rows) => rows.flatMap(_.value)
      case Section.Grid(_, _, _, rows) => rows.flatten
      case Section.Text(lines) => lines.flatten
    }

  test("the partitions panel sums the files and lists each partition with its spec, since the table has two") {
    val lines = text(at(Node.Partitions(pageviews), loads).panel, "")
    assert(lines.exists(_.matches("  partitions +3")), lines.mkString("\n"))
    assert(lines.exists(_.matches("  records +1 300")), lines.mkString("\n"))
    assert(lines.exists(_.matches("  delete files +1 pos, 1 eq")), lines.mkString("\n"))
    val header = lines.indexWhere(_.trim.startsWith("PARTITION "))
    assert(lines(header).contains("SPEC"), lines(header))
    assertEquals(
      lines.drop(header + 1).map(_.trim.split(" +").take(2).toList),
      List(
        List("country=DE", "0"),
        List("country=US", "0"),
        List("country=US/event_ts_day=2026-09-07", "1")
      )
    )
  }

  test("a partition lists its files with what each one is, and how many deletes touch it") {
    val key = PartitionKey(0, "country=DE")
    val lines = text(at(Node.Partition(pageviews, key), loads).panel, "")
    val de = lines.find(_.contains("de.parquet")).get
    val eq = lines.find(_.contains("eq-deletes.parquet")).get
    assert(de.contains("data") && de.trim.endsWith("1"), de)
    assert(eq.contains("equality deletes") && eq.trim.endsWith("1"), eq)
  }

  test("a data file's Deletes tab names the delete files merged into it") {
    val panel = at(Node.File(pageviews, path("us-late.parquet")), loads).panel
    val lines = text(panel, "Deletes")
    assert(
      lines.exists(line => line.contains("position deletes") && line.contains("pos-deletes.parquet")),
      lines.mkString("\n")
    )
  }

  test("a file's columns show their metrics, and a dash where the metrics mode kept none") {
    val lines = text(at(Node.File(pageviews, path("us-late.parquet")), loads).panel, "Columns")
    val url = lines.find(_.trim.startsWith("4  url")).get
    assertEquals(url.trim.split(" +").takeRight(2).toList, List("—", "—"), url)
    val id = lines.find(_.trim.startsWith("1  id")).get
    assert(id.contains("2000") && id.contains("2299"), id)
  }

  test("a Parquet file's footer tab accounts for every byte: row groups, what follows them, the footer") {
    val late = path("us-late.parquet")
    val footer = Parquet.footer(catalog.loadTable(Warehouse.parquet).io, late)
    val panel =
      at(Node.File(pageviews, late), loads.updated(Source.Footer(pageviews, late), Loadable.Loaded(footer))).panel
    val lines = text(panel, "Footer")
    assert(lines.exists(_.startsWith("  row group data")), lines.mkString("\n"))
    assert(lines.exists(_.startsWith("  outside row groups")), lines.mkString("\n"))
    val inside = footer.rowGroups.map(_.compressedSize).sum
    val outside = footer.fileSize - 4 - inside - footer.footerLength - 8
    assert(outside > 0, "page indexes and a bloom filter follow the row groups")
    assert(lines.exists(_.contains(Render.bytes(outside))), lines.mkString("\n"))
    assertEquals(text(panel, "Row groups").head, s"ROW GROUPS  ${footer.rowGroups.size} groups, 300 rows")
  }

  test("a deletion vector has no Parquet tabs, and shows the data file it deletes from") {
    val dvs = filesOf(lineage)
    val dv = dvs.files.find(_.content == Content.DeletionVector).get
    val panel = at(Node.File(lineage, dv.path), Loads.empty.updated(Source.Files(lineage), Loadable.Loaded(dvs))).panel
    assertEquals(panel.tabs.map(_.name), List("File", "Columns", "Applies to"))
    assert(text(panel, "File").exists(_.startsWith("  referenced file")), text(panel, "File").mkString("\n"))
  }

  test("commits are coloured by what they did") {
    val history = Iceberg.snapshots(catalog, Warehouse.parquet)
    val panel =
      at(Node.Snapshots(pageviews), Loads.empty.updated(Source.History(pageviews), Loadable.Loaded(history))).panel
    val operations = cells(panel).filter(cell => cell.text == "append" || cell.text == "delete")
    assertEquals(operations.map(_.tone).distinct.toSet, Set(Tone.Good, Tone.Bad))
  }

  test("a table's panel has its overview, schema, partitioning and properties as tabs") {
    val description = Iceberg.describe(catalog, Warehouse.parquet)
    val panel =
      at(Node.Table(pageviews), Loads.empty.updated(Source.Description(pageviews), Loadable.Loaded(description))).panel
    assertEquals(panel.tabs.map(_.name), List("Overview", "Schema", "Partitioning", "Properties"))
    assert(text(panel, "Overview").exists(_.matches("  partitioned by +identity\\(country\\), day\\(event_ts\\)")))
    assert(text(panel, "Partitioning").exists(_.contains("event_ts_day")))
  }
