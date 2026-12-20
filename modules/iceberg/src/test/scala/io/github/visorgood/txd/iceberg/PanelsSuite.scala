// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*
import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path

/** `IcebergPanels`: what each Iceberg node's panel says, built from what the fixture's tables really hold. */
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

  private def filesOf(table: String) = Gathered.of(catalog, org.apache.iceberg.catalog.TableIdentifier.parse(table))

  private lazy val files = filesOf(pageviews)
  private def path(name: String) = files.files.find(_.name == name).get.path

  private def text(tabs: List[Tab], tab: String): List[String] =
    val found = tabs.find(_.name == tab).getOrElse(fail(s"no tab $tab in ${tabs.map(_.name).mkString(", ")}"))
    View.lines(found, 160).toList.map(View.plain)

  private def cells(tabs: List[Tab]): List[Cell] =
    tabs.flatMap(_.sections).flatMap {
      case Section.Facts(_, _, rows) => rows.flatMap(_.value)
      case Section.Grid(_, _, _, rows) => rows.flatten
      case Section.Text(lines) => lines.flatten
      case Section.Prose(lines) => lines.flatMap(line => line.lead ::: line.text)
    }

  test("the partitions panel sums the files and lists the specs, since the table has files under two") {
    val lines = text(IcebergPanels.partitions(files.index), "")
    assert(lines.exists(_.matches("  partitions +3")), lines.mkString("\n"))
    assert(lines.exists(_.matches("  records +1 300")), lines.mkString("\n"))
    assert(lines.exists(_.matches("  delete files +1 pos, 1 eq")), lines.mkString("\n"))
    val header = lines.indexWhere(_.trim.startsWith("SPEC "))
    assert(header >= 0, lines.mkString("\n"))
    assert(lines(header).contains("PARTITIONS"), lines(header))
    assertEquals(
      lines.drop(header + 1).map(_.trim.split(" +").take(3).toList),
      List(List("spec", "0", "2"), List("spec", "1", "1"))
    )
  }

  test("a spec's panel lists its first field's values; a level below, the next field's") {
    val spec = text(IcebergPanels.level(files.index, PartitionPrefix(0, Vector.empty)), "")
    val header = spec.indexWhere(_.trim.startsWith("COUNTRY "))
    assert(header >= 0, spec.mkString("\n"))
    assertEquals(spec.drop(header + 1).map(_.trim.split(" +").head), List("DE", "US"))
    val us = text(IcebergPanels.level(files.index, PartitionPrefix(1, Vector("US"))), "")
    assert(us.exists(_.matches("  country +US +identity\\(country\\)")), us.mkString("\n"))
    assert(us.exists(_.matches("  partitions +1")), us.mkString("\n"))
    val days = us.indexWhere(_.trim.startsWith("EVENT_TS_DAY "))
    assert(days >= 0 && !us(days).contains("PARTITIONS"), us.mkString("\n"))
    assertEquals(us.drop(days + 1).map(_.trim.split(" +").head), List("2026-09-07"))
  }

  test("a partition lists its files with what each one is, and how many deletes touch it") {
    val key = PartitionKey(0, PartitionTuple(Vector("DE")))
    val lines = text(IcebergPanels.partition(files.index, key, Some(Loadable.Loaded(files.partitions(key)))), "")
    val de = lines.find(_.contains("de.parquet")).get
    val eq = lines.find(_.contains("eq-deletes.parquet")).get
    assert(de.contains("data") && de.trim.endsWith("1"), de)
    assert(eq.contains("equality deletes") && eq.trim.endsWith("1"), eq)
  }

  test("a data file's Deletes tab names the delete files merged into it") {
    val lines = text(files.fileTabs(path("us-late.parquet")), "Deletes")
    assert(
      lines.exists(line => line.contains("position deletes") && line.contains("pos-deletes.parquet")),
      lines.mkString("\n")
    )
  }

  test("a file's columns show their metrics, and a dash where the metrics mode kept none") {
    val lines = text(files.fileTabs(path("us-late.parquet")), "Columns")
    val url = lines.find(_.trim.startsWith("4  url")).get
    assertEquals(url.trim.split(" +").takeRight(2).toList, List("–", "–"), url)
    val id = lines.find(_.trim.startsWith("1  id")).get
    assert(id.contains("2000") && id.contains("2299"), id)
  }

  test("a deletion vector shows the data file it deletes from") {
    val dvs = filesOf(lineage)
    val dv = dvs.files.find(_.content == Content.DeletionVector).get
    val tabs = dvs.fileTabs(dv.path)
    assertEquals(tabs.map(_.name), List("File", "Columns", "Applies to"))
    assert(text(tabs, "File").exists(_.startsWith("  referenced file")), text(tabs, "File").mkString("\n"))
  }

  test("commits are coloured by what they did") {
    val history = Read.snapshots(catalog, Warehouse.parquet)
    val operations =
      cells(IcebergPanels.history(history)).filter(cell => cell.text == "append" || cell.text == "delete")
    assertEquals(operations.map(_.tone).distinct.toSet, Set(Tone.Good, Tone.Bad))
  }

  test("a table's panel has its overview, schema, partitioning and properties as tabs") {
    val description = Read.describe(catalog, Warehouse.parquet)
    val tabs = IcebergPanels.table(description)
    assertEquals(tabs.map(_.name), List("Overview", "Schema", "Partitioning & Sorting", "Properties"))
    assert(text(tabs, "Overview").exists(_.matches("  partitioned by +identity\\(country\\), day\\(event_ts\\)")))
    assert(text(tabs, "Partitioning & Sorting").exists(_.contains("event_ts_day")))
  }

  test("a file's own tabs come first, then the ones its format adds") {
    val extra = List(Tab("Row groups", Nil))
    assertEquals(
      files.fileTabs(path("de.parquet"), extra).map(_.name),
      List("File", "Columns", "Deletes", "Row groups")
    )
  }

  test("a partition's sums show at once; its files wait for their read, and its Columns for theirs") {
    val key = PartitionKey(0, PartitionTuple(Vector("DE")))
    val waiting = text(IcebergPanels.partition(files.index, key, Some(Loadable.Loading)), "")
    assert(waiting.exists(_.matches("  data files +1")), waiting.mkString("\n"))
    assertEquals(waiting.takeRight(2), List("FILES", "loading…"))
    val de = files.partitionOf(path("de.parquet"))
    val tabs = IcebergPanels.file(files.index, de, de.byPath(path("de.parquet")), Some(Loadable.Loading), Nil)
    assertEquals(text(tabs, "Columns"), List("loading…"))
  }

  test("a delete file lists the data files it applies to; one outside the partition read is named only") {
    val eq = files.named("eq-deletes.parquet")
    val lines = text(files.fileTabs(eq.path), "Applies to")
    val de = lines.find(_.contains("de.parquet")).get
    assert(de.contains("data") && de.contains("600"), de)
    // As an equality delete written unpartitioned would be: its targets in other partitions.
    val alone = PartitionFiles(eq.partition, Vector(eq))
    val named =
      text(IcebergPanels.file(files.index, alone, eq, None, Nil), "Applies to").find(_.contains("de.parquet")).get
    assertEquals(named.trim.split(" +").toList, List("–", "–", "–", "de.parquet"))
  }
