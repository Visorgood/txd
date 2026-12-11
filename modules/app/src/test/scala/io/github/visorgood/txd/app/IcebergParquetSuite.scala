// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*
import io.github.visorgood.txd.iceberg.*
import io.github.visorgood.txd.parquet.{Parquet, ParquetPanels}
import org.apache.iceberg.Table
import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path

/** The Parquet files Iceberg writes, as the two modules see them together: what Iceberg records
  * about a file agrees with what its footer says.
  *
  * On the fixture's `staging.pageviews`, read through the table's own FileIO.
  */
class IcebergParquetSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized
  private var catalog: HadoopCatalog = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    dir = Warehouse.createTemporary()
    catalog = Warehouse.open(dir)

  override def afterAll(): Unit =
    catalog.close()
    Warehouse.deleteRecursively(dir)

  private lazy val table: Table = catalog.loadTable(Warehouse.parquet)
  private lazy val files = Iceberg.files(catalog, Warehouse.parquet)
  private lazy val storage = FileIOStorage(table.io)

  private def rowOf(name: String) = files.files.find(_.name == name).get
  private def footerOf(name: String) = Parquet.footer(storage, rowOf(name).path)

  private lazy val late = footerOf("us-late.parquet")

  test("the split offsets in the manifest are the row groups' starting offsets") {
    assertEquals(rowOf("us-late.parquet").splitOffsets, late.rowGroups.map(_.startingOffset).toList)
  }

  test("leaf columns carry Iceberg's field ids, and their Parquet types follow Iceberg's") {
    assertEquals(
      late.columns.map(c => (c.path, c.fieldId, c.physicalType, c.logicalType)),
      List(
        ("id", Some(1), "INT64", None),
        ("event_ts", Some(2), "INT64", Some("TIMESTAMP(MICROS,true)")),
        ("country", Some(3), "BINARY", Some("STRING")),
        ("url", Some(4), "BINARY", Some("STRING"))
      )
    )
    assertEquals(late.columns.map(_.repetition), List("required", "optional", "optional", "optional"))
  }

  test("each chunk's statistics bound its own row group, within the bounds Iceberg keeps for the file") {
    val ids = late.rowGroups.map(group => group.columns.find(_.path == "id").get)
    val bounds = ids.map(chunk => (chunk.min.get.toLong, chunk.max.get.toLong))
    val id = rowOf("us-late.parquet").columns.find(_.name == "id").get
    assertEquals(bounds.head._1, id.lowerBound.get.toLong)
    assertEquals(bounds.last._2, id.upperBound.get.toLong)
    bounds.zip(bounds.tail).foreach { case ((_, max), (min, _)) => assertEquals(min, max + 1) }
  }

  test("nulls counted per chunk add up to the count Iceberg keeps for the file") {
    val nulls = late.rowGroups.map(_.columns.find(_.path == "url").get.nullCount.get).sum
    assertEquals(nulls, 30L)
    assertEquals(rowOf("us-late.parquet").columns.find(_.name == "url").flatMap(_.nullValueCount), Some(nulls))
  }

  test("a low-cardinality string is dictionary-encoded; every chunk has a page index") {
    val chunks = late.rowGroups.flatMap(_.columns)
    val country = chunks.filter(_.path == "country")
    assert(country.forall(_.dictionaryPageOffset.isDefined), country)
    assert(country.forall(_.dataPages.exists(_.map(_._1).forall(_.contains("DICTIONARY")))), country.map(_.dataPages))
    assert(chunks.forall(c => c.columnIndex.isDefined && c.offsetIndex.isDefined), chunks)
  }

  test("only the column the table asks a bloom filter for has one, sized by its expected NDV") {
    val chunks = late.rowGroups.flatMap(_.columns)
    assertEquals(chunks.filter(_.bloomFilter.isDefined).map(_.path).distinct, Vector("id"))
    // 300 values at Iceberg's default 1% false positives: a few hundred bytes, not the 1 MiB
    // a filter takes when no NDV is given.
    assert(chunks.flatMap(_.bloomFilter).flatMap(_.length).forall(_ < 4096))
  }

  test("Iceberg's schema travels in the footer's key-value metadata") {
    val keys = late.keyValueMetadata.map(_._1)
    assert(keys.contains("iceberg.schema"), keys)
    assert(late.createdBy.exists(_.startsWith("parquet-mr")), late.createdBy)
  }

  test("a delete file is Parquet too: a position delete has the path and the position as columns") {
    val positions = footerOf("pos-deletes.parquet")
    assertEquals(positions.rowCount, 3L)
    assertEquals(positions.columns.map(_.path), List("file_path", "pos"))
  }

  test("a file that is not there fails as unreadable storage, as the CLI would report it") {
    val error = intercept[Exception](Parquet.footer(storage, s"${table.location}/data/missing.parquet"))
    val failure =
      Main.failure(error, Invocation.Describe(CatalogRef.at(dir.toString), TableName.parse(Warehouse.parquet.toString)))
    assert(failure.isInstanceOf[Failure.StorageUnreadable], failure)
  }

  test("the footer tab accounts for every byte: row groups, what follows them, the footer") {
    val tabs = ParquetPanels.file(late, FileHints.none)
    val lines = View.lines(tabs.find(_.name == "Footer").get, 160).toList.map(View.plain)
    assert(lines.exists(_.startsWith("  row group data")), lines.mkString("\n"))
    assert(lines.exists(_.startsWith("  outside row groups")), lines.mkString("\n"))
    val inside = late.rowGroups.map(_.compressedSize).sum
    val outside = late.fileSize - 4 - inside - late.footerLength - 8
    assert(outside > 0, "page indexes and a bloom filter follow the row groups")
    assert(lines.exists(_.contains(Render.bytes(outside))), lines.mkString("\n"))
    val groups = View.lines(tabs.find(_.name == "Row groups").get, 160).toList.map(View.plain)
    assertEquals(groups.head, s"ROW GROUPS  ${late.rowGroups.size.toString} groups, 300 rows")
  }
