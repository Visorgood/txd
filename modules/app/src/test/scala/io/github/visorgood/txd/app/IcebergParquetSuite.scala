// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*
import io.github.visorgood.txd.iceberg.*
import io.github.visorgood.txd.parquet.{Parquet, ParquetFile, ParquetPanels}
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
  private lazy val files = Gathered.of(catalog, Warehouse.parquet)
  private lazy val storage = FileIOStorage(table.io)

  private def rowOf(name: String) = files.named(name)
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

  test("a position-delete file's Check tab names its columns and compares their bounds, decoded") {
    val session = Session(IcebergConnection(CatalogRef.at(dir.toString), catalog), Modules.registry)
    val opened = IcebergTable(IcebergTableRef(TableName.parse(Warehouse.parquet.toString), table), session)
    val hints = opened.openFile(rowOf("pos-deletes.parquet")) match
      case Some(file: ParquetFile) => file.hints
      case other => fail(s"not opened as Parquet: ${other.toString}")
    val check = View
      .lines(ParquetPanels.file(footerOf("pos-deletes.parquet"), hints).find(_.name == "Check").get, 400)
      .toList
      .map(View.plain)
    val counts = check.dropWhile(!_.startsWith("COUNTS")).drop(3).takeWhile(_.nonEmpty)
    assertEquals(
      counts.map(_.trim.split(" +").take(3).toList),
      List(
        List("file_path", "2147483546", "file_path"),
        List("pos", "2147483545", "pos")
      )
    )
    val bounds = check.dropWhile(!_.startsWith("BOUNDS")).drop(3).takeWhile(_.nonEmpty)
    // The table keeps a path to its first 16 characters: wider than the file's, and no fault.
    assertEquals(bounds.map(_.trim.split(" +").toList.last), List("wider", "same"), bounds.mkString("\n"))
    assert(!bounds.exists(_.contains("bytes")), bounds.mkString("\n"))
  }

  test("a file that is not there fails as missing, not as unreadable storage") {
    val error = intercept[Exception](Parquet.footer(storage, s"${table.location}/data/missing.parquet"))
    val failure =
      Main.failure(
        error,
        Invocation.Describe(CatalogRef.at(dir.toString), Some(TableName.parse(Warehouse.parquet.toString)))
      )
    assert(failure.isInstanceOf[Failure.FileMissing], failure)
    assert(failure.toString.contains("missing.parquet"), failure)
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
    assertEquals(
      groups.take(2),
      List("ROW GROUPS", s"${Panels.counted(late.rowGroups.size.toLong, "group", "groups")}, 300 rows")
    )
  }

  test("a chunk's page index splits its rows into pages of the table's page row limit, with each page's bounds") {
    val de = footerOf("de.parquet")
    val group = de.rowGroups(0)
    val id = group.columns.find(_.path == "id").get
    val index = Parquet.pageIndex(storage, rowOf("de.parquet").path, id, group.rowCount)
    assertEquals(index.boundaryOrder, Some("ascending"))
    // 149 rows at write.parquet.page-row-limit = 50.
    assertEquals(index.pages.map(page => (page.firstRow, page.rows)), Vector((0L, 50L), (50L, 50L), (100L, 49L)))
    assertEquals(index.pages.map(page => (page.min, page.max)).head, (Some("0"), Some("49")))
    assertEquals(index.pages.map(_.rows).sum, group.rowCount)
    // The pages lie one after another from the chunk's first data page on.
    assertEquals(index.pages.head.offset, id.firstDataPageOffset)
  }

  test("page bounds render as the footer's do: a timestamp as a timestamp, with the nulls counted") {
    val late = footerOf("us-late.parquet")
    val group = late.rowGroups(0)
    val url = group.columns.find(_.path == "url").get
    val index = Parquet.pageIndex(storage, rowOf("us-late.parquet").path, url, group.rowCount)
    assertEquals(index.pages.flatMap(_.nullCount).sum, url.nullCount.get)
    val ts = group.columns.find(_.path == "event_ts").get
    val first = Parquet.pageIndex(storage, rowOf("us-late.parquet").path, ts, group.rowCount).pages.head
    assertEquals(first.min, ts.min)
  }

  test("the Check tab finds the table's record and the footer in agreement, column by column") {
    val session = Session(IcebergConnection(CatalogRef.at(dir.toString), catalog), Modules.registry)
    val opened = IcebergTable(IcebergTableRef(TableName.parse(Warehouse.parquet.toString), table), session)
    val hints = opened.openFile(rowOf("us-late.parquet")) match
      case Some(file: ParquetFile) => file.hints
      case other => fail(s"not opened as Parquet: ${other.toString}")
    assertEquals(hints.records, Some(300L))
    val check = View.lines(ParquetPanels.file(late, hints).find(_.name == "Check").get, 200).toList.map(View.plain)
    assert(check.exists(_.matches("  records +300  in the table, 300  in the footer  same")), check.mkString("\n"))
    // Every column agrees on its counts, url included: its metrics mode keeps counts but no bounds.
    val counts = check.dropWhile(!_.startsWith("COUNTS")).drop(3).takeWhile(_.nonEmpty)
    assertEquals(counts.map(_.trim.split(" +").head), List("id", "event_ts", "country", "url"))
    assert(counts.forall(_.trim.endsWith("same")), counts.mkString("\n"))
    // Bounds by value, both sides spelled one way: a timestamp with a zone ends in Z on both.
    val bounds = check.dropWhile(!_.startsWith("BOUNDS")).drop(3).takeWhile(_.nonEmpty)
    assertEquals(bounds.map(_.trim.split(" +").toList.last), List("same", "same", "same", "–"), bounds.mkString("\n"))
    assert(bounds(1).matches(" *event_ts +(\\S+Z +){4}same"), bounds.mkString("\n"))
  }

  test("statistics files open as files of their format: partition statistics as Parquet, sketches as Puffin") {
    val session = Session(IcebergConnection(CatalogRef.at(dir.toString), catalog), Modules.registry)
    def opened(id: org.apache.iceberg.catalog.TableIdentifier) =
      IcebergTable(IcebergTableRef(TableName.parse(id.toString), catalog.loadTable(id)), session)
    val pageviews = opened(Warehouse.parquet)
    val partitionStats = Read.history(pageviews.loaded).statisticsFiles.head
    pageviews.open(partitionStats.format, partitionStats.path, pageviews.metadataHints(partitionStats.size)) match
      case Some(file: ParquetFile) =>
        // One row per partition: the table has three.
        assertEquals(Parquet.footer(file.storage, file.path, file.hints.size).rowCount, 3L)
      case other => fail(s"not opened as Parquet: ${other.toString}")
    val raw = opened(Warehouse.evolved)
    val sketches = Read.history(raw.loaded).statisticsFiles.head
    assert(
      raw.open(sketches.format, sketches.path, raw.metadataHints(sketches.size)).exists(_.isInstanceOf[PuffinFile])
    )
  }
