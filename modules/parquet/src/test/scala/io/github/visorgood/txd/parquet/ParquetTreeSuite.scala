// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64
import org.apache.parquet.schema.Types

/** A Parquet file in the tree: its row groups and column chunks, over a made-up footer. */
class ParquetTreeSuite extends munit.FunSuite:

  private val session = Toy.session()
  // The table renamed `ts` since the file was written; it still knows it by its field id.
  private val hints =
    FileHints(List(ColumnHint(Some(1), None, "id", "long"), ColumnHint(Some(2), None, "event_ts", "timestamptz")))
  private val file = ParquetFormat.open(Toy.NoStorage, "s3://lake/t/data/de.parquet", hints, session)
  private val parquet = ParquetFile(Toy.NoStorage, "s3://lake/t/data/de.parquet", session)(hints)

  private def chunk(path: String) = ColumnChunkMeta(
    path = path,
    physicalType = "INT64",
    logicalType = None,
    codec = "ZSTD",
    encodings = List("PLAIN"),
    dictionaryPages = None,
    dataPages = None,
    valueCount = 50,
    nullCount = Some(0),
    min = Some("1"),
    max = Some("50"),
    compressedSize = 100,
    uncompressedSize = 200,
    firstDataPageOffset = 4,
    dictionaryPageOffset = None,
    columnIndex = None,
    offsetIndex = None,
    bloomFilter = None,
    unencodedByteArrayBytes = None,
    primitive = Types.required(INT64).named(path)
  )

  private val footer = ParquetFooter(
    fileSize = 1000,
    footerLength = 300,
    createdBy = Some("parquet-mr"),
    encryption = Encryption.Unencrypted,
    keyValueMetadata = Nil,
    columns = List(
      ParquetColumn("id", Some(1), "INT64", None, "required", 0, 0),
      ParquetColumn("ts", Some(2), "INT64", Some("TIMESTAMP(MICROS,true)"), "optional", 1, 0)
    ),
    rowGroups = Vector(
      RowGroupMeta(0, 50, Some(0), 4, 200, 400, Vector(chunk("id"), chunk("ts"))),
      RowGroupMeta(1, 50, Some(50), 204, 200, 400, Vector(chunk("id"), chunk("ts")))
    )
  )

  private val read = Loads.empty.updated(parquet.footer, Loadable.Loaded(footer))

  private def text(tabs: List[Tab], name: String): List[String] =
    View.lines(tabs.find(_.name == name).get, 200).toList.map(View.plain)

  test("opening a file reads nothing: it is a value, equal to the same file opened again") {
    assertEquals(file, parquet)
    assertEquals(parquet.needs(Loads.empty), List(FooterSource(parquet)))
    assertEquals(parquet.feeds(Loads.empty), Some(FooterSource(parquet)))
  }

  test("a file's parts are its row groups, once its footer is read") {
    assertEquals(parquet.parts(Loads.empty), Nil)
    assertEquals(parquet.parts(read), List(ParquetNode.RowGroup(parquet, 0), ParquetNode.RowGroup(parquet, 1)))
  }

  test("a row group opens onto its column chunks, which are leaves, all drawn from the one footer") {
    val group = ParquetNode.RowGroup(parquet, 1)
    assert(group.isExpandable(read))
    assertEquals(
      group.children(read),
      List(ParquetNode.ColumnChunk(parquet, 1, "id"), ParquetNode.ColumnChunk(parquet, 1, "ts"))
    )
    val column = ParquetNode.ColumnChunk(parquet, 1, "ts")
    assert(!column.isExpandable(read))
    assertEquals(column.needs(read), List(parquet.footer))
    assertEquals(column.title(read), "de.parquet · row group 1 · ts")
    assertEquals(group.title(read), "de.parquet · row group 1")
  }

  test("the file's tabs are there before the footer, and say why when it never comes") {
    assertEquals(parquet.tabs(Loads.empty).map(_.name), ParquetPanels.FileTabs)
    val loading = Loads.empty.started(parquet.footer)
    assertEquals(text(parquet.tabs(loading), "Footer"), List("loading…"))
    val unreadable = Failure.StorageUnreadable("disk on fire")
    val failed = Loads.empty.updated(parquet.footer, Loadable.Failed(unreadable))
    assertEquals(text(parquet.tabs(failed), "Row groups"), Render.failure.lines(unreadable))
    assertEquals(text(parquet.tabs(read), "Row groups").take(2), List("ROW GROUPS", "2 groups, 100 rows"))
  }

  test("a column is shown as the table knows it now, which is how a rename since shows up") {
    val schema = text(parquet.tabs(read), "Footer").dropWhile(!_.startsWith("SCHEMA"))
    assert(schema(2).contains("IN TABLE"), schema.mkString("\n"))
    val ts = schema.find(_.trim.startsWith("ts")).get
    assert(ts.contains("event_ts"), ts)
    val chunk = ParquetNode.ColumnChunk(parquet, 0, "ts").tabs(read)
    assert(
      text(chunk, "Chunk").exists(_.matches("  field id +2  event_ts, timestamptz")),
      text(chunk, "Chunk").mkString("\n")
    )
  }

  test("the Check tab sets the table's record beside the footer's, and says where they differ") {
    val counted = footer.copy(columns = footer.columns.map(_.copy(valueCount = 100, nullCount = Some(0))))
    val withTable = read.updated(parquet.footer, Loadable.Loaded(counted))
    val agreeing = ParquetFile(Toy.NoStorage, parquet.path, session)(
      hints.copy(records = Some(100), columns = hints.columns.map(_.copy(valueCount = Some(100), nullCount = Some(0))))
    )
    val shown = text(ParquetPanels.file(counted, agreeing.hints), "Check")
    assert(shown.exists(_.matches("  records +100  in the table, 100  in the footer  same")), shown.mkString("\n"))
    val off = ParquetPanels.file(counted, agreeing.hints.copy(records = Some(90)))
    assert(text(off, "Check").exists(_.contains("differs by 10")), text(off, "Check").mkString("\n"))
    assert(withTable.contains(parquet.footer))
  }

  test("a file is the same file whatever the table knows of it: its footer is one load") {
    val bare = ParquetFile(Toy.NoStorage, parquet.path, session)(FileHints.none)
    assertEquals(bare, parquet)
    assertEquals(bare.footer, parquet.footer)
    assertEquals(bare.hashCode, parquet.hashCode)
    assertNotEquals(ParquetFile(Toy.NoStorage, "s3://lake/t/data/other.parquet", session)(hints), parquet)
  }

  test("with no table behind the file, the Check tab says there is nothing to check against") {
    assertEquals(
      text(ParquetPanels.file(footer, FileHints.none), "Check"),
      List("CHECK", "no table to check the footer against")
    )
  }

  test("a chunk without a page index asks for none, and its Pages tab says the writer wrote none") {
    val chunk = ParquetNode.ColumnChunk(parquet, 0, "id")
    assertEquals(chunk.tabs(read).map(_.name), ParquetPanels.ChunkTabs)
    assertEquals(text(chunk.tabs(read), "Pages"), List("PAGES", "no page index: the writer did not write one"))
  }

  test("a chunk with a page index reads it, and lists its pages with their rows and bounds") {
    val indexed = chunk("id").copy(
      columnIndex = Some(IndexLocation(900, Some(40))),
      offsetIndex = Some(IndexLocation(940, Some(20)))
    )
    val withIndex = read.updated(
      parquet.footer,
      Loadable.Loaded(
        footer.copy(rowGroups = footer.rowGroups.updated(0, footer.rowGroups(0).copy(columns = Vector(indexed))))
      )
    )
    val node = ParquetNode.ColumnChunk(parquet, 0, "id")
    val source = PageIndexSource(parquet, indexed, 50)
    assertEquals(node.needs(withIndex), List(parquet.footer, source))
    assertEquals(text(node.tabs(withIndex), "Pages"), List("loading…"))
    val pages = PageIndex(
      hasOffsets = true,
      hasValues = true,
      boundaryOrder = Some("ascending"),
      pages = Vector(
        PageMeta(0, 4, 60, 0, 30, nullPage = false, Some(0), Some("1"), Some("30"), None),
        PageMeta(1, 64, 40, 30, 20, nullPage = true, Some(20), None, None, None)
      )
    )
    val shown = text(node.tabs(withIndex.updated(source, Loadable.Loaded(pages))), "Pages")
    assertEquals(shown.take(2), List("PAGES", "2 pages, bounds ascending"))
    assert(shown(3).matches("  0 +0 +30 +4 +60 B .* 0 +1 +30"), shown.mkString("\n"))
    assert(shown(4).contains("all null"), shown.mkString("\n"))
  }
