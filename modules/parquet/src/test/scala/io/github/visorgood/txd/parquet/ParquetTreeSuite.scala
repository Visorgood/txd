// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*

/** A Parquet file in the tree: its row groups and column chunks, over a made-up footer. */
class ParquetTreeSuite extends munit.FunSuite:

  private val session = Toy.session()
  // The table renamed `ts` since the file was written; it still knows it by its field id.
  private val hints =
    FileHints(List(ColumnHint(Some(1), None, "id", "long"), ColumnHint(Some(2), None, "event_ts", "timestamptz")))
  private val file = ParquetFormat.open(Toy.NoStorage, "s3://lake/t/data/de.parquet", hints, session)
  private val parquet = ParquetFile(Toy.NoStorage, "s3://lake/t/data/de.parquet", hints, session)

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
    unencodedByteArrayBytes = None
  )

  private val footer = ParquetFooter(
    fileSize = 1000,
    footerLength = 300,
    createdBy = Some("parquet-mr"),
    encryption = "unencrypted",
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
    val failed = Loads.empty.updated(parquet.footer, Loadable.Failed(List("error: cannot read from storage")))
    assertEquals(text(parquet.tabs(failed), "Row groups"), List("error: cannot read from storage"))
    assertEquals(text(parquet.tabs(read), "Row groups").head, "ROW GROUPS  2 groups, 100 rows")
  }

  test("a column is shown as the table knows it now, which is how a rename since shows up") {
    val schema = text(parquet.tabs(read), "Footer").dropWhile(!_.startsWith("SCHEMA"))
    assert(schema(1).contains("IN TABLE"), schema.mkString("\n"))
    val ts = schema.find(_.trim.startsWith("ts")).get
    assert(ts.contains("event_ts"), ts)
    val chunk = ParquetNode.ColumnChunk(parquet, 0, "ts").tabs(read)
    assert(text(chunk, "").exists(_.matches("  field id +2  event_ts, timestamptz")), text(chunk, "").mkString("\n"))
  }
