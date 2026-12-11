// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import org.apache.iceberg.Table
import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.{Files, Path as NioPath}
import java.nio.{ByteBuffer, ByteOrder}

/** `Parquet.footer` (R15), on the files Iceberg wrote for the fixture's `staging.pageviews`. */
class ParquetSuite extends munit.FunSuite:

  private var dir: NioPath = scala.compiletime.uninitialized
  private var catalog: HadoopCatalog = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    dir = Warehouse.createTemporary()
    catalog = Warehouse.open(dir)

  override def afterAll(): Unit =
    catalog.close()
    Warehouse.deleteRecursively(dir)

  private lazy val table: Table = catalog.loadTable(Warehouse.parquet)
  private lazy val files = Iceberg.files(catalog, Warehouse.parquet)

  private def pathOf(name: String) = files.files.find(_.name == name).get.path
  private def footerOf(name: String) = Parquet.footer(table.io, pathOf(name))

  private lazy val late = footerOf("us-late.parquet")

  test("row groups add up to the file's rows, and each starts where the last one ended") {
    assertEquals(late.rowCount, 300L)
    assert(late.rowGroups.size > 1, late.rowGroups.map(_.rowCount))
    val starts = late.rowGroups.map(_.firstRowIndex.get)
    assertEquals(starts, late.rowGroups.scanLeft(0L)(_ + _.rowCount).init)
    // The first row group starts right after the leading magic, `PAR1`.
    assertEquals(late.rowGroups.head.startingOffset, 4L)
  }

  test("the split offsets in the manifest are the row groups' starting offsets") {
    val row = files.files.find(_.name == "us-late.parquet").get
    assertEquals(row.splitOffsets, late.rowGroups.map(_.startingOffset).toList)
  }

  test("the footer length is the one the file's last eight bytes give") {
    val bytes = Files.readAllBytes(NioPath.of(pathOf("us-late.parquet").stripPrefix("file:")))
    val tail = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt
    assertEquals(late.footerLength, tail.toLong)
    assertEquals(late.fileSize, bytes.length.toLong)
    assertEquals(new String(bytes, bytes.length - 4, 4), "PAR1")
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

  test("each chunk's statistics bound its own row group only") {
    val ids = late.rowGroups.map(group => group.columns.find(_.path == "id").get)
    val bounds = ids.map(chunk => (chunk.min.get.toLong, chunk.max.get.toLong))
    assertEquals(bounds.head._1, 2000L)
    assertEquals(bounds.last._2, 2299L)
    bounds.zip(bounds.tail).foreach { case ((_, max), (min, _)) => assertEquals(min, max + 1) }
  }

  test("nulls are counted per chunk and add up to the file's") {
    val nulls = late.rowGroups.map(_.columns.find(_.path == "url").get.nullCount.get).sum
    assertEquals(nulls, 30L)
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
    val error = intercept[Exception](Parquet.footer(table.io, s"${table.location}/data/missing.parquet"))
    val failure = Failure.from(error, Invocation.Describe(CatalogRef(dir.toString, None), Warehouse.parquet.toString))
    assert(failure.isInstanceOf[Failure.StorageUnreadable], failure)
  }
