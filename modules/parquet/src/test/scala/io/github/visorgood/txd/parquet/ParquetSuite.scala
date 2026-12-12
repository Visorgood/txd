// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import io.github.visorgood.txd.{Failure, FailureException, FileInfo, LocalStorage, SeekableInputStream, Storage}

import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import java.nio.file.{Files, NoSuchFileException, Path}
import java.nio.{ByteBuffer, ByteOrder}
import java.util.Comparator

/** `Parquet.footer` (R15), on a file parquet-hadoop writes here, read through plain local storage.
  *
  * No table format anywhere: what Iceberg's files look like inside is the app module's test.
  */
class ParquetSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized
  private var path: Path = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    dir = Files.createTempDirectory("txd-parquet")
    path = Written.write(dir)

  override def afterAll(): Unit =
    Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(Files.delete)

  private lazy val footer = Parquet.footer(LocalStorage, path.toString)

  test("row groups add up to the file's rows, and each starts where the last one ended") {
    assertEquals(footer.rowCount, Written.Rows.toLong)
    assert(footer.rowGroups.size > 1, footer.rowGroups.map(_.rowCount))
    val starts = footer.rowGroups.map(_.firstRowIndex.get)
    assertEquals(starts, footer.rowGroups.scanLeft(0L)(_ + _.rowCount).init)
    // The first row group starts right after the leading magic, `PAR1`.
    assertEquals(footer.rowGroups.head.startingOffset, 4L)
  }

  test("the footer length is the one the file's last eight bytes give") {
    val bytes = Files.readAllBytes(path)
    val tail = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt
    assertEquals(footer.footerLength, tail.toLong)
    assertEquals(footer.fileSize, bytes.length.toLong)
    assertEquals(new String(bytes, bytes.length - 4, 4), "PAR1")
  }

  test("leaf columns carry the field ids they were written with, and their types") {
    assertEquals(
      footer.columns.map(c => (c.path, c.fieldId, c.physicalType, c.logicalType, c.repetition)),
      List(("id", Some(1), "INT64", None, "required"), ("name", Some(2), "BINARY", Some("STRING"), "optional"))
    )
  }

  test("each chunk's statistics bound its own row group only") {
    val ids = footer.rowGroups.map(group => group.columns.find(_.path == "id").get)
    val bounds = ids.map(chunk => (chunk.min.get.toLong, chunk.max.get.toLong))
    assertEquals(bounds.head._1, 0L)
    assertEquals(bounds.last._2, Written.Rows - 1L)
    bounds.zip(bounds.tail).foreach { case ((_, max), (min, _)) => assertEquals(min, max + 1) }
  }

  test("nulls are counted per chunk and add up to the file's") {
    val nulls = footer.rowGroups.map(_.columns.find(_.path == "name").get.nullCount.get).sum
    assertEquals(nulls, Written.Rows / 10L)
  }

  test("a column's file-wide statistics merge its chunks': bounds across row groups, and every null") {
    val id = footer.columns.find(_.path == "id").get
    assertEquals((id.min, id.max, id.valueCount), (Some("0"), Some((Written.Rows - 1).toString), Written.Rows.toLong))
    assertEquals(footer.columns.find(_.path == "name").get.nullCount, Some(Written.Rows / 10L))
  }

  test("a chunk whose dictionary filled up is seen to fall back to plain encoding; one that never did is not") {
    val fallback = Parquet.footer(LocalStorage, Written.writeFallback(dir).toString)
    val name = fallback.rowGroups.head.columns.find(_.path == "name").get
    assertEquals(name.dictionaryFallback, Some(true), name.dataPages)
    val kept = footer.rowGroups.head.columns.find(_.path == "id").get
    assertEquals(kept.dictionaryFallback.contains(true), false, kept.dataPages)
  }

  test("a page index lists a chunk's pages, and is read without the footer being read again") {
    val group = footer.rowGroups.head
    val id = group.columns.find(_.path == "id").get
    val index = Parquet.pageIndex(LocalStorage, path.toString, id, group.rowCount)
    assert(index.hasOffsets && index.hasValues, index)
    assertEquals(index.pages.map(_.rows).sum, group.rowCount)
    assertEquals(index.pages.head.min, id.min)
  }

  test("the writer names itself") {
    assert(footer.createdBy.exists(_.startsWith("parquet-mr")), footer.createdBy)
    assertEquals(footer.encryption, Encryption.Unencrypted)
  }

  test("a file that is not there fails with what the storage threw") {
    intercept[NoSuchFileException](Parquet.footer(LocalStorage, dir.resolve("missing.parquet").toString))
  }

  test("a file that is not Parquet is reported as corrupt, by its own last bytes") {
    val notParquet = dir.resolve("not.parquet")
    Files.writeString(notParquet, "a CSV file, renamed\n1,2,3\n")
    val thrown = intercept[FailureException](Parquet.footer(LocalStorage, notParquet.toString))
    thrown.failure match
      case Failure.Corrupt(subject, detail) =>
        assertEquals(subject, notParquet.toString)
        assert(detail.startsWith("not a Parquet file"), detail)
      case other => fail(s"not corrupt: ${other.toString}")
  }

  test("a size the table already knows saves asking the store for it") {
    var asked = 0
    val counting = new Storage:
      def length(path: String): Long = { asked += 1; LocalStorage.length(path) }
      def open(path: String): SeekableInputStream = LocalStorage.open(path)
      def list(prefix: String): Iterator[FileInfo] = LocalStorage.list(prefix)
    val known = Parquet.footer(counting, path.toString, Some(Files.size(path)))
    assertEquals(asked, 0)
    assertEquals(known, footer)
  }

  test("a size the table records wrong is not taken for a file that is not Parquet: the store says where it ends") {
    val actual = Files.size(path)
    for recorded <- List(actual - 100, actual + 100) do
      val read = Parquet.footer(LocalStorage, path.toString, Some(recorded))
      assertEquals(read.fileSize, actual, s"recorded ${recorded.toString}")
      assertEquals(read.rowCount, footer.rowCount)
  }

  test("a column's bounds across the file need every row group's: one without statistics leaves them unknown") {
    val int64 = org.apache.parquet.schema.Types.required(PrimitiveTypeName.INT64).named("n")
    def chunk(values: Long*) =
      val stats = Statistics.createStats(int64)
      values.foreach(value => stats.updateStats(value))
      stats
    assertEquals(Parquet.fileBounds(int64, List(chunk(1, 5), chunk(3, 9))), Some(("1", "9")))
    assertEquals(Parquet.fileBounds(int64, List(chunk(1, 5), null)), None)
    assertEquals(Parquet.fileBounds(int64, Nil), None)
  }
