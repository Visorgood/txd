// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*
import io.github.visorgood.txd.iceberg.*
import io.github.visorgood.txd.orc.{Orc, OrcFile, OrcFormat, OrcNode, OrcPanels}
import io.github.visorgood.txd.app.S3Server.all
import org.apache.iceberg.Table
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.inmemory.InMemoryCatalog

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** The ORC files Iceberg writes, as the two modules see them together: what Iceberg records about
  * a file against what its tail says.
  *
  * A table of its own, in a warehouse of its own, so the shared fixture stays as other suites know
  * it: one ORC data file of several stripes, with a struct that is null every seventh row.
  */
class IcebergOrcSuite extends munit.FunSuite:

  private val Rows = 5000
  private val id = OrcTable.Id

  private var dir: Path = scala.compiletime.uninitialized
  private var catalog: HadoopCatalog = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    dir = Files.createTempDirectory("txd-orc-")
    catalog = Warehouse.open(dir)
    val _ = OrcTable.create(catalog, Rows)

  override def afterAll(): Unit =
    catalog.close()
    Warehouse.deleteRecursively(dir)

  private lazy val table: Table = catalog.loadTable(id)
  private lazy val row = Gathered.of(table).named("events.orc")
  private lazy val tail = Orc.tail(FileIOStorage(table.io), row.path, Some(row.fileSizeInBytes))
  private def column(name: String) = tail.columns.find(_.name == name).get
  private def metrics(name: String) = row.columns.find(_.name == name).get

  test("Iceberg writes its field ids into the ORC schema, and its types as ORC's") {
    assertEquals(row.format, "orc")
    assertEquals(
      tail.leaves.map(c => (c.name, c.attributes.get("iceberg.id").map(_.toInt), c.typeName)),
      Vector(
        ("id", Some(1), "bigint"),
        ("event_ts", Some(2), "timestamp with local time zone"),
        ("country", Some(3), "string"),
        ("url", Some(4), "string"),
        ("address", Some(5), "struct"),
        ("address.city", Some(6), "string")
      )
    )
    assert(tail.stripes.size > 1, tail.stripes.map(_.rowCount))
    assertEquals(tail.rowCount, Rows.toLong)
  }

  test("Iceberg names, in the hints, the attribute its ORC files keep field ids in") {
    // The one contract between the two modules that the compiler cannot check: a key spelled in
    // `iceberg`, which may not depend on `orc`, and read in `orc`.
    val session = Session(IcebergConnection(CatalogRef.at(dir.toString), catalog), Modules.registry)
    val opened = IcebergTable(IcebergTableRef(TableName.parse(id.toString), table), session)
    val file = opened.openFile(row).collect { case f: OrcFile => f }.get
    assertEquals(file.hints.properties.get(OrcFormat.FieldIdAttribute), Some("iceberg.id"))
    assertEquals(tail.leaves.map(OrcFormat.fieldId(_, file.hints)), Vector(1, 2, 3, 4, 5, 6).map(Some(_)))
  }

  test("what Iceberg records of each top-level column is what the tail says") {
    List("id", "event_ts", "country", "url").foreach { name =>
      assertEquals(metrics(name).valueCount, column(name).stats.valuesWithNulls, name)
      assertEquals(metrics(name).nullValueCount, column(name).stats.nulls, name)
    }
    assertEquals(column("url").stats.nulls, Some(500L))
    assertEquals(metrics("id").lowerBound, column("id").stats.min)
    assertEquals(metrics("id").upperBound, column("id").stats.max)
  }

  test("below a null struct, Iceberg counts no nulls: ORC wrote none, though a reader sees them") {
    val city = column("address.city").stats
    val sevenths = (0 until Rows).count(_ % 7 == 0).toLong
    // ORC writes the city only where there is an address, and never a null of its own.
    assertEquals((city.values, city.hasNull, city.nulls), (Rows - sevenths, false, Some(sevenths)))
    // Iceberg takes `hasNull` at its word: no nulls, and so fewer values than rows.
    assertEquals(metrics("address.city").nullValueCount, Some(0L))
    assertEquals(metrics("address.city").valueCount, Some(Rows - sevenths))
  }

  test("the Check tab agrees on the top-level columns, and shows where the counts part below the struct") {
    val session = Session(IcebergConnection(CatalogRef.at(dir.toString), catalog), Modules.registry)
    val opened = IcebergTable(IcebergTableRef(TableName.parse(id.toString), table), session)
    val hints = opened.openFile(row) match
      case Some(file: OrcFile) => file.hints
      case other => fail(s"not opened as ORC: ${other.toString}")
    val check = View.lines(OrcPanels.file(tail, hints).find(_.name == "Check").get, 200).toList.map(View.plain)
    val rows = Render.count(Rows.toLong)
    assert(check.contains(s"  records  $rows  in the table, $rows  in the tail  same"), check.mkString("\n"))
    val counts = check.dropWhile(!_.startsWith("COUNTS")).drop(3).takeWhile(_.nonEmpty)
    assertEquals(counts.map(_.trim.split(" +").head), List("id", "event_ts", "country", "url", "address.city"))
    assert(counts.take(4).forall(_.trim.endsWith("same")), counts.mkString("\n"))
    assert(
      counts.last.trim.endsWith(s"differs by ${Render.count(Rows.toLong - (Rows - (0 until Rows).count(_ % 7 == 0)))}"),
      counts.mkString("\n")
    )
    val bounds = check.dropWhile(!_.startsWith("BOUNDS")).drop(3).takeWhile(_.nonEmpty)
    assertEquals(
      bounds.map(_.trim.split(" +").toList.last),
      List("same", "same", "same", "same", "same"),
      bounds.mkString("\n")
    )
  }

  test("the file opens in the tree as ORC: stripes, then every column, then its row index") {
    val session = Session(IcebergConnection(CatalogRef.at(dir.toString), catalog), Modules.registry)
    val opened = IcebergTable(IcebergTableRef(TableName.parse(id.toString), table), session)
    val file = opened.openFile(row).collect { case f: OrcFile => f }.get
    def run[A](loads: Loads, source: Source[A]) = loads.updated(source, Loadable.Loaded(source.fetch()))
    val read = run(Loads.empty, file.tail)
    val stripes = file.parts(read)
    assertEquals(stripes.size, tail.stripes.size)
    val columns = stripes.head.children(read)
    assertEquals(columns.map(_.label(read)), tail.leaves.toList.map(_.name))
    val withStripe = run(read, file.stripe(read, 0).get)
    // The column's own row index, once the stripe's footer says where it is: a run per thousand rows.
    val first = columns.collect { case column: OrcNode.Column => column }.head
    val withIndex = run(withStripe, file.rowIndex(withStripe, 0, first.column).get)
    val index = View.lines(first.tabs(withIndex).find(_.name == "Row index").get, 160).toList.map(View.plain)
    val runs = (tail.stripes.head.rowCount + 999) / 1000
    assertEquals(index.head, "ROW INDEX")
    assert(index(1).startsWith(s"${runs.toString} entries of up to 1 000 rows"), index.mkString("\n"))
  }

  test("in S3, an ORC file is read through the table's S3FileIO: its tail, a stripe's footer, a row index") {
    val keys = S3Server.Keys("own-key", "own-secret", "own-token")
    val s3 = S3Server.start(keys)
    try
      // Its own bucket: InMemoryFileIO keeps one map for the whole JVM.
      val bucket = s"orc-${java.util.UUID.randomUUID.toString.take(8)}"
      val written = Using.resource(InMemoryCatalog()) { backend =>
        backend.initialize("memory", Map("warehouse" -> s"s3://$bucket").asJava)
        OrcTable.create(backend, Rows)
      }
      val ref = CatalogRef(Map(CatalogRef.Warehouse -> written.location) ++ keys.vendedFor(s3))
      Using.resource(Modules.registry.connect(ref)) { connection =>
        val session = Session(connection, Modules.registry)
        val opened = session.open(Main.named(session, None)).asInstanceOf[IcebergTable]
        val file = opened.openFile(Gathered.of(opened.loaded).named("events.orc")).collect { case f: OrcFile => f }.get
        val s3Tail = file.tail.fetch()
        assertEquals(s3Tail.rowCount, Rows.toLong)
        val footer = file.stripe(Loads.empty.updated(file.tail, Loadable.Loaded(s3Tail)), 0).get.fetch()
        val index = Orc.rowIndex(file.storage, file.path, s3Tail, 0, footer.rowIndexOf(1).get)
        assertEquals(index.map(_.rows).sum, s3Tail.stripes.head.rowCount)
      }
      val reads = s3.requests.all.filter(r => r.method == "GET" && r.path.endsWith("events.orc"))
      assert(reads.nonEmpty && reads.forall(_.range.isDefined), "an ORC file is read in ranges, never whole")
      assertEquals(s3.requests.all.flatMap(_.accessKeyId).distinct, List("own-key"))
    finally s3.close()
  }
