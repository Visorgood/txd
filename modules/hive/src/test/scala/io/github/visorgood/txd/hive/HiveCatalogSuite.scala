// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.hive

import io.github.visorgood.txd.*
import org.apache.thrift.transport.TTransportException

import java.net.ServerSocket
import java.util.concurrent.{Callable, Executors, TimeUnit}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** A metastore as a catalog: what it lists, what a name resolves to, and how it fails. */
class HiveCatalogSuite extends munit.FunSuite:

  private val events =
    Metastore.iceberg("prod", "events", "/lake/prod/events", "/lake/prod/events/metadata/00003-a.metadata.json")
  private val clicks =
    Metastore.iceberg("prod", "clicks", "/lake/prod/clicks", "/lake/prod/clicks/metadata/00001-b.metadata.json")
  private val raw = Metastore.table("prod", "clicks_raw", "/lake/prod/clicks_raw")
  private val orders =
    Metastore.table("prod", "orders", "/lake/prod/orders", Map("spark.sql.sources.provider" -> "delta"))
  private val broken = Metastore.table("prod", "half", "/lake/prod/half", Map("table_type" -> "ICEBERG"))
  private val tables = List(events, raw, orders, clicks, broken)
  private val databases = List("staging", "prod")

  private def ref(uri: String, properties: (String, String)*) = CatalogRef(Map(CatalogRef.Uri -> uri) ++ properties)

  private def connected[A](properties: (String, String)*)(body: HiveConnection => A): A =
    val metastore = Metastore.start(databases, tables)
    try
      Using.resource(HiveConnector.connect(ref(metastore.uri.toString, properties*)).asInstanceOf[HiveConnection])(body)
    finally metastore.close()

  private def failure(body: => Any): Failure =
    Failure.from(intercept[Exception](body), FailureContext("t", ref("thrift://x:1")), List(HiveFailures, JvmFailures))

  test("a thrift:// address is a metastore's, whether given as uri or as the location typed") {
    assert(HiveConnector.accepts(ref("thrift://hms:9083")))
    assert(!HiveConnector.accepts(ref("https://catalog")))
    assert(!HiveConnector.accepts(CatalogRef(CatalogRef.Warehouse -> "/tmp/wh")))
    assertEquals(CatalogRef.at("thrift://hms:9083").uri, Some("thrift://hms:9083"))
  }

  test("everything wrong with the settings is said at once, before anything is sent") {
    val settings =
      HiveConnector.settings(ref("thrift://a:9083, http://b:9083,thrift://", HiveConnector.ListAllTables -> "yes"))
    assertEquals(
      settings,
      Left(
        Failure.Misconfigured(
          "catalog thrift://a:9083, http://b:9083,thrift://",
          List(
            "uri http://b:9083 is not thrift://host:port",
            "uri thrift:// is not thrift://host:port",
            "list-all-tables is true or false, not yes"
          )
        )
      )
    )
    assertEquals(
      HiveConnector.settings(CatalogRef(CatalogRef.Type -> "hive")),
      Left(Failure.Misconfigured("catalog hive", List("uri is missing: a metastore is thrift://host:port")))
    )
  }

  test("the root lists the databases; a database, its Iceberg tables, as Iceberg's own catalog for Hive does") {
    connected() { hive =>
      assertEquals(hive.list(Namespace.root).map(_.fullName), List("prod", "staging"))
      // `half` says it is Iceberg's: listed, and opening it says what is missing.
      assertEquals(hive.list(Namespace(List("prod"))).map(_.fullName), List("prod.clicks", "prod.events", "prod.half"))
      assertEquals(hive.list(Namespace(List("staging"))), Nil)
    }
  }

  test("with list-all-tables, every table, whatever its format") {
    connected(HiveConnector.ListAllTables -> "true") { hive =>
      assertEquals(
        hive.list(Namespace(List("prod"))).map(_.fullName),
        List("prod.clicks", "prod.clicks_raw", "prod.events", "prod.half", "prod.orders")
      )
    }
  }

  test("a database it does not have, or a namespace deeper than one level, is not found") {
    connected() { hive =>
      assertEquals(failure(hive.list(Namespace(List("nope")))), Failure.NamespaceNotFound("nope", hive.ref))
      assertEquals(failure(hive.list(Namespace(List("prod", "x")))), Failure.NamespaceNotFound("prod.x", hive.ref))
    }
  }

  test("an Iceberg table resolves to its current metadata file; another format to its directory") {
    connected() { hive =>
      val name = TableName.parse("prod.events")
      assertEquals(
        hive.resolve(name),
        LocatedTableRef(name, "iceberg", "/lake/prod/events/metadata/00003-a.metadata.json")
      )
      assertEquals(
        hive.resolve(TableName.parse("prod.orders")),
        LocatedTableRef(TableName.parse("prod.orders"), "delta", "/lake/prod/orders")
      )
      assertEquals(hive.resolve(TableName.parse("prod.clicks_raw")).format, "hive")
    }
  }

  test("a table it does not have is not found; an Iceberg one with no metadata location cannot be opened") {
    connected() { hive =>
      assertEquals(failure(hive.resolve(TableName.parse("prod.nope"))), Failure.TableNotFound("prod.nope", hive.ref))
      assertEquals(failure(hive.resolve(TableName.parse("nope"))), Failure.TableNotFound("nope", hive.ref))
      failure(hive.resolve(TableName.parse("prod.half"))) match
        case Failure.Corrupt(subject, detail) =>
          assertEquals(subject, "table prod.half")
          assert(detail.contains("metadata_location"), detail)
        case other => fail(s"not Corrupt: ${other.toString}")
    }
  }

  test("of several metastores, the first that answers; none answering is a catalog out of reach") {
    val metastore = Metastore.start(databases, tables)
    val dead = Using.resource(ServerSocket(0))(_.getLocalPort) // closed again: nothing listens there
    try
      Using.resource(HiveConnector.connect(ref(s"thrift://localhost:${dead.toString},${metastore.uri.toString}"))) {
        hive =>
          assertEquals(hive.list(Namespace.root).size, 2)
      }
    finally metastore.close()
    failure(HiveConnector.connect(ref(s"thrift://localhost:${dead.toString}"))) match
      case Failure.CatalogUnreachable(_, _) => ()
      case other => fail(s"not unreachable: ${other.toString}")
  }

  test("a metastore that restarted is connected to again, once, by the next call") {
    // Its connections dropped, not its port: a port let go can be taken by any other socket.
    val metastore = Metastore.start(databases, tables)
    try
      Using.resource(HiveConnector.connect(ref(metastore.uri.toString))) { hive =>
        assertEquals(hive.list(Namespace.root).size, 2)
        metastore.dropConnections()
        assertEquals(hive.list(Namespace.root).size, 2)
        assertEquals(metastore.connections, 2)
      }
    finally metastore.close()
  }

  test("calls from many threads take turns on the one connection, and each gets its own answer") {
    connected() { hive =>
      val pool = Executors.newFixedThreadPool(8)
      try
        val answers = pool
          .invokeAll((1 to 64).map { n =>
            (
                () =>
                  if n % 2 == 0 then hive.list(Namespace(List("prod"))).size
                  else hive.resolve(TableName.parse("prod.events")).location.length
            ): Callable[Int]
          }.asJava)
          .asScala
          .map(_.get(10, TimeUnit.SECONDS))
        assertEquals(answers.toSet, Set(3, "/lake/prod/events/metadata/00003-a.metadata.json".length))
      finally pool.shutdownNow(): Unit
    }
  }

  test("a server that closes the connection unanswered may want Kerberos, and is told so") {
    // Accepts, then hangs up on every call, as a metastore that wants SASL does to a plain one.
    val server = ServerSocket(0)
    val thread = Thread { () =>
      try while true do server.accept().close()
      catch case _: java.io.IOException => ()
    }
    thread.setDaemon(true)
    thread.start()
    try
      val closed = intercept[TTransportException](
        HiveConnector.connect(ref(s"thrift://localhost:${server.getLocalPort.toString}")).list(Namespace.root)
      )
      Failure.from(closed, FailureContext("t", ref("thrift://x:1")), List(HiveFailures, JvmFailures)) match
        case Failure.CatalogUnreachable(_, detail) => assert(detail.contains("Kerberos"), detail)
        case other => fail(s"not unreachable: ${other.toString}")
    finally server.close()
  }

  test("the stand's Register puts a Hadoop-layout warehouse's tables in a metastore, at their current version") {
    val warehouse = java.nio.file.Files.createTempDirectory("txd-register")
    def table(path: String, version: Int): Unit =
      val metadata = java.nio.file.Files.createDirectories(warehouse.resolve(path).resolve("metadata"))
      java.nio.file.Files.writeString(metadata.resolve("version-hint.text"), version.toString): Unit
    table("prod/events/clicks", 3)
    table("staging/raw", 1)
    val metastore = Metastore.start(Nil, Nil)
    try
      Register.main(Array(metastore.uri.toString, warehouse.toString))
      // Again: what is there already is left as it is.
      Register.main(Array(metastore.uri.toString, warehouse.toString))
      Using.resource(HiveConnector.connect(ref(metastore.uri.toString, HiveConnector.ListAllTables -> "true"))) {
        hive =>
          assertEquals(hive.list(Namespace.root).map(_.fullName), List("prod", "staging"))
          assertEquals(
            hive.list(Namespace(List("prod"))).map(_.fullName),
            List("prod.events_clicks", "prod.legacy_csv")
          )
          assertEquals(
            hive.resolve(TableName.parse("prod.events_clicks")).location,
            warehouse.resolve("prod/events/clicks/metadata/v3.metadata.json").toString
          )
      }
    finally
      metastore.close()
      Using.resource(java.nio.file.Files.walk(warehouse))(
        _.sorted(java.util.Comparator.reverseOrder()).forEach(java.nio.file.Files.delete)
      )
  }
