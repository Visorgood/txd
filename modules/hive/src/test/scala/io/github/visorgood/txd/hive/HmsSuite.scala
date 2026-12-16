// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.hive

import scala.util.Using

/** `HmsClient` against Hive 4.1's own server, and against a metastore older than Hive 2.3. */
class HmsSuite extends munit.FunSuite:

  private val events =
    Metastore.iceberg("prod", "events", "s3://lake/prod/events", "s3://lake/prod/events/metadata/00003-a.metadata.json")
  private val plain = Metastore.table("prod", "clicks_raw", "s3://lake/prod/clicks_raw")
  private val delta =
    Metastore.table("prod", "orders", "s3://lake/prod/orders", Map("spark.sql.sources.provider" -> "DELTA"))
  // More than one batch of names, so asking for them all takes two calls.
  private val many = (1 to HmsClient.Batch + 20).toList.map(n =>
    Metastore.iceberg("wide", s"t$n", s"/w/t$n", s"/w/t$n/metadata/v1.metadata.json")
  )
  private val tables = List(events, plain, delta) ++ many

  private def withClient[A](legacy: Boolean)(body: (HmsClient, Metastore) => A): A =
    val metastore = Metastore.start(List("prod", "staging", "wide"), tables, legacy)
    try Using.resource(HmsClient.connect(metastore.uri, 2000, 5000))(body(_, metastore))
    finally metastore.close()

  for legacy <- List(false, true) do
    val against = if legacy then "a metastore older than Hive 2.3" else "Hive 4.1's server"

    test(s"databases and their tables' names, from $against") {
      withClient(legacy) { (client, _) =>
        assertEquals(client.databases(), List("prod", "staging", "wide"))
        assertEquals(client.tableNames("prod"), List("events", "clicks_raw", "orders"))
        assertEquals(client.tableNames("staging"), Nil)
      }
    }

    test(s"a table as the metastore keeps it, with its format, from $against") {
      withClient(legacy) { (client, _) =>
        val read = client.table("prod", "events").get
        assertEquals(read.database -> read.name, "prod" -> "events")
        assertEquals(read.tableType, Some("EXTERNAL_TABLE"))
        assertEquals(read.location, Some("s3://lake/prod/events"))
        assertEquals(read.format, "iceberg")
        assertEquals(read.metadataLocation, Some("s3://lake/prod/events/metadata/00003-a.metadata.json"))
        assertEquals(client.table("prod", "clicks_raw").map(_.format), Some("hive"))
        assertEquals(client.table("prod", "orders").map(_.format), Some("delta"))
        assertEquals(client.table("prod", "nope"), None)
      }
    }

    test(s"tables by name, in batches, from $against") {
      withClient(legacy) { (client, metastore) =>
        val names = many.map(_.getTableName) :+ "not-there"
        val read = client.tables("wide", names)
        assertEquals(read.map(_.name), many.map(_.getTableName))
        assert(read.forall(_.format == "iceberg"))
        val batches = metastore.called.count(_.startsWith("get_table_objects_by_name"))
        assertEquals(batches, if legacy then 3 else 2, metastore.called)
      }
    }

  test("against an old metastore, the call it does not know is tried once, then the old one only") {
    withClient(legacy = true) { (client, metastore) =>
      val _ = client.table("prod", "events")
      val _ = client.table("prod", "orders")
      assertEquals(metastore.called, List("get_table_req", "get_table", "get_table"))
    }
  }
