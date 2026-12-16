// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.hive

import org.apache.hadoop.hive.metastore.api.{AlreadyExistsException, Database, ThriftHiveMetastore}
import org.apache.thrift.protocol.TBinaryProtocol
import org.apache.thrift.transport.TSocket

import java.net.URI
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Registers a warehouse's Iceberg tables in a real metastore, as Iceberg's own catalog for Hive
  * registers them: for the stand in dev/hive-metastore, not for the tests.
  *
  * A table of the Hadoop layout – a directory with `metadata/` and its `version-hint.text` – becomes
  * `<first directory>.<the rest, joined by _>`: `prod/events/clicks` is `prod.events_clicks`, since
  * a metastore's namespaces are one level deep. One more table, `prod.legacy_csv`, is Hive's own,
  * for `list-all-tables`. Run again, it registers what is not there yet.
  *
  * Through Hive 4.1's generated client, whose `create_database` and `create_table` Hive 3.1 has too.
  *
  * {{{
  * sbt "hive/Test/runMain io.github.visorgood.txd.hive.Register thrift://localhost:9083 /tmp/txd-hms/wh"
  * }}}
  */
object Register:

  def main(args: Array[String]): Unit =
    val uri = URI.create(args(0))
    val warehouse = Path.of(args(1)).toAbsolutePath.normalize
    val tables = Using
      .resource(Files.walk(warehouse))(_.iterator.asScala.toList)
      .filter(dir => Files.isRegularFile(dir.resolve("metadata/version-hint.text")))
      .sorted
    Using.resource(TSocket(uri.getHost, uri.getPort)) { socket =>
      socket.open()
      val client = ThriftHiveMetastore.Client(TBinaryProtocol(socket))
      def created(what: String)(create: => Unit): Unit =
        try
          create
          println(s"registered $what")
        catch case _: AlreadyExistsException => println(s"already there: $what")
      val registered = tables.map { dir =>
        val parts = warehouse.relativize(dir).iterator.asScala.map(_.toString).toList
        val metadata =
          dir.resolve(s"metadata/v${Files.readString(dir.resolve("metadata/version-hint.text")).trim}.metadata.json")
        (parts.head, parts.tail.mkString("_"), dir, metadata)
      }
      for database <- (registered.map(_._1) :+ "prod").distinct do
        val db = Database()
        db.setName(database)
        db.setDescription("txd's stand")
        db.setParameters(java.util.Map.of())
        created(s"database $database")(client.create_database(db))
      for (database, name, dir, metadata) <- registered do
        created(s"$database.$name -> ${metadata.toString}")(
          client.create_table(Metastore.iceberg(database, name, dir.toString, metadata.toString))
        )
      created("prod.legacy_csv, Hive's own")(
        client.create_table(Metastore.table("prod", "legacy_csv", warehouse.resolve("legacy_csv").toString))
      )
    }
