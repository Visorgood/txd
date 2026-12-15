// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.iceberg.Warehouse
import org.apache.iceberg.catalog.{Catalog, SupportsNamespaces, TableIdentifier}
import org.apache.iceberg.data.orc.GenericOrcWriter
import org.apache.iceberg.data.{GenericRecord, Record}
import org.apache.iceberg.orc.ORC
import org.apache.iceberg.types.Types
import org.apache.iceberg.{PartitionSpec, Schema, Table}

import java.nio.file.Path
import java.time.{OffsetDateTime, ZoneOffset}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** `staging.events_orc`: an Iceberg table whose one data file is ORC, as Iceberg writes it.
  *
  * Small stripes, so there are several, and a row index entry every 1 000 rows, so a stripe has
  * several. `address` is null every seventh row, `url` every tenth.
  *
  * Run it to add the table to a warehouse the fixture built:
  * `sbt "app/Test/runMain io.github.visorgood.txd.app.OrcTable /tmp/wh"`. Its arguments: the
  * warehouse, the rows (50 000), the stripe size in bytes (400 000).
  *
  * Iceberg's writer cuts a stripe only between batches of 1 024 rows. At 300 000 bytes every
  * batch is a stripe; at 400 000, 50 000 rows are six stripes: five of 9 216 rows, and the rest.
  */
object OrcTable:

  val Id: TableIdentifier = TableIdentifier.of("staging", "events_orc")

  val schema: Schema = Schema(
    Types.NestedField.required(1, "id", Types.LongType.get),
    Types.NestedField.optional(2, "event_ts", Types.TimestampType.withZone),
    Types.NestedField.optional(3, "country", Types.StringType.get),
    Types.NestedField.optional(4, "url", Types.StringType.get),
    Types.NestedField
      .optional(5, "address", Types.StructType.of(Types.NestedField.optional(6, "city", Types.StringType.get)))
  )

  def create(catalog: Catalog & SupportsNamespaces, rows: Int, stripeBytes: Long = 300000): Table =
    if !catalog.namespaceExists(Id.namespace) then catalog.createNamespace(Id.namespace)
    val table = catalog.createTable(
      Id,
      schema,
      PartitionSpec.unpartitioned,
      Map("write.format.default" -> "orc", "write.orc.stripe-size-bytes" -> stripeBytes.toString).asJava
    )
    table.newAppend().appendFile(write(table, rows)).commit()
    table

  private def write(table: Table, rows: Int) =
    val start = OffsetDateTime.of(2026, 9, 1, 0, 0, 0, 0, ZoneOffset.UTC)
    val address = schema.findType("address").asStructType
    val records = (0 until rows).map { i =>
      val record = GenericRecord.create(schema)
      record.setField("id", Long.box(i.toLong))
      record.setField("event_ts", start.plusMinutes(i.toLong))
      record.setField("country", List("DE", "GB", "AE")(i % 3))
      record.setField("url", if i % 10 == 9 then null else s"/p/${i % 37}")
      if i % 7 != 0 then
        val at = GenericRecord.create(address)
        at.setField("city", List("Berlin", "London", "Dubai")(i % 3))
        record.setField("address", at)
      record
    }
    val writer = ORC
      .writeData(table.io.newOutputFile(s"${table.location}/data/events.orc"))
      .forTable(table)
      .withSpec(table.spec)
      .createWriterFunc((iceberg, orc) => GenericOrcWriter.buildWriter(iceberg, orc))
      // The writer weighs its stripe every so many rows: often, so the small stripes are cut.
      .set("orc.rows.between.memory.checks", "500")
      // ORC's least, where its default is 10 000, which Iceberg keeps: a stripe here holds several entries.
      .set("orc.row.index.stride", "1000")
      .overwrite()
      .build[Record]()
    Using.resource(writer)(w => records.foreach(w.write))
    writer.toDataFile

  def main(args: Array[String]): Unit =
    val catalog = Warehouse.open(Path.of(args.headOption.getOrElse("/tmp/wh")))
    try
      val table = create(catalog, args.lift(1).fold(50000)(_.toInt), args.lift(2).fold(400000L)(_.toLong))
      println(s"${Id.toString}: ${table.location}")
    finally catalog.close()
