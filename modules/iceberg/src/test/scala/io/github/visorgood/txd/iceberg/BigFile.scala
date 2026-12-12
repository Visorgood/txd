// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.data.parquet.GenericParquetWriter
import org.apache.iceberg.data.{GenericRecord, Record}
import org.apache.iceberg.parquet.Parquet as IcebergParquet
import org.apache.iceberg.types.Types
import org.apache.iceberg.{PartitionSpec, Schema, SnapshotChanges, Table, TableProperties}

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** One real Parquet file of gigabytes, in a table of its own: what a footer of many row groups
  * costs to read and to show.
  *
  * Not a test. A benchmark's input, built by hand:
  * {{{
  * sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.BigFile /tmp/bigfile 2048 16"
  * sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.BigFile /tmp/widefile 256 8 2000"
  * }}}
  * writes `big.file` under the directory: one file of about that many MiB, in row groups of that
  * many MiB, of `long` columns — eleven unless said — whose values do not compress, written by
  * Iceberg's Parquet writer with its defaults otherwise: zstd, a page index, 1 MiB pages. The
  * table keeps metrics for every column, not only the first hundred, so a wide file is as wide
  * to the tool as it can be.
  */
object BigFile:

  val id: TableIdentifier = TableIdentifier.of(Namespace.of("big"), "file")

  def schema(columns: Int): Schema = new Schema(
    (1 to columns).toList.map(i =>
      Types.NestedField.optional(i, if i == 1 then "id" else s"c${i - 1}", Types.LongType.get())
    )*
  )

  def main(args: Array[String]): Unit =
    args.toList match
      case dir :: megabytes :: rowGroupMegabytes :: rest if rest.size <= 1 =>
        val path = Path.of(dir)
        if Files.exists(path) && Using.resource(Files.list(path))(_.findAny.isPresent) then
          System.err.println(s"${path.toString} already has contents. To rebuild it:  rm -rf ${path.toString}")
          sys.exit(1)
        val started = System.nanoTime
        val columns = rest.headOption.fold(11)(_.toInt)
        val table = create(Files.createDirectories(path), megabytes.toLong, rowGroupMegabytes.toLong, columns)
        val file = SnapshotChanges.builderFor(table).snapshot(table.currentSnapshot).build().addedDataFiles.asScala.head
        println(
          s"${file.location}: ${file.fileSizeInBytes >> 20} MiB, ${file.recordCount} rows, " +
            s"${file.splitOffsets.size} row groups, ${(System.nanoTime - started) / 1_000_000} ms"
        )
      case _ =>
        System.err.println("usage: BigFile <directory> <megabytes> <row group megabytes> [columns, 11 by default]")
        sys.exit(1)

  def create(warehouse: Path, megabytes: Long, rowGroupMegabytes: Long, columns: Int = 11): Table =
    val schema = this.schema(columns)
    Using.resource(Warehouse.open(warehouse)) { catalog =>
      catalog.createNamespace(id.namespace)
      val table = catalog
        .buildTable(id, schema)
        .withPartitionSpec(PartitionSpec.unpartitioned)
        .withProperty(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, (rowGroupMegabytes << 20).toString)
        .withProperty(TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS, columns.toString)
        .create()
      val writer = IcebergParquet
        .writeData(table.io.newOutputFile(s"${table.location}/data/big.parquet"))
        .forTable(table)
        .withSpec(table.spec)
        .createWriterFunc((schema, message) => GenericParquetWriter.create(schema, message))
        .overwrite()
        .build[Record]()
      // Eight bytes a value that do not compress: xorshift, one state per column.
      val rows = (megabytes << 20) / (8L * schema.columns.size)
      val template = GenericRecord.create(schema)
      val states = Array.tabulate(schema.columns.size)(i => 0x9e3779b97f4a7c15L * (i + 1))
      Using.resource(writer) { w =>
        var row = 0L
        while row < rows do
          val record = template.copy()
          record.set(0, java.lang.Long.valueOf(row))
          var c = 1
          while c < states.length do
            var x = states(c)
            x ^= x << 13
            x ^= x >>> 7
            x ^= x << 17
            states(c) = x
            record.set(c, java.lang.Long.valueOf(x))
            c += 1
          w.write(record)
          row += 1
      }
      table.newAppend().appendFile(writer.toDataFile).commit()
      table
    }
