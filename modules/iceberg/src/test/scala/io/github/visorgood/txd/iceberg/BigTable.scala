// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.types.{Conversions, Types}
import org.apache.iceberg.{DataFiles, FileFormat, FileMetadata, Metrics, PartitionSpec, Schema, Table, TableProperties}

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** A table big enough to show what the tool does at scale: metadata only, no data files.
  *
  * Not a test. A benchmark's input, built by hand:
  * {{{
  * sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.BigTable /tmp/big 100000 2000 100"
  * }}}
  * makes `big.events` under `/tmp/big`: that many data files with metrics on ten columns, spread
  * round-robin over that many partitions by that many appends — so every manifest spans every
  * partition, as a stream of small appends leaves them, and no manifest can be skipped by its
  * partition bounds. Then one delete file in every tenth partition, which applies to each data
  * file there: what scan planning matches, and what the tool keeps for each.
  */
object BigTable:

  val id: TableIdentifier = TableIdentifier.of(Namespace.of("big"), "events")

  private val columns = 10

  val schema: Schema = new Schema(
    (Types.NestedField.required(1, "p", Types.StringType.get()) ::
      (1 to columns).toList.map(i => Types.NestedField.optional(i + 1, s"c$i", Types.LongType.get())))*
  )

  def main(args: Array[String]): Unit =
    args.toList match
      case dir :: files :: partitions :: commits :: Nil =>
        val path = Path.of(dir)
        if Files.exists(path) && Using.resource(Files.list(path))(_.findAny.isPresent) then
          System.err.println(s"${path.toString} already has contents. To rebuild it:  rm -rf ${path.toString}")
          sys.exit(1)
        val started = System.nanoTime
        val table = create(Files.createDirectories(path), files.toInt, partitions.toInt, commits.toInt)
        println(
          s"${table.location}: $files files, $partitions partitions, $commits commits, " +
            s"${(System.nanoTime - started) / 1_000_000} ms"
        )
      case _ =>
        System.err.println("usage: BigTable <directory> <files> <partitions> <commits>")
        sys.exit(1)

  def create(warehouse: Path, files: Int, partitions: Int, commits: Int): Table =
    Using.resource(Warehouse.open(warehouse)) { catalog =>
      catalog.createNamespace(id.namespace)
      val spec = PartitionSpec.builderFor(schema).identity("p").build()
      val table = catalog
        .buildTable(id, schema)
        .withPartitionSpec(spec)
        .withProperty(TableProperties.FORMAT_VERSION, "2")
        .create()
      def partition(i: Int) = f"p=${i % partitions}%05d"
      val perCommit = (files + commits - 1) / commits
      for commit <- 0 until commits do
        val append = table.newFastAppend()
        for i <- commit * perCommit until ((commit + 1) * perCommit).min(files) do
          append.appendFile(dataFile(table, partition(i), i))
        append.commit()
      val deletes = table.newRowDelta()
      for p <- 0 until partitions by 10 do
        deletes.addDeletes(
          FileMetadata
            .deleteFileBuilder(table.spec)
            .ofPositionDeletes()
            .withPath(s"${table.location}/data/${partition(p)}/deletes-$p.parquet")
            .withPartitionPath(partition(p))
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(2048)
            .withRecordCount(10)
            .build()
        )
      deletes.commit()
      table
    }

  /** A file of 100 000 rows whose ten columns each have every metric Iceberg keeps. */
  private def dataFile(table: Table, partition: String, i: Int) =
    val rows = 100_000L
    val ids = (2 to columns + 1).map(Integer.valueOf)
    def each[V](value: Int => V) = ids.map(id => id -> value(id.intValue)).toMap.asJava
    def bound(value: Long) = Conversions.toByteBuffer(Types.LongType.get(), java.lang.Long.valueOf(value))
    DataFiles
      .builder(table.spec)
      .withPath(
        s"${table.location}/data/$partition/$i-${java.util.UUID.nameUUIDFromBytes(BigInt(i).toByteArray).toString}.parquet"
      )
      .withPartitionPath(partition)
      .withFormat(FileFormat.PARQUET)
      .withFileSizeInBytes(48L * 1024 * 1024 + i % 1000)
      .withMetrics(
        Metrics(
          java.lang.Long.valueOf(rows),
          each(_ => java.lang.Long.valueOf(4L * 1024 * 1024)),
          each(_ => java.lang.Long.valueOf(rows)),
          each(id => java.lang.Long.valueOf(id.toLong)),
          java.util.Map.of(),
          each(id => bound(i.toLong * id)),
          each(id => bound(i.toLong * id + rows))
        )
      )
      .build()
