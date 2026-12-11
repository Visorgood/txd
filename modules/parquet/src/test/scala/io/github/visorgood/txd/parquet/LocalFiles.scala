// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import io.github.visorgood.txd.{SeekableInputStream, Storage, FileInfo}
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.LogicalTypeAnnotation.stringType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.{BINARY, INT64}
import org.apache.parquet.schema.{MessageType, Types}

import java.nio.ByteBuffer
import java.nio.channels.SeekableByteChannel
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** The local disk as the tool's [[Storage]], through `java.nio` and nothing else.
  *
  * What a table format hands a file format, minus the table format: enough to read Parquet files
  * with no catalog and no Hadoop file system in between.
  */
object LocalStorage extends Storage:

  def length(path: String): Long = Files.size(Path.of(path))

  def open(path: String): SeekableInputStream =
    val channel = Files.newByteChannel(Path.of(path))
    ChannelInput(channel)

  def list(prefix: String): List[FileInfo] =
    Using.resource(Files.list(Path.of(prefix)))(
      _.iterator.asScala.toList.map(p => FileInfo(p.toString, Files.size(p)))
    )

  private final class ChannelInput(channel: SeekableByteChannel) extends SeekableInputStream:
    def read(): Int =
      val one = ByteBuffer.allocate(1)
      if channel.read(one) <= 0 then -1 else one.get(0) & 0xff
    override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
      if length == 0 then 0 else channel.read(ByteBuffer.wrap(bytes, offset, length))
    override def close(): Unit = channel.close()
    def position: Long = channel.position
    def seek(position: Long): Unit =
      val _ = channel.position(position)

/** A Parquet file written by parquet-hadoop itself, small row groups and all, with no table. */
object Written:

  /** Field ids set, as a table format would set them; `name` is null on every tenth row. */
  val schema: MessageType = Types
    .buildMessage()
    .required(INT64)
    .id(1)
    .named("id")
    .optional(BINARY)
    .as(stringType())
    .id(2)
    .named("name")
    .named("row")

  val Rows = 1000

  def write(dir: Path): Path =
    val path = dir.resolve("people.parquet")
    val groups = SimpleGroupFactory(schema)
    // A row group is cut when it passes this size, checked every hundred rows or so: several.
    Using.resource(
      ExampleParquetWriter.builder(LocalOutputFile(path)).withType(schema).withRowGroupSize(4096L).build()
    ) { writer =>
      (0 until Rows).foreach { i =>
        val row = groups.newGroup().append("id", i.toLong)
        if i % 10 != 0 then row.add("name", s"person $i")
        writer.write(row)
      }
    }
    path
