// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.LogicalTypeAnnotation.stringType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.{BINARY, INT64}
import org.apache.parquet.schema.{MessageType, Types}

import java.nio.file.Path
import scala.util.Using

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
