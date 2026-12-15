// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.orc

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{RawLocalFileSystem, Path as HadoopPath}
import org.apache.orc.storage.ql.exec.vector.{
  BytesColumnVector,
  ListColumnVector,
  LongColumnVector,
  StructColumnVector,
  TimestampColumnVector
}
import org.apache.orc.{CompressionKind, OrcConf, OrcFile, TypeDescription}

import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.sql.Timestamp
import scala.util.Using

/** An ORC file written by orc-core itself, small stripes and all, with no table.
  *
  * Field ids set as Iceberg sets them, in each type's `iceberg.id` attribute. Every tenth `name`
  * is null, every seventh `address` – and so its `city` too.
  */
object Written:

  /** The attribute the ids are in, as a table format would name it in the hints. */
  val IdAttribute = "iceberg.id"
  val idHints: Map[String, String] = Map(OrcFormat.FieldIdAttribute -> IdAttribute)

  val schema: TypeDescription =
    val s = TypeDescription.fromString(
      "struct<id:bigint,name:string,seen:timestamp with local time zone,tags:array<string>,address:struct<city:string>>"
    )
    List("id" -> 1, "name" -> 2, "seen" -> 3, "tags" -> 4, "tags._elem" -> 5, "address" -> 6, "address.city" -> 7)
      .foreach((name, id) => s.findSubtype(name).setAttribute(IdAttribute, id.toString))
    s

  val Rows = 10000

  /** ORC's least: a row index entry for every thousand rows. */
  val Stride = 1000
  private val Batch = 500

  def write(dir: Path, compression: CompressionKind = CompressionKind.ZLIB, name: String = "people.orc"): Path =
    val path = dir.resolve(name)
    val conf = Configuration(false)
    // The writer checks the stripe's size every so many rows: often, so that small stripes are cut.
    OrcConf.ROWS_BETWEEN_CHECKS.setLong(conf, 100L)
    // Made directly, not through FileSystem's cache: the cache registers a shutdown hook, which
    // fails noisily once sbt has dropped the test's class loader.
    val local = RawLocalFileSystem()
    local.initialize(java.net.URI.create("file:///"), conf)
    val options = OrcFile
      .writerOptions(conf)
      .setSchema(schema)
      .fileSystem(local)
      .compress(compression)
      .stripeSize(300000L)
      .rowIndexStride(Stride)
      .bloomFilterColumns("name")
    Using.resource(OrcFile.createWriter(HadoopPath(path.toUri), options)) { writer =>
      val batch = schema.createRowBatch(Batch)
      val id = batch.cols(0).asInstanceOf[LongColumnVector]
      val names = batch.cols(1).asInstanceOf[BytesColumnVector]
      val seen = batch.cols(2).asInstanceOf[TimestampColumnVector]
      val tags = batch.cols(3).asInstanceOf[ListColumnVector]
      val tag = tags.child.asInstanceOf[BytesColumnVector]
      val address = batch.cols(4).asInstanceOf[StructColumnVector]
      val city = address.fields(0).asInstanceOf[BytesColumnVector]
      def text(s: String) = s.getBytes(StandardCharsets.UTF_8)
      (0 until Rows).grouped(Batch).foreach { rows =>
        batch.reset()
        tag.reset()
        var elements = 0
        rows.foreach { i =>
          val r = batch.size
          id.vector(r) = i.toLong
          if i % 10 == 0 then
            names.noNulls = false
            names.isNull(r) = true
          else names.setVal(r, text(s"person $i"))
          seen.set(r, Timestamp.from(java.time.Instant.parse("2026-09-01T00:00:00Z").plusSeconds(i.toLong * 60)))
          tags.offsets(r) = elements.toLong
          tags.lengths(r) = (i % 3).toLong
          (0 until i % 3).foreach { n =>
            tag.ensureSize(elements + 1, true)
            tag.setVal(elements, text(s"tag $n"))
            elements += 1
          }
          tags.childCount = elements
          if i % 7 == 0 then
            address.noNulls = false
            address.isNull(r) = true
            city.noNulls = false
            city.isNull(r) = true
          else city.setVal(r, text(List("Berlin", "London", "Dubai")(i % 3)))
          batch.size += 1
        }
        writer.addRowBatch(batch)
      }
    }
    path
