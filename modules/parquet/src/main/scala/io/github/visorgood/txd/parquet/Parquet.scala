// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import io.github.visorgood.txd.{Failure, FailureException, Storage}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ColumnChunkMetaData}
import org.apache.parquet.io.{DelegatingSeekableInputStream, InputFile, SeekableInputStream}

import java.nio.charset.StandardCharsets
import java.nio.{ByteBuffer, ByteOrder}
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.Using

/** The boundary with parquet-hadoop (R15), as `Iceberg.scala` is the boundary with Iceberg.
  *
  * Reads a Parquet file's footer — schema, row groups, column chunks and their statistics — into
  * the values below. Only the footer: no page is read, so no codec is ever exercised. The file is
  * read through the tool's [[Storage]], which the table format hands over — for an Iceberg table,
  * the table's own `FileIO` — so whatever can read the table's metadata can read this; nothing
  * here knows about Hadoop paths, object stores or table formats.
  */
object Parquet:

  /** `size` is the file's length when the table already knows it, which saves asking the store. */
  def footer(storage: Storage, path: String, size: Option[Long] = None): ParquetFooter =
    val length = size.getOrElse(storage.length(path))
    // Read first, and checked here: parquet-hadoop reports a file that is not Parquet as a bare
    // RuntimeException, which would be indistinguishable from any other.
    val footerSize = footerLength(storage, path, length)
    Using.resource(ParquetFileReader.open(ParquetInput(storage, path, length))) { reader =>
      val metadata = reader.getFooter
      val file = metadata.getFileMetaData
      ParquetFooter(
        fileSize = length,
        footerLength = footerSize,
        createdBy = Option(file.getCreatedBy),
        encryption = file.getEncryptionType.toString.toLowerCase.replace('_', ' '),
        keyValueMetadata = file.getKeyValueMetaData.asScala.toList.sortBy(_._1),
        columns = file.getSchema.getColumns.asScala.toList.map { descriptor =>
          val primitive = descriptor.getPrimitiveType
          ParquetColumn(
            path = descriptor.getPath.mkString("."),
            fieldId = Option(primitive.getId).map(_.intValue),
            physicalType = physical(primitive.getPrimitiveTypeName.toString, primitive.getTypeLength),
            logicalType = Option(primitive.getLogicalTypeAnnotation).map(_.toString),
            repetition = primitive.getRepetition.toString.toLowerCase,
            maxDefinitionLevel = descriptor.getMaxDefinitionLevel,
            maxRepetitionLevel = descriptor.getMaxRepetitionLevel
          )
        },
        rowGroups = metadata.getBlocks.asScala.toVector.zipWithIndex.map(rowGroup)
      )
    }

  /** The footer's own size, which parquet-hadoop parses but does not report.
    *
    * A Parquet file ends with the footer, then its length as four little-endian bytes, then the
    * magic `PAR1` — `PARE` when the footer is encrypted. A wide table with many row groups can
    * carry a footer of megabytes, and every reader fetches it before anything else.
    */
  private def footerLength(storage: Storage, path: String, length: Long): Long =
    def corrupt(detail: String) = FailureException(Failure.Corrupt(path, detail))
    if length < 12 then throw corrupt(s"${length.toString} bytes: too short for a Parquet file")
    Using.resource(storage.open(path)) { stream =>
      stream.seek(length - 8)
      val tail = stream.readNBytes(8)
      val magic = new String(tail, 4, 4, StandardCharsets.US_ASCII)
      if magic != "PAR1" && magic != "PARE" then
        throw corrupt(s"not a Parquet file: it ends in ${magic.map(c => if c.isControl then '.' else c)}, not PAR1")
      ByteBuffer.wrap(tail, 0, 4).order(ByteOrder.LITTLE_ENDIAN).getInt & 0xffffffffL
    }

  private def rowGroup(block: BlockMetaData, ordinal: Int): RowGroupMeta =
    RowGroupMeta(
      ordinal = ordinal,
      rowCount = block.getRowCount,
      // -1 when the writer did not record it; older writers leave the field out.
      firstRowIndex = Option(block.getRowIndexOffset).filter(_ >= 0),
      startingOffset = block.getStartingPos,
      compressedSize = block.getCompressedSize,
      uncompressedSize = block.getTotalByteSize,
      columns = block.getColumns.asScala.toVector.map(columnChunk)
    )

  private def columnChunk(chunk: ColumnChunkMetaData): ColumnChunkMeta =
    val primitive = chunk.getPrimitiveType
    val statistics = Option(chunk.getStatistics).filterNot(_.isEmpty)
    val encodingStats = Option(chunk.getEncodingStats)
    def index(offset: Long, length: Int) = IndexLocation(offset, Option(length).filter(_ > 0))
    ColumnChunkMeta(
      path = chunk.getPath.toDotString,
      physicalType = physical(primitive.getPrimitiveTypeName.toString, primitive.getTypeLength),
      logicalType = Option(primitive.getLogicalTypeAnnotation).map(_.toString),
      codec = chunk.getCodec.toString,
      encodings = chunk.getEncodings.asScala.toList.map(_.toString).sorted,
      dictionaryPages = encodingStats.map(stats =>
        stats.getDictionaryEncodings.asScala.toList.map(e => e.toString -> stats.getNumDictionaryPagesEncodedAs(e))
      ),
      dataPages = encodingStats.map(stats =>
        stats.getDataEncodings.asScala.toList.map(e => e.toString -> stats.getNumDataPagesEncodedAs(e)).sorted
      ),
      valueCount = chunk.getValueCount,
      nullCount = statistics.filter(_.isNumNullsSet).map(_.getNumNulls),
      // The stringifier is Parquet's own and follows the logical type: a timestamp, a decimal
      // with its scale, a UTF-8 string — or hex for bytes without one.
      min = statistics.filter(_.hasNonNullValue).map(_.minAsString),
      max = statistics.filter(_.hasNonNullValue).map(_.maxAsString),
      compressedSize = chunk.getTotalSize,
      uncompressedSize = chunk.getTotalUncompressedSize,
      firstDataPageOffset = chunk.getFirstDataPageOffset,
      dictionaryPageOffset = Option.when(chunk.hasDictionaryPage)(chunk.getDictionaryPageOffset),
      columnIndex = Option(chunk.getColumnIndexReference).map(ref => index(ref.getOffset, ref.getLength)),
      offsetIndex = Option(chunk.getOffsetIndexReference).map(ref => index(ref.getOffset, ref.getLength)),
      bloomFilter = Option.when(chunk.getBloomFilterOffset >= 0)(
        index(chunk.getBloomFilterOffset, chunk.getBloomFilterLength)
      ),
      unencodedByteArrayBytes = Option(chunk.getSizeStatistics)
        .filter(_.isValid)
        .flatMap(_.getUnencodedByteArrayDataBytes.toScala.map(_.longValue))
    )

  /** `FIXED_LEN_BYTE_ARRAY` carries its length: `FIXED_LEN_BYTE_ARRAY(16)` for a UUID. */
  private def physical(name: String, length: Int): String =
    if name == "FIXED_LEN_BYTE_ARRAY" then s"$name($length)" else name

  /** A file in the tool's [[Storage]] seen as Parquet's `InputFile`: the Adapter between the two.
    *
    * Parquet's `DelegatingSeekableInputStream` supplies every `read` and `readFully` on top of a
    * plain stream; only the position has to be delegated. The length is known already, so asking
    * the store again — a HEAD request on S3 — is saved.
    */
  private final class ParquetInput(storage: Storage, path: String, length: Long) extends InputFile:
    def getLength: Long = length
    def newStream(): SeekableInputStream =
      val stream = storage.open(path)
      new DelegatingSeekableInputStream(stream):
        def getPos: Long = stream.position
        def seek(position: Long): Unit = stream.seek(position)

/** A Parquet file's footer (R15): what a reader learns before reading any data. */
final case class ParquetFooter(
    fileSize: Long,
    footerLength: Long,
    /** The writer and its version: `parquet-mr version 1.17.1 (build …)`. */
    createdBy: Option[String],
    encryption: String,
    keyValueMetadata: List[(String, String)],
    /** Leaf columns, in schema order. Their `fieldId` is the table's field id, when a table format wrote it. */
    columns: List[ParquetColumn],
    rowGroups: Vector[RowGroupMeta]
):
  def rowCount: Long = rowGroups.map(_.rowCount).sum

final case class ParquetColumn(
    path: String,
    fieldId: Option[Int],
    physicalType: String,
    logicalType: Option[String],
    repetition: String,
    maxDefinitionLevel: Int,
    maxRepetitionLevel: Int
)

/** A row group: Parquet's unit of parallelism and of skipping by statistics. */
final case class RowGroupMeta(
    ordinal: Int,
    rowCount: Long,
    /** The index of its first row in the file. */
    firstRowIndex: Option[Long],
    startingOffset: Long,
    compressedSize: Long,
    uncompressedSize: Long,
    columns: Vector[ColumnChunkMeta]
)

/** Where a structure lives in the file. The length is unknown when the writer did not record it. */
final case class IndexLocation(offset: Long, length: Option[Int])

/** One column of one row group: Parquet's unit of I/O. */
final case class ColumnChunkMeta(
    path: String,
    physicalType: String,
    logicalType: Option[String],
    codec: String,
    /** Every encoding used in the chunk, definition and repetition levels included. */
    encodings: List[String],
    /** Pages by encoding, when the writer recorded encoding stats. */
    dictionaryPages: Option[List[(String, Int)]],
    dataPages: Option[List[(String, Int)]],
    valueCount: Long,
    nullCount: Option[Long],
    min: Option[String],
    max: Option[String],
    compressedSize: Long,
    uncompressedSize: Long,
    firstDataPageOffset: Long,
    dictionaryPageOffset: Option[Long],
    /** The page index: per-page min, max and null counts, and per-page offsets and first rows. */
    columnIndex: Option[IndexLocation],
    offsetIndex: Option[IndexLocation],
    bloomFilter: Option[IndexLocation],
    /** Bytes of BYTE_ARRAY values before encoding and compression: what a reader materialises. */
    unencodedByteArrayBytes: Option[Long]
)
