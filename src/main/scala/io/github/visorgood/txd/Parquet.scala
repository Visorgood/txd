// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import org.apache.iceberg.io.{FileIO, InputFile as IcebergInputFile}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ColumnChunkMetaData}
import org.apache.parquet.io.{DelegatingSeekableInputStream, InputFile, SeekableInputStream}

import java.nio.{ByteBuffer, ByteOrder}
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.Using

/** The boundary with parquet-hadoop (R15), as `Iceberg.scala` is the boundary with Iceberg.
  *
  * Reads a Parquet file's footer — schema, row groups, column chunks and their statistics — into
  * the values below. Only the footer: no page is read, so no codec is ever exercised. The file is
  * opened through the table's own `FileIO`, so whatever can read the table's manifests can read
  * this; nothing here knows about Hadoop paths or object stores.
  *
  * Format-specific on purpose. ORC and Avro files get no row groups, and a future format gets its
  * own file like this one rather than a branch in the core.
  */
object Parquet:

  def footer(io: FileIO, path: String): ParquetFooter =
    val input = io.newInputFile(path)
    val length = input.getLength
    Using.resource(ParquetFileReader.open(ParquetInput(input))) { reader =>
      val metadata = reader.getFooter
      val file = metadata.getFileMetaData
      ParquetFooter(
        fileSize = length,
        footerLength = footerLength(input, length),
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
  private def footerLength(input: IcebergInputFile, length: Long): Long =
    Using.resource(input.newStream()) { stream =>
      stream.seek(length - 8)
      val tail = stream.readNBytes(8)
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

  /** Iceberg's `InputFile` seen as Parquet's.
    *
    * Iceberg has this adapter too — `ParquetIO.file` in iceberg-parquet — but package-private,
    * and that module would bring Iceberg's whole Parquet read and write path for two methods.
    * Parquet's `DelegatingSeekableInputStream` supplies every `read` and `readFully` on top of a
    * plain stream; only the position has to be delegated.
    */
  private final class ParquetInput(file: IcebergInputFile) extends InputFile:
    def getLength: Long = file.getLength
    def newStream(): SeekableInputStream =
      val stream = file.newStream()
      new DelegatingSeekableInputStream(stream):
        def getPos: Long = stream.getPos
        def seek(position: Long): Unit = stream.seek(position)

/** A Parquet file's footer (R15): what a reader learns before reading any data. */
final case class ParquetFooter(
    fileSize: Long,
    footerLength: Long,
    /** The writer and its version: `parquet-mr version 1.17.1 (build …)`. */
    createdBy: Option[String],
    encryption: String,
    keyValueMetadata: List[(String, String)],
    /** Leaf columns, in schema order. Their `fieldId` is Iceberg's field id, when Iceberg wrote it. */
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
