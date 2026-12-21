// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import io.github.visorgood.txd.{Bounds, Failure, FailureException, Storage}
import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.format.Util
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ColumnChunkMetaData, FileMetaData}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.io.{DelegatingSeekableInputStream, InputFile, SeekableInputStream}
import org.apache.parquet.schema.{LogicalTypeAnnotation, PrimitiveType}

import java.io.{BufferedInputStream, ByteArrayInputStream, InputStream}
import java.nio.charset.StandardCharsets
import java.nio.{ByteBuffer, ByteOrder}
import java.time.{Instant, LocalDateTime, LocalTime, ZoneOffset}
import java.util.Locale
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.{Try, Using}

/** The boundary with parquet-hadoop (R15), as the iceberg module's reads and `Decode` are with Iceberg.
  *
  * Reads a Parquet file's footer – schema, row groups, column chunks and their statistics – into
  * the values below. Only the footer: no page is read, so no codec is ever exercised. The file is
  * read through the tool's [[Storage]], which the table format hands over – for an Iceberg table,
  * the table's own `FileIO` – so whatever can read the table's metadata can read this; nothing
  * here knows about Hadoop paths, object stores or table formats.
  */
object Parquet:

  /** `size` is the file's length as the table records it, which saves asking the store.
    *
    * When it is right, the file's magic is where it says the file ends. When it is not, the
    * store is asked, and the footer read where the file really ends: the footer's `fileSize` is
    * then the store's, and the table's check sees the two differ instead of a file that seems not
    * to be Parquet.
    */
  def footer(storage: Storage, path: String, size: Option[Long] = None): ParquetFooter =
    // Read first, and checked here: parquet-hadoop reports a file that is not Parquet as a bare
    // RuntimeException, which would be indistinguishable from any other.
    val recorded = size.map(length => length -> footerLength(storage, path, length))
    val (length, footerSize) = recorded match
      case Some((length, Right(footerSize))) => (length, footerSize)
      case _ =>
        val stored = storage.length(path)
        val found = recorded match
          case Some((length, wrong)) if length == stored => wrong
          case _ => footerLength(storage, path, stored)
        found.fold(detail => throw FailureException(Failure.Corrupt(path, detail)), stored -> _)
    Using.resource(ParquetFileReader.open(ParquetInput(storage, path, length))) { reader =>
      val metadata = reader.getFooter
      val file = metadata.getFileMetaData
      // Each column's chunks across the row groups, gathered once: a wide file of many row groups
      // has hundreds of thousands, and looking each column up in every row group is quadratic.
      val chunksOf = metadata.getBlocks.asScala.toList
        .flatMap(_.getColumns.asScala)
        .groupBy(_.getPath.toDotString)
      ParquetFooter(
        fileSize = length,
        footerLength = footerSize,
        createdBy = Option(file.getCreatedBy),
        encryption = Encryption.of(file.getEncryptionType),
        keyValueMetadata = file.getKeyValueMetaData.asScala.toList.sortBy(_._1),
        columns = file.getSchema.getColumns.asScala.toList.map { descriptor =>
          val primitive = descriptor.getPrimitiveType
          val path = descriptor.getPath.mkString(".")
          val chunks = chunksOf.getOrElse(path, Nil)
          // The file's own statistics for the column: its chunks' merged, as a reader with no
          // table would see them. Merged by Parquet, by type: the strings would not compare.
          val bounds = fileBounds(primitive, chunks.map(_.getStatistics))
          ParquetColumn(
            path = path,
            fieldId = Option(primitive.getId).map(_.intValue),
            physicalType = physical(primitive.getPrimitiveTypeName.toString, primitive.getTypeLength),
            logicalType = Option(primitive.getLogicalTypeAnnotation).map(_.toString),
            repetition = primitive.getRepetition.toString.toLowerCase(Locale.ROOT),
            maxDefinitionLevel = descriptor.getMaxDefinitionLevel,
            maxRepetitionLevel = descriptor.getMaxRepetitionLevel,
            valueCount = chunks.map(_.getValueCount).sum,
            nullCount = Option.when(chunks.forall(chunk => Option(chunk.getStatistics).exists(_.isNumNullsSet)))(
              chunks.map(_.getStatistics.getNumNulls).sum
            ),
            min = bounds.map(_._1),
            max = bounds.map(_._2)
          )
        },
        rowGroups = metadata.getBlocks.asScala.toVector.zipWithIndex.map(rowGroup)
      )
    }

  /** A column's bounds across the file, from its chunks' statistics: merged by Parquet, by type,
    * since the strings would not compare. Only when every chunk has some – a row group without
    * them may hold values outside what the others say – and some value is not null.
    */
  private[parquet] def fileBounds(
      primitive: PrimitiveType,
      chunks: List[Statistics[?] | Null]
  ): Option[(String, String)] =
    val stats = chunks.flatMap(chunk => Option(chunk).filterNot(_.isEmpty))
    Option
      .when(stats.nonEmpty && stats.size == chunks.size) {
        val merged = Statistics.createStats(primitive)
        stats.foreach(merged.mergeStatistics)
        merged
      }
      .filter(_.hasNonNullValue)
      .map(minMax)

  /** A column's least and greatest value, spelled as [[Bounds]] spells them, so the table's beside
    * them read across: a time, a timestamp and a decimal from the value and its logical type;
    * bytes with none in hex. The rest – a string, a UUID, a number, an INT96 – as Parquet's own
    * stringifier spells them, which follows the logical type.
    */
  private[parquet] def minMax(stats: Statistics[?]): (String, String) =
    val primitive = stats.`type`
    def spelled(value: Any, parquets: => String): String =
      Try(spell(primitive, value)).toOption.flatten.getOrElse(parquets)
    (spelled(stats.genericGetMin, stats.minAsString), spelled(stats.genericGetMax, stats.maxAsString))

  private def spell(primitive: PrimitiveType, value: Any): Option[String] =
    import LogicalTypeAnnotation.{
      DecimalLogicalTypeAnnotation,
      TimeLogicalTypeAnnotation,
      TimeUnit,
      TimestampLogicalTypeAnnotation
    }
    def nanos(unit: TimeUnit, n: Long): Long = unit match
      case TimeUnit.MILLIS => n * 1_000_000L
      case TimeUnit.MICROS => n * 1_000L
      case TimeUnit.NANOS => n
    (Option(primitive.getLogicalTypeAnnotation), value) match
      case (Some(time: TimeLogicalTypeAnnotation), n: java.lang.Number) =>
        Some(Bounds.time(LocalTime.ofNanoOfDay(nanos(time.getUnit, n.longValue))))
      case (Some(stamp: TimestampLogicalTypeAnnotation), n: java.lang.Number) =>
        val total = nanos(stamp.getUnit, n.longValue)
        val instant = Instant.ofEpochSecond(Math.floorDiv(total, 1_000_000_000L), Math.floorMod(total, 1_000_000_000L))
        Some(
          if stamp.isAdjustedToUTC then Bounds.instant(instant)
          else Bounds.timestamp(LocalDateTime.ofInstant(instant, ZoneOffset.UTC))
        )
      case (Some(decimal: DecimalLogicalTypeAnnotation), n: java.lang.Number) =>
        Some(Bounds.decimal(java.math.BigDecimal.valueOf(n.longValue, decimal.getScale)))
      case (Some(decimal: DecimalLogicalTypeAnnotation), bytes: Binary) =>
        Some(Bounds.decimal(java.math.BigDecimal(java.math.BigInteger(bytes.getBytes), decimal.getScale)))
      case (None, bytes: Binary) => Some(Bounds.hex(bytes.getBytes))
      case _ => None

  /** One column chunk's page index (R15): where each page is and which rows it holds, and – when
    * the writer wrote a column index too – each page's null count and bounds.
    *
    * Two small reads at the locations the footer gives, and no page: the index sits between the
    * last row group and the footer, written there so a reader can skip pages without opening
    * them. Parsed with Parquet's own converter, and the bounds rendered with the column type's
    * stringifier, as the footer's are.
    */
  def pageIndex(storage: Storage, path: String, chunk: ColumnChunkMeta, rowCount: Long): PageIndex =
    val offsets = chunk.offsetIndex.map(at =>
      ParquetMetadataConverter.fromParquetOffsetIndex(readIndex(storage, path, at)(Util.readOffsetIndex))
    )
    // Null for a type Parquet keeps no column index for.
    val values = chunk.columnIndex.flatMap(at =>
      Option(
        ParquetMetadataConverter.fromParquetColumnIndex(
          chunk.primitive,
          readIndex(storage, path, at)(Util.readColumnIndex)
        )
      )
    )
    val pages = offsets.fold(Vector.empty[PageMeta]) { index =>
      val nullPages = values.map(_.getNullPages.asScala.toVector)
      val nullCounts = values.flatMap(v => Option(v.getNullCounts).map(_.asScala.toVector))
      val mins = values.map(_.getMinValues.asScala.toVector)
      val maxes = values.map(_.getMaxValues.asScala.toVector)
      (0 until index.getPageCount).toVector.map { page =>
        val first = index.getFirstRowIndex(page)
        val isNull = nullPages.flatMap(_.lift(page)).exists(_.booleanValue)
        val bounds =
          if isNull then None
          else
            for
              min <- mins.flatMap(_.lift(page))
              max <- maxes.flatMap(_.lift(page))
            yield minMax(
              Statistics.getBuilderForReading(chunk.primitive).withMin(bytes(min)).withMax(bytes(max)).build()
            )
        PageMeta(
          ordinal = page,
          offset = index.getOffset(page),
          compressedSize = index.getCompressedPageSize(page),
          firstRow = first,
          rows = index.getLastRowIndex(page, rowCount) - first + 1,
          nullPage = isNull,
          nullCount = nullCounts.flatMap(_.lift(page)).map(_.longValue),
          min = bounds.map(_._1),
          max = bounds.map(_._2),
          unencodedBytes = index.getUnencodedByteArrayDataBytes(page).toScala.map(_.longValue)
        )
      }
    }
    PageIndex(
      hasOffsets = offsets.isDefined,
      hasValues = values.isDefined,
      boundaryOrder = values.map(_.getBoundaryOrder.toString.toLowerCase(Locale.ROOT)),
      pages = pages
    )

  /** An index structure at its place in the file: read whole when its length is known, and
    * streamed otherwise, the Thrift reader stopping where the structure ends.
    */
  private def readIndex[A](storage: Storage, path: String, at: IndexLocation)(parse: InputStream => A): A =
    Using.resource(storage.open(path)) { stream =>
      stream.seek(at.offset)
      at.length.fold(parse(BufferedInputStream(stream)))(length =>
        parse(ByteArrayInputStream(stream.readNBytes(length)))
      )
    }

  private def bytes(buffer: ByteBuffer): Array[Byte] =
    val copy = new Array[Byte](buffer.remaining)
    buffer.duplicate.get(copy)
    copy

  /** The footer's own size, which parquet-hadoop parses but does not report.
    *
    * A Parquet file ends with the footer, then its length as four little-endian bytes, then the
    * magic `PAR1` – `PARE` when the footer is encrypted. A wide table with many row groups can
    * carry a footer of megabytes, and every reader fetches it before anything else.
    */
  private def footerLength(storage: Storage, path: String, length: Long): Either[String, Long] =
    if length < 12 then Left(s"${length.toString} bytes: too short for a Parquet file")
    else
      Using.resource(storage.open(path)) { stream =>
        val tail =
          try
            stream.seek(length - 8)
            stream.readNBytes(8)
          catch case _: java.io.EOFException => Array.emptyByteArray
        if tail.length < 8 then Left(s"shorter than ${length.toString} bytes")
        else
          val magic = new String(tail, 4, 4, StandardCharsets.US_ASCII)
          if magic != "PAR1" && magic != "PARE" then
            Left(s"not a Parquet file: it ends in ${magic.map(c => if c.isControl then '.' else c)}, not PAR1")
          else Right(ByteBuffer.wrap(tail, 0, 4).order(ByteOrder.LITTLE_ENDIAN).getInt & 0xffffffffL)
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
      min = statistics.filter(_.hasNonNullValue).map(minMax(_)._1),
      max = statistics.filter(_.hasNonNullValue).map(minMax(_)._2),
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
        .flatMap(_.getUnencodedByteArrayDataBytes.toScala.map(_.longValue)),
      primitive = primitive
    )

  /** `FIXED_LEN_BYTE_ARRAY` carries its length: `FIXED_LEN_BYTE_ARRAY(16)` for a UUID. */
  private def physical(name: String, length: Int): String =
    if name == "FIXED_LEN_BYTE_ARRAY" then s"$name($length)" else name

  /** A file in the tool's [[Storage]] seen as Parquet's `InputFile`: the Adapter between the two.
    *
    * Parquet's `DelegatingSeekableInputStream` supplies every `read` and `readFully` on top of a
    * plain stream; only the position has to be delegated. The length is known already, so asking
    * the store again – a HEAD request on S3 – is saved.
    */
  private final class ParquetInput(storage: Storage, path: String, length: Long) extends InputFile:
    def getLength: Long = length
    def newStream(): SeekableInputStream =
      val stream = storage.open(path)
      new DelegatingSeekableInputStream(stream):
        def getPos: Long = stream.position
        def seek(position: Long): Unit = stream.seek(position)

/** A Parquet file's footer (R15): what a reader learns before reading any data. */
/** Whether, and how much of, a file is encrypted (Parquet Modular Encryption): no part of it, its
  * columns under a footer left readable, or its footer too.
  */
enum Encryption(val label: String):
  case Unencrypted extends Encryption("unencrypted")
  case PlaintextFooter extends Encryption("plaintext footer")
  case EncryptedFooter extends Encryption("encrypted footer")

object Encryption:
  def of(kind: FileMetaData.EncryptionType): Encryption = kind match
    case FileMetaData.EncryptionType.UNENCRYPTED => Unencrypted
    case FileMetaData.EncryptionType.PLAINTEXT_FOOTER => PlaintextFooter
    case FileMetaData.EncryptionType.ENCRYPTED_FOOTER => EncryptedFooter

final case class ParquetFooter(
    fileSize: Long,
    footerLength: Long,
    /** The writer and its version: `parquet-mr version 1.17.1 (build …)`. */
    createdBy: Option[String],
    encryption: Encryption,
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
    maxRepetitionLevel: Int,
    /** Across every row group: values, nulls included, and the bounds of the non-null ones. */
    valueCount: Long = 0,
    nullCount: Option[Long] = None,
    min: Option[String] = None,
    max: Option[String] = None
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
    unencodedByteArrayBytes: Option[Long],
    /** Parquet's own type, kept to read the page index with: its bounds are rendered by type. */
    primitive: PrimitiveType
):

  /** Data pages written both with the dictionary and without it: the dictionary filled up – it
    * has a size limit – and the writer went on in plain encoding for the rest of the chunk.
    * Unknown when the writer kept no encoding stats.
    */
  def dictionaryFallback: Option[Boolean] =
    dataPages.map(pages =>
      pages.exists((encoding, _) => ColumnChunkMeta.isDictionary(encoding)) &&
        pages.exists((encoding, _) => !ColumnChunkMeta.isDictionary(encoding))
    )

object ColumnChunkMeta:
  /** `PLAIN_DICTIONARY` is the v1 name, `RLE_DICTIONARY` the v2 one, for the same thing. */
  def isDictionary(encoding: String): Boolean = encoding == "PLAIN_DICTIONARY" || encoding == "RLE_DICTIONARY"

/** One column chunk's page index. Either half may be missing: a writer can leave out the column
  * index – the bounds – and keep the offset index, and older writers leave out both.
  */
final case class PageIndex(
    hasOffsets: Boolean,
    hasValues: Boolean,
    /** Whether the pages' bounds rise or fall in page order: `ascending`, `descending`, `unordered`. */
    boundaryOrder: Option[String],
    pages: Vector[PageMeta]
)

object PageIndex:
  /** What a chunk without a page index has. */
  val none: PageIndex = PageIndex(hasOffsets = false, hasValues = false, boundaryOrder = None, pages = Vector.empty)

/** One page, as the page index describes it. Bounds are absent for a page of nulls only. */
final case class PageMeta(
    ordinal: Int,
    offset: Long,
    compressedSize: Int,
    firstRow: Long,
    rows: Long,
    nullPage: Boolean,
    nullCount: Option[Long],
    min: Option[String],
    max: Option[String],
    unencodedBytes: Option[Long]
)
