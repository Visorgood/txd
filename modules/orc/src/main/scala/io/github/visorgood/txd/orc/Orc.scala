// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.orc

import io.github.visorgood.txd.{Bounds, Failure, FailureException, Render, SeekableInputStream, Storage}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.fs.{
  FSDataInputStream,
  FSDataOutputStream,
  FileStatus,
  FileSystem,
  PositionedReadable,
  Seekable,
  Path as HadoopPath
}
import org.apache.hadoop.util.Progressable
import org.apache.orc.impl.{BufferChunk, ColumnStatisticsImpl, InStream, OrcCodecPool, StreamName, OrcTail as Tail}
import org.apache.orc.protobuf.{CodedInputStream, InvalidProtocolBufferException}
import org.apache.orc.{
  BinaryColumnStatistics,
  BooleanColumnStatistics,
  ColumnStatistics,
  DateColumnStatistics,
  DecimalColumnStatistics,
  DoubleColumnStatistics,
  FileFormatException,
  IntegerColumnStatistics,
  OrcFile,
  OrcProto,
  StringColumnStatistics,
  TimestampColumnStatistics,
  TypeDescription
}

import java.io.{EOFException, IOException, InputStream}
import java.net.URI
import java.nio.charset.{CharacterCodingException, StandardCharsets}
import java.nio.{BufferUnderflowException, ByteBuffer}
import java.time.ZoneOffset
import java.util.Locale
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** The boundary with orc-core, as `Parquet` is with parquet-hadoop.
  *
  * Reads an ORC file's tail – postscript, footer, and the stripe statistics in its metadata –
  * into the values below, and, for one stripe, its footer and row index. No row is ever decoded.
  * Unlike Parquet's, ORC's tail is compressed with the file's own codec, so reading it does
  * exercise one. The file is read through the tool's [[Storage]], which the table format hands
  * over; nothing here knows about object stores or table formats.
  */
object Orc:

  /** `size` is the file's length as the table records it, which saves asking the store.
    *
    * When it is right, the file's postscript is where it says the file ends. When it is not – the
    * file does not end as ORC there, or its tail does not parse – the store is asked, and the tail
    * read where the file really ends: the table's check then sees the two sizes differ, instead of
    * a file that seems not to be ORC. A tail that does not parse there either is `Corrupt`.
    */
  def tail(storage: Storage, path: String, size: Option[Long] = None): OrcTail =
    val recorded = size.filter(endsAsOrc(storage, path, _)).map(length => length -> tailAt(storage, path, length))
    recorded match
      case Some((_, Right(read))) => read
      case _ =>
        val stored = storage.length(path)
        val found = recorded match
          case Some((length, damaged)) if length == stored => damaged
          case _ => isOrc(storage, path, stored).flatMap(_ => tailAt(storage, path, stored))
        found.fold(detail => throw FailureException(Failure.Corrupt(path, detail)), identity)

  /** The tail, as if the file ended at `length`; what is wrong with it, where it does not parse. */
  private def tailAt(storage: Storage, path: String, length: Long): Either[String, OrcTail] =
    parsing("its tail") {
      val options = OrcFile.readerOptions(Conf).filesystem(OneFile(storage, path, length)).maxLength(length)
      Using.resource(OrcFile.createReader(OneFile.Path, options)) { reader =>
        tailOf(reader, length, options.getOrcTail)
      }
    }

  private def tailOf(reader: org.apache.orc.Reader, length: Long, raw: Tail): OrcTail =
    val fileTail = reader.getFileTail
    val postscript = fileTail.getPostscript
    val footer = fileTail.getFooter
    val schema = reader.getSchema
    val rows = reader.getNumberOfRows
    val types = (0 to schema.getMaximumId).toVector.map(schema.findSubtype)
    // Statistics are kept for every column, the root struct included: its values are the rows.
    val fileStats = reader.getStatistics.toVector
    val stripeStats = reader.getStripeStatistics.asScala.toVector.map(_.getColumnStatistics.toVector)
    val stripes = reader.getStripes.asScala.toVector
    val firstRows = stripes.scanLeft(0L)(_ + _.getNumberOfRows)
    OrcTail(
      fileSize = length,
      postscriptLength = fileTail.getPostscriptLength.toInt,
      footerLength = postscript.getFooterLength,
      metadataLength = postscript.getMetadataLength,
      compression = reader.getCompressionKind.toString,
      compressionBlockSize = reader.getCompressionSize,
      fileVersion = reader.getFileVersion.getName,
      writer = OrcFile.WriterImplementation.from(footer.getWriter).toString,
      writerVersion = reader.getWriterVersion.toString,
      softwareVersion = Option(reader.getSoftwareVersion).filter(_.nonEmpty),
      calendar = footer.getCalendar.toString.toLowerCase(Locale.ROOT).replace('_', ' '),
      rowCount = rows,
      rowIndexStride = reader.getRowIndexStride,
      contentLength = reader.getContentLength,
      userMetadata =
        reader.getMetadataKeys.asScala.toList.sorted.map(key => key -> metadataValue(reader.getMetadataValue(key))),
      columns = types.map(column(_, fileStats, rows)),
      stripes = stripes.zipWithIndex.map { (stripe, ordinal) =>
        StripeMeta(
          ordinal = ordinal,
          offset = stripe.getOffset,
          indexLength = stripe.getIndexLength,
          dataLength = stripe.getDataLength,
          footerLength = stripe.getFooterLength,
          rowCount = stripe.getNumberOfRows,
          firstRow = firstRows(ordinal),
          columns = stripeStats
            .lift(ordinal)
            .fold(Vector.empty)(stats =>
              types.map(t => stats.lift(t.getId).fold(OrcStats.none)(statsOf(t, _, Some(stripe.getNumberOfRows))))
            )
        )
      },
      encrypted = !footer.getEncryption.getKeyList.isEmpty,
      raw = raw
    )

  private def column(t: TypeDescription, stats: Vector[ColumnStatistics], rows: Long): OrcColumn =
    OrcColumn(
      id = t.getId,
      name = if t.getId == 0 then "" else t.getFullFieldName,
      attributes = t.getAttributeNames.asScala.map(key => key -> t.getAttributeValue(key)).toMap,
      typeName = typeName(t),
      compound = !t.getCategory.isPrimitive,
      parent = Option(t.getParent).map(_.getId),
      inContainer = inContainer(t),
      stats = stats.lift(t.getId).fold(OrcStats.none)(statsOf(t, _, Some(rows)))
    )

  /** A primitive's own name – `bigint`, `decimal(10,2)`, `timestamp with local time zone` – and a
    * compound type's category only: its children are columns of their own, listed beside it.
    */
  private def typeName(t: TypeDescription): String =
    if t.getCategory.isPrimitive then t.toString else t.getCategory.getName

  /** Below a list or a map: there a column has a value per element, not per row. */
  private def inContainer(t: TypeDescription): Boolean =
    Iterator
      .iterate(Option(t.getParent))(_.flatMap(p => Option(p.getParent)))
      .takeWhile(_.isDefined)
      .flatten
      .exists(p => p.getCategory == TypeDescription.Category.LIST || p.getCategory == TypeDescription.Category.MAP)

  /** One column's statistics, in its own type's terms.
    *
    * ORC counts a column's values without its nulls, and says only whether it has any of its own.
    * Where the column has a slot in every row – not below a list or a map – the nulls are the rows
    * less the values: a row whose struct above the column is null has no value for it either, and
    * a reader sees a null there, though the column itself never wrote one.
    */
  private[orc] def statsOf(t: TypeDescription, stats: ColumnStatistics, rows: Option[Long]): OrcStats =
    val values = stats.getNumberOfValues
    val bounds: Option[(String, String)] =
      if values == 0 then None
      else
        stats match
          case s: IntegerColumnStatistics => Some(s.getMinimum.toString -> s.getMaximum.toString)
          case s: DoubleColumnStatistics => Some(s.getMinimum.toString -> s.getMaximum.toString)
          case s: StringColumnStatistics =>
            for
              lower <- Option(s.getLowerBound)
              upper <- Option(s.getUpperBound)
            yield lower -> upper
          case s: DecimalColumnStatistics =>
            for
              min <- Option(s.getMinimum)
              max <- Option(s.getMaximum)
            yield Bounds.decimal(min.bigDecimalValue) -> Bounds.decimal(max.bigDecimalValue)
          case s: DateColumnStatistics => Some(s.getMinimumLocalDate.toString -> s.getMaximumLocalDate.toString)
          case s: TimestampColumnStatistics =>
            def render(at: java.sql.Timestamp) =
              val instant = at.toInstant
              // An instant, in UTC; a timestamp without a zone, as the wall time it is.
              if t.getCategory == TypeDescription.Category.TIMESTAMP_INSTANT then Bounds.instant(instant)
              else Bounds.timestamp(instant.atOffset(ZoneOffset.UTC).toLocalDateTime)
            for
              min <- Option(s.getMinimumUTC)
              max <- Option(s.getMaximumUTC)
            yield render(min) -> render(max)
          case s: BooleanColumnStatistics =>
            Some((if s.getFalseCount > 0 then "false" else "true") -> (if s.getTrueCount > 0 then "true" else "false"))
          case _ => None
    val sum = stats match
      case s: IntegerColumnStatistics => Option.when(s.isSumDefined)(Render.count(s.getSum))
      case s: DoubleColumnStatistics => Some(s.getSum.toString)
      case s: DecimalColumnStatistics => Option(s.getSum).map(_.toString)
      // ORC sums the strings' lengths in bytes, UTF-8, not in characters.
      case s: StringColumnStatistics => Some(s"${Render.bytes(s.getSum)} in UTF-8")
      case s: BinaryColumnStatistics => Some(Render.bytes(s.getSum))
      case _ => None
    OrcStats(
      values = values,
      hasNull = stats.hasNull,
      nulls = rows.filter(_ => !inContainer(t)).map(_ - values),
      min = bounds.map(_._1),
      max = bounds.map(_._2),
      sum = sum,
      bytesOnDisk = Option(stats.getBytesOnDisk).filter(_ > 0)
    )

  /** One stripe's footer: its streams, where each sits, and each column's encoding.
    *
    * One request, of the footer's bytes only, at the stripe's end: no index or data stream is
    * read. A stream's place is the stripe's start plus the lengths of the streams listed before
    * it – the footer lists them in the order they sit. An encrypted column's streams are not
    * listed one by one: each encryption variant has one region in the index area and one in the
    * data area, `ENCRYPTED_INDEX` and `ENCRYPTED_DATA`, listed in their place.
    */
  def stripe(storage: Storage, path: String, tail: OrcTail, ordinal: Int): StripeDetail =
    val stripe = tail.stripes(ordinal)
    val footer =
      parsed(storage, path, tail, s"stripe ${ordinal.toString}'s footer", stripe.footerOffset, stripe.footerLength)(
        OrcProto.StripeFooter.parseFrom(_)
      )
    val offsets = footer.getStreamsList.asScala.scanLeft(stripe.offset)(_ + _.getLength)
    StripeDetail(
      writerTimezone = Option(footer.getWriterTimezone).filter(_.nonEmpty),
      streams = footer.getStreamsList.asScala.toVector.zip(offsets).map { (stream, offset) =>
        StreamMeta(
          column = stream.getColumn,
          kind = stream.getKind.toString,
          offset = offset,
          length = stream.getLength,
          isIndex = StreamName.getArea(stream.getKind) == StreamName.Area.INDEX
        )
      },
      encodings = footer.getColumnsList.asScala.toVector.map(encoding =>
        EncodingMeta(encoding.getKind.toString, Option.when(encoding.hasDictionarySize)(encoding.getDictionarySize))
      )
    )

  /** One column's row index in a stripe – an entry per run of `rowIndexStride` rows, with that
    * run's statistics – from its `ROW_INDEX` stream, which the stripe's footer says where to find.
    *
    * One request, of that stream only: the row index sits at the start of the stripe so a reader
    * can skip runs of rows without decompressing them. Bloom filters sit there too, and are left
    * unread: the footer says how big they are.
    */
  def rowIndex(storage: Storage, path: String, tail: OrcTail, ordinal: Int, stream: StreamMeta): Vector[RowIndexEntry] =
    val stripe = tail.stripes(ordinal)
    val what = s"stripe ${ordinal.toString}'s row index of column ${stream.column.toString}"
    val index = parsed(storage, path, tail, what, stream.offset, stream.length)(OrcProto.RowIndex.parseFrom(_))
    val t = tail.raw.getSchema.findSubtype(stream.column)
    val stride = tail.rowIndexStride.toLong
    index.getEntryList.asScala.toVector.zipWithIndex.map { (entry, n) =>
      val first = n * stride
      val rows = (stripe.rowCount - first).min(stride)
      RowIndexEntry(
        ordinal = n,
        firstRow = first,
        rows = rows,
        stats = statsOf(t, ColumnStatisticsImpl.deserialize(t, entry.getStatistics), Some(rows)),
        positions = entry.getPositionsCount
      )
    }

  /** A stretch of the file – a stripe's footer, a column's row index – read in one request,
    * decompressed with the file's codec, and parsed: `Corrupt` where it does not parse.
    */
  private def parsed[A](storage: Storage, path: String, tail: OrcTail, what: String, offset: Long, length: Long)(
      parse: CodedInputStream => A
  ): A =
    parsing(what) {
      if length > Int.MaxValue then throw IllegalArgumentException(s"${length.toString} bytes long")
      val bytes = Using.resource(storage.open(path)) { stream =>
        stream.seek(offset)
        stream.readNBytes(length.toInt)
      }
      if bytes.length < length then
        throw EOFException(s"${(length - bytes.length).toString} bytes short at ${(offset + bytes.length).toString}")
      val kind = tail.raw.getCompressionKind
      // None for an uncompressed file: the stream then reads the bytes as they are.
      val codec = OrcCodecPool.getCodec(kind)
      try
        val options = InStream.options().withCodec(codec).withBufferSize(tail.compressionBlockSize)
        parse(
          InStream.createCodedInputStream(
            InStream.create(what, BufferChunk(ByteBuffer.wrap(bytes), 0), 0, length, options)
          )
        )
      finally if codec != null then OrcCodecPool.returnCodec(kind, codec)
    }.fold(detail => throw FailureException(Failure.Corrupt(path, detail)), identity)

  /** `read`, or what is wrong with the bytes it parsed.
    *
    * ORC's failures to parse – a protobuf that does not decode, a length past the end, a buffer
    * too short – say the file is damaged, and are told apart from the store's, which are thrown
    * on as they are: an expired key is not a corrupt file.
    */
  private def parsing[A](what: String)(read: => A): Either[String, A] =
    try Right(unwrapped(read))
    catch
      case error: Exception =>
        damage(error).fold(throw error)(why => Left(s"$what does not parse: $why"))

  private def damage(error: Throwable): Option[String] =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(8)
      .collectFirst {
        case e: (InvalidProtocolBufferException | FileFormatException | EOFException | IllegalArgumentException |
              IndexOutOfBoundsException | NegativeArraySizeException | BufferUnderflowException) =>
          Option(e.getMessage).filter(_.nonEmpty).getOrElse(e.getClass.getSimpleName)
      }

  /** ORC asks for configuration everywhere; none of it from the classpath's site files. */
  private val Conf = Configuration(false)

  /** ORC wraps whatever the store threw – an expired key, a missing object – in an `IOException`
    * of its own while it reads the tail. Unwrapped, so the store's own failure is the one told.
    */
  private def unwrapped[A](read: => A): A =
    try read
    catch
      case wrapped: IOException if wrapped.getCause.isInstanceOf[RuntimeException] =>
        throw wrapped.getCause

  /** Whether the file ends as ORC does at `length`: the magic `ORC` closing the postscript, and
    * after it the postscript's length, one byte, which must fit in the file. All four bytes: a
    * file one byte shorter than the table says still has the magic where the table expects it.
    */
  private def endsAsOrc(storage: Storage, path: String, length: Long): Boolean =
    length >= 4 && bytes(storage, path, length - 4, 4).exists { last =>
      val postscript = last(3) & 0xff
      new String(last, 0, 3, StandardCharsets.US_ASCII) == "ORC" && postscript > 3 && postscript < length
    }

  /** Whether the file is ORC: it ends as ORC does, or – from writers older than that magic, Hive
    * 0.11's – it at least starts with `ORC`. Only asked of the length the store gives: a file
    * starts with `ORC` whatever length the table thinks it has.
    *
    * Checked here, before ORC is given the file: its own error names the path it was handed,
    * which is not the store's, and says nothing of what it found instead.
    */
  private def isOrc(storage: Storage, path: String, length: Long): Either[String, Unit] =
    if length < 4 then Left(s"${length.toString} bytes: too short for an ORC file")
    else if endsAsOrc(storage, path, length) || magic(storage, path, 0).contains("ORC") then Right(())
    else
      val found = magic(storage, path, length - 4).getOrElse("").map(c => if c.isControl then '.' else c)
      Left(s"not an ORC file: its postscript does not end in ORC, but in $found")

  /** Three bytes at `at`, as ASCII; none past the end. */
  private def magic(storage: Storage, path: String, at: Long): Option[String] =
    bytes(storage, path, at, 3).map(new String(_, StandardCharsets.US_ASCII))

  /** `n` bytes at `at`; none where the file ends before them. */
  private def bytes(storage: Storage, path: String, at: Long, n: Int): Option[Array[Byte]] =
    Using.resource(storage.open(path)) { stream =>
      val read =
        try
          stream.seek(at)
          stream.readNBytes(n)
        catch case _: EOFException => Array.emptyByteArray
      Option.when(read.length == n)(read)
    }

  /** A value of the footer's user metadata: text where it is UTF-8, its size where it is not. */
  private def metadataValue(buffer: ByteBuffer): MetadataValue =
    val size = buffer.remaining.toLong
    val text =
      try Some(StandardCharsets.UTF_8.newDecoder().decode(buffer.duplicate).toString)
      catch case _: CharacterCodingException => None
    MetadataValue(size, text)

  /** A file in the tool's [[Storage]] seen as the Hadoop `FileSystem` ORC reads through: the
    * Adapter between the two.
    *
    * It holds that one file. ORC opens no other, so every path it is asked for is this file, and
    * nothing here turns a Hadoop path back into a store's – an S3 key with two slashes in a row
    * would not survive the trip. The length is known already, which saves asking the store. Only
    * reads: anything else ORC might ask of a file system throws.
    */
  private final class OneFile(storage: Storage, path: String, length: Long) extends FileSystem:
    setConf(Conf)
    def getUri: URI = OneFile.Uri
    override def getScheme: String = OneFile.Uri.getScheme
    def open(f: HadoopPath, bufferSize: Int): FSDataInputStream = FSDataInputStream(Positioned(storage.open(path)))
    override def open(f: HadoopPath): FSDataInputStream = open(f, 0)
    def getFileStatus(f: HadoopPath): FileStatus = FileStatus(length, false, 1, length, 0L, f)
    def listStatus(f: HadoopPath): Array[FileStatus] = Array(getFileStatus(f))
    def getWorkingDirectory: HadoopPath = HadoopPath("/")
    def setWorkingDirectory(dir: HadoopPath): Unit = ()
    def create(
        f: HadoopPath,
        permission: FsPermission,
        overwrite: Boolean,
        bufferSize: Int,
        replication: Short,
        blockSize: Long,
        progress: Progressable
    ): FSDataOutputStream = readOnly
    def append(f: HadoopPath, bufferSize: Int, progress: Progressable): FSDataOutputStream = readOnly
    def rename(src: HadoopPath, dst: HadoopPath): Boolean = readOnly
    def delete(f: HadoopPath, recursive: Boolean): Boolean = readOnly
    def mkdirs(f: HadoopPath, permission: FsPermission): Boolean = readOnly
    private def readOnly = throw UnsupportedOperationException(s"$path is opened for reading only")

  private object OneFile:
    val Uri: URI = URI.create("txd-orc:///")

    /** What ORC is told the file is called. Never turned back into the store's path. */
    val Path: HadoopPath = HadoopPath("txd-orc:///file.orc")

  /** The tool's stream as Hadoop's: seekable, and readable at a position without moving.
    *
    * ORC reads by position – `readFully(offset, …)` – and Hadoop's `FSDataInputStream` takes only
    * a stream that can; the position is put back after each such read, as Hadoop requires.
    */
  private final class Positioned(stream: SeekableInputStream) extends InputStream with Seekable with PositionedReadable:
    override def read(): Int = stream.read()
    override def read(buffer: Array[Byte], offset: Int, length: Int): Int = stream.read(buffer, offset, length)
    override def close(): Unit = stream.close()
    def seek(position: Long): Unit = stream.seek(position)
    def getPos: Long = stream.position
    def seekToNewSource(target: Long): Boolean = false

    def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int =
      at(position)(stream.read(buffer, offset, length))

    def readFully(position: Long, buffer: Array[Byte], offset: Int, length: Int): Unit =
      at(position) {
        val read = stream.readNBytes(buffer, offset, length)
        if read < length then throw EOFException(s"${length - read} bytes short at ${position + read}")
      }

    def readFully(position: Long, buffer: Array[Byte]): Unit = readFully(position, buffer, 0, buffer.length)

    private def at[A](position: Long)(read: => A): A =
      val back = stream.position
      stream.seek(position)
      try read
      finally stream.seek(back)

/** An ORC file's tail: what a reader learns before reading a stripe.
  *
  * The file ends with the postscript – which says how the rest is compressed and how long each
  * part is – after the footer, with the schema, the stripes and the file's statistics, and the
  * metadata, which holds each stripe's statistics.
  */
final case class OrcTail(
    fileSize: Long,
    postscriptLength: Int,
    footerLength: Long,
    /** The stripe statistics. */
    metadataLength: Long,
    /** `ZLIB`, `ZSTD`, `SNAPPY`, `LZ4`, `LZO` or `NONE`: the tail itself is compressed with it. */
    compression: String,
    compressionBlockSize: Int,
    /** The format's version: `0.12` since 2013. */
    fileVersion: String,
    /** Which implementation wrote it, `ORC_JAVA`, `ORC_CPP`, `TRINO`, …, and which of its fixes it had. */
    writer: String,
    writerVersion: String,
    /** The writer's own version: `ORC Java 1.9.9`. */
    softwareVersion: Option[String],
    /** How dates before 1582 were written: `julian gregorian`, or `proleptic gregorian`. */
    calendar: String,
    rowCount: Long,
    /** Rows per row index entry: what a reader can skip at once inside a stripe. */
    rowIndexStride: Int,
    contentLength: Long,
    userMetadata: List[(String, MetadataValue)],
    /** Every column, by id, the root struct at 0: ORC numbers every type in the schema, compound
      * ones too, in pre-order.
      */
    columns: Vector[OrcColumn],
    stripes: Vector[StripeMeta],
    /** Whether any column is encrypted (ORC's column encryption). */
    encrypted: Boolean,
    /** ORC's own reading of the tail, handed back when a stripe is read, so it is not read twice. */
    private[orc] raw: Tail
):
  /** The columns below the root, which is the row itself. */
  def leaves: Vector[OrcColumn] = columns.drop(1)

/** A column: every type in the schema is one, a struct as well as its fields. */
final case class OrcColumn(
    id: Int,
    /** ORC's own path to it: `address.city`, `tags._elem`, `attrs._key`. Empty for the root. */
    name: String,
    /** The type's attributes, as the writer set them. ORC has no field id of its own; a table
      * format that keeps one keeps it here, under a key of its choosing (see `OrcFormat`).
      */
    attributes: Map[String, String],
    typeName: String,
    /** A struct, list, map or union: a column with statistics, but no values of its own. */
    compound: Boolean,
    parent: Option[Int],
    /** Below a list or a map: values per element, not per row. */
    inContainer: Boolean,
    /** Across the whole file. */
    stats: OrcStats
)

/** A column's statistics, for the file, a stripe or a run of rows.
  *
  * `values` leaves out nulls, as ORC counts them; `nulls` is derived where it can be (see
  * `Orc.statsOf`). Bounds are rendered in the column's own type; a long string's may be truncated
  * by the writer, which keeps bounds then rather than the values themselves.
  */
final case class OrcStats(
    values: Long,
    hasNull: Boolean,
    nulls: Option[Long],
    min: Option[String],
    max: Option[String],
    /** Integers' and decimals' sum; strings' and binaries' total length in bytes. */
    sum: Option[String],
    /** The column's streams' bytes in the file, as the writer recorded them. */
    bytesOnDisk: Option[Long]
):
  /** Values with nulls, as table formats count them: where nulls are known. */
  def valuesWithNulls: Option[Long] = nulls.map(_ + values)

object OrcStats:
  /** For a column or a stripe the writer kept no statistics for. */
  val none: OrcStats = OrcStats(0, hasNull = false, None, None, None, None, None)

/** A stripe: ORC's unit of parallelism, and of skipping by statistics. */
final case class StripeMeta(
    ordinal: Int,
    offset: Long,
    /** The row index and bloom filters, at the start of the stripe. */
    indexLength: Long,
    dataLength: Long,
    /** The stripe's own footer, at its end: its streams and encodings. */
    footerLength: Long,
    rowCount: Long,
    firstRow: Long,
    /** By column id, from the tail's metadata; empty when the writer kept none. */
    columns: Vector[OrcStats]
):
  def length: Long = indexLength + dataLength + footerLength
  def footerOffset: Long = offset + indexLength + dataLength

/** A value of the footer's user metadata: its size, and its text when it is UTF-8. */
final case class MetadataValue(size: Long, text: Option[String])

/** One stripe's footer, read. */
final case class StripeDetail(
    writerTimezone: Option[String],
    /** In the order they sit in the stripe: the index streams first, then the data. */
    streams: Vector[StreamMeta],
    /** By column id. */
    encodings: Vector[EncodingMeta]
):
  /** Where a column's row index is, when the writer wrote one. */
  def rowIndexOf(column: Int): Option[StreamMeta] = streams.find(s => s.column == column && s.kind == "ROW_INDEX")

/** A stream: one kind of a column's bytes – `PRESENT`, `DATA`, `LENGTH`, `DICTIONARY_DATA`,
  * `ROW_INDEX`, `BLOOM_FILTER_UTF8`, … – and whether it sits in the stripe's index area, as ORC
  * places each kind.
  */
final case class StreamMeta(column: Int, kind: String, offset: Long, length: Long, isIndex: Boolean)

/** How a column is encoded in a stripe: `DIRECT_V2`, `DICTIONARY_V2`, …, with the dictionary's size. */
final case class EncodingMeta(kind: String, dictionarySize: Option[Int])

/** A row index entry: a run of rows, with its statistics, and where in each stream it starts. */
final case class RowIndexEntry(ordinal: Int, firstRow: Long, rows: Long, stats: OrcStats, positions: Int)
