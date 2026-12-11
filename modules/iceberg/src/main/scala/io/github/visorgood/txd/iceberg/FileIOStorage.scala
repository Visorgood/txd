// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{FileInfo, SeekableInputStream, Storage}
import org.apache.iceberg.io.{FileIO, InputFile, SupportsPrefixOperations}

import java.time.Instant
import scala.jdk.CollectionConverters.*

/** A table's own `FileIO`, as the tool's [[Storage]].
  *
  * The Adapter that lets every file format read a table's files with whatever the catalog
  * arranged for them — vended keys, a signer — without knowing any of it. Iceberg picks the
  * implementation by scheme: `S3FileIO` for `s3://`, `HadoopFileIO` for a path.
  */
final case class FileIOStorage(io: FileIO) extends Storage:

  def length(path: String): Long = io.newInputFile(path).getLength

  def open(path: String): SeekableInputStream =
    val stream = io.newInputFile(path).newStream()
    new SeekableInputStream:
      def read(): Int = stream.read()
      override def read(bytes: Array[Byte], offset: Int, length: Int): Int = stream.read(bytes, offset, length)
      override def close(): Unit = stream.close()
      def position: Long = stream.getPos
      def seek(position: Long): Unit = stream.seek(position)

  /** Every implementation the tool reaches through — `S3FileIO`, `HadoopFileIO`,
    * `ResolvingFileIO` — can list a prefix; an in-memory one cannot.
    */
  def list(prefix: String): Iterator[FileInfo] = io match
    case prefixed: SupportsPrefixOperations =>
      // Lazy all the way: S3FileIO pages through the listing as the iterator is drawn on.
      prefixed.listPrefix(prefix).iterator.asScala.map { info =>
        FileInfo(
          info.location,
          info.size,
          Option.when(info.createdAtMillis > 0)(Instant.ofEpochMilli(info.createdAtMillis))
        )
      }
    case other => throw UnsupportedOperationException(s"${other.getClass.getSimpleName} cannot list $prefix")

/** The other way round: a file in the tool's [[Storage]] as Iceberg's `InputFile`, for the
  * readers in iceberg-core that take one — Puffin's. The length is known already.
  */
final class StorageInputFile(storage: Storage, path: String, length: Long) extends InputFile:
  def getLength: Long = length
  def location: String = path
  def exists: Boolean = true

  def newStream(): org.apache.iceberg.io.SeekableInputStream =
    val stream = storage.open(path)
    new org.apache.iceberg.io.SeekableInputStream:
      def getPos: Long = stream.position
      def seek(position: Long): Unit = stream.seek(position)
      def read(): Int = stream.read()
      override def read(bytes: Array[Byte], offset: Int, length: Int): Int = stream.read(bytes, offset, length)
      override def close(): Unit = stream.close()
