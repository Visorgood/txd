// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{Failure, FailureException, FileInfo, SeekableInputStream, Storage}
import org.apache.iceberg.io.{FileIO, InputFile, OutputFile, SupportsPrefixOperations}

import java.time.Instant
import scala.jdk.CollectionConverters.*
import scala.util.Try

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
    // Listing is a capability, and not every FileIO has it: a store this build cannot list.
    case other =>
      throw FailureException(
        Failure.Unsupported("listing with", other.getClass.getSimpleName, List("a FileIO that lists by prefix"))
      )

/** Local files through `local`, every other through `rest`: a path's scheme decides, so a table
  * whose files are spread over stores is still read whole.
  */
final case class LocalFirst(local: Storage, rest: Storage) extends Storage:
  private def of(path: String): Storage = if Storage.scheme(path) == "file" then local else rest
  def length(path: String): Long = of(path).length(path)
  def open(path: String): SeekableInputStream = of(path).open(path)
  def list(prefix: String): Iterator[FileInfo] = of(prefix).list(prefix)

/** The other way round: the tool's [[Storage]] as Iceberg's `FileIO`, for a table found by path
  * with no catalog (R13). Iceberg reads its metadata, manifest lists and manifests through it,
  * from the store the tool opened itself with the client's own keys.
  *
  * Read-only: the table it opens can be read and nothing else, so a write fails here rather than
  * anywhere near the table.
  */
final class StorageFileIO(val storage: Storage) extends FileIO:
  def newInputFile(path: String): InputFile = StorageInputFile(storage, path)
  override def newInputFile(path: String, length: Long): InputFile = StorageInputFile(storage, path, Some(length))
  def newOutputFile(path: String): OutputFile = throw UnsupportedOperationException(s"read-only, will not write $path")
  def deleteFile(path: String): Unit = throw UnsupportedOperationException(s"read-only, will not delete $path")

  /** No settings of its own. Iceberg asks, to decide whether to cache manifests. */
  override def properties(): java.util.Map[String, String] = java.util.Map.of()

/** A file in the tool's [[Storage]] as Iceberg's `InputFile`, for the readers in iceberg-core
  * that take one — Puffin's, and every reader of a table opened by path. Its length is asked
  * once, when it is not known already.
  */
final class StorageInputFile(storage: Storage, path: String, known: Option[Long] = None) extends InputFile:
  private lazy val length = known.getOrElse(storage.length(path))
  def getLength: Long = length
  def location: String = path
  def exists: Boolean = Try(length).isSuccess

  def newStream(): org.apache.iceberg.io.SeekableInputStream =
    val stream = storage.open(path)
    new org.apache.iceberg.io.SeekableInputStream:
      def getPos: Long = stream.position
      def seek(position: Long): Unit = stream.seek(position)
      def read(): Int = stream.read()
      override def read(bytes: Array[Byte], offset: Int, length: Int): Int = stream.read(bytes, offset, length)
      override def close(): Unit = stream.close()
