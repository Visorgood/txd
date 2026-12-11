// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{SeekableInput, Storage, StoredFile}
import org.apache.iceberg.io.{FileIO, SupportsPrefixOperations}

import scala.jdk.CollectionConverters.*

/** A table's own `FileIO`, as the tool's [[Storage]].
  *
  * The Adapter that lets every file format read a table's files with whatever the catalog
  * arranged for them — vended keys, a signer — without knowing any of it. Iceberg picks the
  * implementation by scheme: `S3FileIO` for `s3://`, `HadoopFileIO` for a path.
  */
final case class FileIOStorage(io: FileIO) extends Storage:

  def length(path: String): Long = io.newInputFile(path).getLength

  def open(path: String): SeekableInput =
    val stream = io.newInputFile(path).newStream()
    new SeekableInput:
      def read(): Int = stream.read()
      override def read(bytes: Array[Byte], offset: Int, length: Int): Int = stream.read(bytes, offset, length)
      override def close(): Unit = stream.close()
      def position: Long = stream.getPos
      def seek(position: Long): Unit = stream.seek(position)

  /** Every implementation the tool reaches through — `S3FileIO`, `HadoopFileIO`,
    * `ResolvingFileIO` — can list a prefix; an in-memory one cannot.
    */
  def list(prefix: String): List[StoredFile] = io match
    case prefixed: SupportsPrefixOperations =>
      prefixed.listPrefix(prefix).asScala.toList.map(info => StoredFile(info.location, info.size))
    case other => throw UnsupportedOperationException(s"${other.getClass.getSimpleName} cannot list $prefix")
