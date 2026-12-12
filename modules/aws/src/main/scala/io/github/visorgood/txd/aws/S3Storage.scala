// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.aws

import io.github.visorgood.txd.{FileInfo, SeekableInputStream, Storage, StorageProvider}
import org.apache.iceberg.aws.s3.S3FileIO

import java.time.Instant
import scala.jdk.CollectionConverters.*

/** S3, and anything that speaks its API — MinIO, R2, Ceph — reached with the client's own keys.
  *
  * For files no catalog vended keys for: a table found by path (R13), later a file on its own.
  * Iceberg's `S3FileIO` does the reading, configured by Iceberg's property names, which `-p`
  * passes as they are: `s3.endpoint`, `s3.path-style-access`, `client.region`, and the keys
  * themselves when they are not in the environment. Without keys it uses the AWS SDK's default
  * chain: environment variables, `~/.aws`, the instance's role.
  */
object S3StorageProvider extends StorageProvider:
  val schemes: Set[String] = Set("s3", "s3a", "s3n")

  def open(properties: Map[String, String]): Storage =
    val io = S3FileIO()
    io.initialize(properties.asJava)
    S3Storage(io)

/** `S3FileIO` as the tool's [[Storage]]. The same Adapter as Iceberg's own `FileIOStorage`,
  * written again here so that this module does not depend on the Iceberg one (decision 9).
  */
final case class S3Storage(io: S3FileIO) extends Storage:

  def length(path: String): Long = io.newInputFile(path).getLength

  def open(path: String): SeekableInputStream =
    val stream = io.newInputFile(path).newStream()
    new SeekableInputStream:
      def read(): Int = stream.read()
      override def read(bytes: Array[Byte], offset: Int, length: Int): Int = stream.read(bytes, offset, length)
      override def close(): Unit = stream.close()
      def position: Long = stream.getPos
      def seek(position: Long): Unit = stream.seek(position)

  /** The SDK client and its connection pool, which this store opened. */
  override def close(): Unit = io.close()

  /** Lazy: the listing is paged through as the iterator is drawn on. */
  def list(prefix: String): Iterator[FileInfo] =
    io.listPrefix(prefix).iterator.asScala.map { info =>
      FileInfo(
        info.location,
        info.size,
        Option.when(info.createdAtMillis > 0)(Instant.ofEpochMilli(info.createdAtMillis))
      )
    }
