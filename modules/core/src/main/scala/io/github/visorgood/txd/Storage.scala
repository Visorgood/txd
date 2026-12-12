// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import java.io.InputStream
import java.time.Instant

// The storage axis: bytes, wherever they are (docs/architecture.md).

/** Bytes, wherever they are: the one interface every other axis reads through.
  *
  * Kept small on purpose – what a footer, a log or a manifest reader needs, and no more. Each
  * library's own I/O interface is an adapter over this one.
  *
  * Closeable, because a store may hold a client – S3's keeps a pool of connections – and nothing
  * to close by default. Whoever opened a store closes it: a [[Session]] the stores it opened, a
  * connector the one it opened to look at a location.
  */
trait Storage extends AutoCloseable:
  def length(path: String): Long
  def open(path: String): SeekableInputStream

  /** Every file under `prefix`, at any depth. An iterator, because a table's directory can hold
    * millions: whoever lists takes as many as it needs.
    */
  def list(prefix: String): Iterator[FileInfo]

  def close(): Unit = ()

object Storage:
  /** The scheme of a location – `s3`, `gs`, `hdfs` – or `file` for a plain path. */
  def scheme(location: String): String =
    val at = location.indexOf("://")
    if at > 0 then location.substring(0, at) else "file"

/** A stream that can be repositioned: what every columnar reader needs to reach a footer.
  *
  * Iceberg's and Parquet's interfaces have the same name and the same two methods.
  */
abstract class SeekableInputStream extends InputStream:
  def position: Long
  def seek(position: Long): Unit

/** A file in a listing: where it is, how big, and when it was written, where the store says.
  *
  * Iceberg's `FileInfo`. The time is what tells a file a commit is still writing from one nothing
  * will ever reference: the difference between an orphan and a file in flight.
  */
final case class FileInfo(path: String, size: Long, modified: Option[Instant])

/** A kind of store, chosen by a location's scheme, and the factory for a [[Storage]] over it.
  *
  * Opened with properties, as Iceberg's `FileIO.initialize` is: the catalog's own, and whatever the
  * catalog vended for the table at hand (`Session.storage`).
  */
trait StorageProvider:
  def schemes: Set[String]
  def open(properties: Map[String, String]): Storage
