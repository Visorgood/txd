// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import java.io.InputStream

// The storage axis: bytes, and the credentials to reach them (docs/architecture.md).

/** Bytes, wherever they are: the one interface every other axis reads through.
  *
  * Kept small on purpose — what a footer, a log or a manifest reader needs, and no more. Each
  * library's own I/O interface is an adapter over this one.
  */
trait Storage:
  def length(path: String): Long
  def open(path: String): SeekableInputStream
  def list(prefix: String): List[FileInfo]

/** A stream that can be repositioned: what every columnar reader needs to reach a footer.
  *
  * Iceberg's and Parquet's interfaces have the same name and the same two methods.
  */
abstract class SeekableInputStream extends InputStream:
  def position: Long
  def seek(position: Long): Unit

/** A file in a listing: where it is and how big. Iceberg's `FileInfo`, without the timestamp. */
final case class FileInfo(path: String, size: Long)

/** A kind of store, chosen by a location's scheme, and the factory for a [[Storage]] over it. */
trait StorageProvider:
  def schemes: Set[String]
  def open(access: StorageAccess): Storage

/** How a client is let at a table's files: the connection properties that arrange it. */
trait StorageAccess:
  def properties: Map[String, String]
