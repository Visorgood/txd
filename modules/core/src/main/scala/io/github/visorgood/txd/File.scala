// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

// The file format axis: Parquet, later ORC, Avro, Puffin (docs/architecture.md).

/** A file format, and the factory for its files.
  *
  * `open` only describes the file; nothing is read until the explorer asks for one of the
  * file's loads. So a file is a value, equal to any other opened with the same arguments, which
  * is what lets the tree find it again from one frame to the next.
  */
trait FileFormat:
  /** As table formats name it: `parquet`. */
  def name: String
  def open(storage: Storage, path: String, hints: FileHints, session: Session): File

/** A file, opened by its format: the parts below it in the tree, and the tabs it adds to the
  * panel of the table's own node for it.
  */
trait File:
  def needs(loads: Loads): List[Source[?]]
  def feeds(loads: Loads): Option[Source[?]]
  def parts(loads: Loads): List[Node]
  def tabs(loads: Loads): List[Tab]

/** What the table knows about a file's columns, by field id: what they are called and typed now.
  *
  * A file keeps the ids it was written with, and a table may have renamed a column since; the
  * table's name is the one a reader of the table knows it by.
  */
final case class FileHints(columns: Map[Int, ColumnHint])

object FileHints:
  val none: FileHints = FileHints(Map.empty)

final case class ColumnHint(name: String, typeName: String)
