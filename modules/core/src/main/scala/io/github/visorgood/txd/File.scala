// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import scala.annotation.unused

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

  /** What the file's format finds in it against what its table declares, passed in the hints'
    * properties: a file format has no thresholds of its own (decision 14). None by default, and
    * none where the table declares nothing.
    */
  def findings(@unused loads: Loads): List[Finding] = Nil

/** What the table knows about a file before anyone reads it.
  *
  *   - `columns`: what each column is called and typed in the table now. A file keeps the names
  *     and ids it was written with, and the table may have renamed a column since.
  *   - `size`: the file's length, which the table's metadata records – so the store need not be
  *     asked for it.
  *   - `properties`: anything else a format may need to read the file – where the writer kept
  *     field ids, encryption keys, say – under keys the reading format names, prefixed with its
  *     own name: `<format>.<key>`. The table format sets them, knowing how it writes its files;
  *     a format ignores keys that are not its own.
  *   - `records`: how many rows the table says the file holds. With each column's counts and
  *     bounds, it is what a file format checks its own footer against: every table format keeps
  *     such statistics per file – Iceberg in manifests, Delta in `add` actions, Hudi in its
  *     metadata table – because planning prunes files by them.
  */
final case class FileHints(
    columns: List[ColumnHint] = Nil,
    size: Option[Long] = None,
    properties: Map[String, String] = Map.empty,
    records: Option[Long] = None
):

  /** The column as the table knows it: by field id where the file has one, else by its name in
    * the file. Iceberg finds columns by id; Delta, in column mapping `name` mode, by the physical
    * name it gave them (`col-…`); Hudi and plain Hive tables by name.
    */
  def column(fieldId: Option[Int], physicalName: String): Option[ColumnHint] =
    fieldId.flatMap(byId.get).orElse(byPhysicalName.get(physicalName))

  // Indexed once: a panel asks for every column of a file, and a wide one has thousands.
  private lazy val byId: Map[Int, ColumnHint] = columns.flatMap(c => c.fieldId.map(_ -> c)).toMap
  private lazy val byPhysicalName: Map[String, ColumnHint] = columns.flatMap(c => c.physicalName.map(_ -> c)).toMap

object FileHints:
  val none: FileHints = FileHints()

/** One column as the table knows it, with what a file may know it by – an id, a physical name –
  * and the statistics the table keeps for it in this file, each absent when the table keeps none.
  * Bounds are spelled as [[Bounds]] spells a value of `typeName`, the table's name for the
  * column's type, as a file format spells its own: so the two compare.
  */
final case class ColumnHint(
    fieldId: Option[Int],
    physicalName: Option[String],
    name: String,
    typeName: String,
    valueCount: Option[Long] = None,
    nullCount: Option[Long] = None,
    lower: Option[String] = None,
    upper: Option[String] = None
)
