// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

// The table format axis: Iceberg, later Delta and Hudi, each in its own terms (docs/architecture.md).

/** A table, found: its name, which format it is in, and where.
  *
  * What a [[CatalogConnection]] resolves a name to, and what a [[TableFormat]] opens: the seam
  * between the two axes, as [[CatalogRef]] is the way into the first. Implementations carry
  * whatever their format needs to open it without asking again — a loaded table, a metadata
  * location. The format that made a reference is the one that opens it.
  */
trait TableRef:
  def name: TableName
  def format: String
  def location: String

  /** What the catalog said about reaching the table's files: keys it vended for this table, an
    * endpoint. Added to the catalog's own properties when the table's [[Storage]] is opened
    * (`Session.storage`). Empty for a format whose library brings its own I/O, as Iceberg's does.
    */
  def properties: Map[String, String] = Map.empty

/** A table found by where it is, not by a catalog: a directory, or a file of its metadata. Its
  * format opens it by reading its own metadata there (R13).
  */
final case class LocatedTableRef(
    name: TableName,
    format: String,
    location: String,
    override val properties: Map[String, String] = Map.empty
) extends TableRef

/** A table format, and the factory for its tables. */
trait TableFormat:
  /** As references name it: `iceberg`. */
  def name: String
  def open(ref: TableRef, session: Session): TableReader

  /** Whether the table at `location` is in this format, by its layout: Iceberg's `metadata/`,
    * Delta's `_delta_log/`. For a table found by path, with no catalog to say. A format that
    * cannot tell says no.
    */
  def detect(storage: Storage, location: String): Boolean = false

/** A table, opened in its format's own terms, ready to be read. The rest of the tool reaches it
  * through `root`; nothing is read until a node below it asks.
  */
trait TableReader:
  def ref: TableRef
  def root: Node
