// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

// The table format axis: Iceberg, later Delta and Hudi, each in its own terms (docs/architecture.md).

/** A table, found: its name, which format it is in, and where.
  *
  * What a [[CatalogConnection]] resolves a name to, and what a [[TableFormat]] opens: the seam
  * between the two axes, as [[CatalogRef]] is the way into the first.
  *
  * Either the table is somewhere – a name, a format, a location – and its format opens it from
  * there; or its catalog has already opened it, as an Iceberg catalog loads the table it
  * resolves, and the reference hands that over itself ([[preopened]]). No format has to ask which
  * kind of reference it was given.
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

  /** The table, when the catalog that resolved it has already opened it: taken as it is, so it is
    * not read again. Otherwise its format opens it from where it is.
    */
  def preopened(session: Session): Option[TableReader] = None

  /** Where the table is, for its format to open it from there. */
  def located: LocatedTableRef = LocatedTableRef(name, format, location, properties)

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

  /** Opens the table at a location by reading its own metadata there. Total: a table its catalog
    * opened never gets here ([[TableRef.preopened]]).
    */
  def open(ref: LocatedTableRef, session: Session): TableReader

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

  /** The table's health (R17): its format's own node, with its own tabs and checks, which the
    * tree puts first among the table's children – so it is in the same place in every format
    * (decision 14). A format with none shows none.
    */
  def health: Option[Node] = None
