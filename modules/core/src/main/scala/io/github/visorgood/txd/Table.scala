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
  def name: String
  def format: String
  def location: String

/** A table format, and the factory for its tables. */
trait TableFormat:
  /** As references name it: `iceberg`. */
  def name: String
  def open(ref: TableRef, session: Session): TableReader

/** A table, opened in its format's own terms, ready to be read. The rest of the tool reaches it
  * through `root`; nothing is read until a node below it asks.
  */
trait TableReader:
  def ref: TableRef
  def root: Node
