// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

// The catalog axis: where the tables are, and how the tool gets in (docs/architecture.md).

/** Which catalog to open, as named on the command line.
  *
  * One location for every kind: a directory, a URI. A catalog that serves several warehouses
  * needs one named; one whose location *is* its warehouse does not.
  */
final case class CatalogRef(location: String, warehouse: Option[String]):

  /** A URI rather than a path: what tells a server from a directory. */
  def isUri: Boolean = location.startsWith("http://") || location.startsWith("https://")

  /** What names the warehouse: the flag where there is one, the location where there is not. */
  def warehouseName: String = warehouse.getOrElse(location)

  /** This reference as it would be typed again, so an error can suggest a command that works. */
  def asArguments: String = warehouse.fold(location)(name => s"$location --warehouse $name")

/** One entry of a listing: something that lives in a catalog, named in full.
  *
  * Full names mean every entry can be pasted straight into another command.
  */
final case class CatalogEntry(name: String, kind: CatalogEntry.Kind)

object CatalogEntry:
  /** Declared namespace-first so sorting groups namespaces above tables. */
  enum Kind:
    case Namespace, Table

/** A kind of catalog — a directory of tables, a REST server, … — and the factory for a
  * connection to one. JDBC's shape: a driver accepts a URL and connects to it.
  */
trait CatalogConnector:
  def name: String
  def accepts(ref: CatalogRef): Boolean
  def connect(ref: CatalogRef): CatalogConnection

/** A catalog, connected to. It lists, it resolves a name to a [[TableRef]], and it owns its
  * connection, which closing it releases.
  */
trait CatalogConnection extends AutoCloseable:
  def ref: CatalogRef
  def list(namespace: Option[String]): List[CatalogEntry]
  def resolve(table: String): TableRef

/** How a client is let into a catalog: the connection properties its library expects. */
trait CatalogAuth:
  def properties: Map[String, String]
