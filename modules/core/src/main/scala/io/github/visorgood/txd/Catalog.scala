// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

// The catalog axis: where the tables are, and how the tool gets in (docs/architecture.md).

/** A catalog, as configured: the properties its client is opened with.
  *
  * The shape every Iceberg client already takes — Spark's `spark.sql.catalog.<name>.*`,
  * PyIceberg's `.pyiceberg.yaml` — and the one a profile saves. Three keys mean something to the
  * tool: `type` names the connector, `uri` where a server is, `warehouse` which warehouse, or which
  * directory. Everything else goes to the connector's client untouched: a token, an endpoint, a
  * Nessie branch, a Glue region. A map rather than fields, so a catalog with settings of its own
  * needs no change here.
  */
final case class CatalogRef(properties: Map[String, String]):

  def get(key: String): Option[String] = properties.get(key)

  /** Which connector, when it is named; otherwise the connectors decide by `uri` and `warehouse`. */
  def kind: Option[String] = get(CatalogRef.Type)
  def uri: Option[String] = get(CatalogRef.Uri)
  def warehouse: Option[String] = get(CatalogRef.Warehouse)

  /** What a person calls it: the warehouse where there is one, else the server. */
  def label: String = warehouse.orElse(uri).orElse(kind).getOrElse("catalog")

  /** Where it is: the server, or the warehouse directory. */
  def location: String = uri.orElse(warehouse).getOrElse(label)

  /** This reference as it would be typed again, so an error can suggest a command that works.
    *
    * Only the keys the command line has flags for. Other properties are left out on purpose: they
    * are where tokens and secrets go, and a suggestion is printed.
    */
  def asArguments: String =
    val located = uri.fold(warehouse.getOrElse(label))(server => warehouse.fold(server)(w => s"$server --warehouse $w"))
    kind.fold(located)(name => s"$located --type $name")

  def updated(key: String, value: String): CatalogRef = CatalogRef(properties.updated(key, value))

object CatalogRef:
  val Type = "type"
  val Uri = "uri"
  val Warehouse = "warehouse"

  def apply(pairs: (String, String)*): CatalogRef = CatalogRef(pairs.toMap)

  /** A location as typed on the command line: a URL names a server, anything else a warehouse.
    *
    * `warehouse` is then the name of a warehouse on that server. For a directory it says nothing
    * the location does not, and is ignored.
    */
  def at(location: String, warehouse: Option[String] = None): CatalogRef =
    if location.startsWith("http://") || location.startsWith("https://") then
      CatalogRef(Map(Uri -> location) ++ warehouse.map(Warehouse -> _))
    else CatalogRef(Warehouse -> location)

/** A namespace: a path of levels, from the catalog's root.
  *
  * Levels, not a dotted string: a level may itself hold a dot — Iceberg's REST protocol joins
  * levels with the byte `0x1F`, not a dot — and catalogs differ in how deep they go: Hive and Glue
  * one level, Unity two, Iceberg any number, a table by path none.
  */
final case class Namespace(levels: List[String]):
  def isRoot: Boolean = levels.isEmpty

  /** The last level: what the namespace is called inside its parent. */
  def name: String = levels.lastOption.getOrElse("")

  def child(level: String): Namespace = Namespace(levels :+ level)

  /** As a person types it: levels joined with dots. */
  override def toString: String = levels.mkString(".")

object Namespace:
  val root: Namespace = Namespace(Nil)

  def of(levels: String*): Namespace = Namespace(levels.toList)

  /** `prod.events` as typed: one level per dot. A level holding a dot cannot be typed this way. */
  def parse(text: String): Namespace = Namespace(text.split('.').toList.filter(_.nonEmpty))

/** A table's name in its catalog: the namespace it sits in, and its own name there. */
final case class TableName(namespace: Namespace, name: String):
  /** As a person types it: `prod.events.clicks`. */
  override def toString: String = (namespace.levels :+ name).mkString(".")

object TableName:
  /** `prod.events.clicks` as typed: the last part is the table, the rest its namespace. A
    * trailing dot leaves the name empty, which the command line rejects.
    */
  def parse(text: String): TableName =
    val parts = text.split("\\.", -1).toList
    TableName(Namespace(parts.init.filter(_.nonEmpty)), parts.last)

/** One entry of a listing: something that lives in a catalog, named in full.
  *
  * Declared namespace-first, so sorting by `ordinal` groups namespaces above tables. Views,
  * volumes and the like become cases here when a catalog that has them arrives.
  */
enum CatalogEntry:
  case NamespaceEntry(namespace: Namespace)
  case TableEntry(table: TableName)

  /** In full, as it would be typed into another command. */
  def fullName: String = this match
    case NamespaceEntry(namespace) => namespace.toString
    case TableEntry(table) => table.toString

  def kind: String = this match
    case NamespaceEntry(_) => "namespace"
    case TableEntry(_) => "table"

/** A kind of catalog — a directory of tables, a REST server, … — and the factory for a
  * connection to one. JDBC's shape: a driver accepts a URL and connects to it.
  */
trait CatalogConnector:
  /** As `type` names it: `rest`, `hadoop`. */
  def name: String

  /** Whether a reference with no `type` is this connector's to take: by its `uri` or `warehouse`. */
  def accepts(ref: CatalogRef): Boolean

  def connect(ref: CatalogRef): CatalogConnection

/** A catalog, connected to. It lists, it resolves a name to a [[TableRef]], and it owns its
  * connection, which closing it releases.
  */
trait CatalogConnection extends AutoCloseable:
  def ref: CatalogRef
  def list(namespace: Namespace): List[CatalogEntry]
  def resolve(table: TableName): TableRef

/** How a client gets into a catalog: the connection properties its library expects. */
trait CatalogAuth:
  def properties: Map[String, String]

/** How a client asks a catalog to let it at a table's files: the properties that ask.
  *
  * Iceberg's REST protocol calls this access delegation (`X-Iceberg-Access-Delegation`): the
  * catalog vends short-lived keys with each table, or signs each storage request itself. A
  * catalog that delegates nothing, or a client with keys of its own, needs none.
  */
trait AccessDelegation:
  def properties: Map[String, String]
