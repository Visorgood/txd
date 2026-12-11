// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import java.io.InputStream

/** The seams of the tool, one trait per axis (docs/architecture.md).
  *
  * Every axis is a strategy with one implementation per case, made by a factory method and
  * looked up in the [[Registry]] that `app` builds. Nothing here knows a format, a catalog or a
  * store by name: this module depends on no library that does.
  */
object Txd:
  /** The binary's name. Used for the usage text and for the commands suggested in errors. */
  val ProgramName = "txd"

// ---------------------------------------------------------------- catalog axis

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

/** A kind of catalog — a directory of tables, a REST server, … — and the factory for one. */
trait CatalogConnector:
  def name: String
  def accepts(ref: CatalogRef): Boolean
  def open(ref: CatalogRef): OpenCatalog

/** A catalog, opened. It lists, it resolves a name to a [[TableHandle]], and it owns its connection. */
trait OpenCatalog extends AutoCloseable:
  def ref: CatalogRef
  def list(namespace: Option[String]): List[CatalogEntry]
  def resolve(table: String): TableHandle

/** How a client is let into a catalog: the connection properties its library expects. */
trait CatalogAuth:
  def properties: Map[String, String]

// ---------------------------------------------------------------- table format axis

/** A table, found: its name, which format it is in, and where.
  *
  * Implementations carry whatever their format needs to open it without asking again — a loaded
  * table, a metadata location. The format that made a handle is the one that opens it.
  */
trait TableHandle:
  def name: String
  def format: String
  def location: String

/** A table format — Iceberg, later Delta and Hudi — and the factory for its tables. */
trait TableFormat:
  /** As handles name it: `iceberg`. */
  def name: String
  def open(handle: TableHandle, session: Session): OpenTable

/** A table, opened in its format's own terms. The rest of the tool reaches it through `root`. */
trait OpenTable:
  def handle: TableHandle
  def root: Node

// ---------------------------------------------------------------- file format axis

/** A file format — Parquet, later ORC, Avro, Puffin — and the factory for its files.
  *
  * `open` only describes the file; nothing is read until the explorer asks for one of the
  * file's loads. So an open file is a value, equal to any other opened with the same arguments,
  * which is what lets the tree find it again from one frame to the next.
  */
trait FileFormat:
  /** As table formats name it: `parquet`. */
  def name: String
  def open(storage: Storage, path: String, hints: FileHints, session: Session): OpenFile

/** A file, opened: the parts below it in the tree, and the tabs it adds to the file's panel. */
trait OpenFile:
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

// ---------------------------------------------------------------- storage axis

/** Bytes, wherever they are: the one interface every other axis reads through.
  *
  * Kept small on purpose — what a footer, a log or a manifest reader needs, and no more. Each
  * library's own I/O interface is an adapter over this one.
  */
trait Storage:
  def length(path: String): Long
  def open(path: String): SeekableInput
  def list(prefix: String): List[StoredFile]

/** A stream that can be repositioned: what every columnar reader needs to reach a footer. */
abstract class SeekableInput extends InputStream:
  def position: Long
  def seek(position: Long): Unit

final case class StoredFile(path: String, size: Long)

/** A kind of store, chosen by a location's scheme, and the factory for a [[Storage]] over it. */
trait StorageProvider:
  def schemes: Set[String]
  def open(access: StorageAccess): Storage

/** How a client is let at a table's files: the connection properties that arrange it. */
trait StorageAccess:
  def properties: Map[String, String]

// ---------------------------------------------------------------- wiring

/** Every implementation this build includes, by axis: what the composition root in `app` builds.
  *
  * A value, passed down like any other. Nothing is discovered at runtime, so adding an
  * implementation is a line in `app` and nothing else.
  */
final case class Registry(
    connectors: List[CatalogConnector],
    tableFormats: List[TableFormat],
    fileFormats: List[FileFormat],
    storages: List[StorageProvider],
    failures: List[FailureTranslation]
):
  def connectorFor(ref: CatalogRef): Option[CatalogConnector] = connectors.find(_.accepts(ref))
  def tableFormat(name: String): Option[TableFormat] = tableFormats.find(_.name == name)
  def fileFormat(name: String): Option[FileFormat] = fileFormats.find(_.name == name)

  /** Opens the catalog `ref` names, with the first connector that accepts it. */
  def open(ref: CatalogRef): OpenCatalog =
    connectorFor(ref).getOrElse(throw IllegalArgumentException(s"no connector for ${ref.location}")).open(ref)

/** One opened catalog and the registry it was opened with: the context every load reads through.
  *
  * A class, not a case class: two sessions are the same only if they are the same object, which
  * is what lets loads and nodes hold one and still be compared as keys.
  */
final class Session(val catalog: OpenCatalog, val registry: Registry):

  def ref: CatalogRef = catalog.ref

  /** Resolves a name and opens it with the format its handle names. */
  def open(table: String): OpenTable =
    val handle = catalog.resolve(table)
    val format = registry
      .tableFormat(handle.format)
      .getOrElse(throw IllegalStateException(s"no table format ${handle.format} in this build"))
    format.open(handle, this)

  /** What went wrong, in the words the CLI would use for the same failure. */
  def failure(error: Throwable, subject: String): List[String] =
    Render.failure.lines(Failure.from(error, FailureContext(subject, ref), registry.failures))
