// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

/** No catalog at all: one table, found by its location (R13).
  *
  * For when a catalog is down, unreachable, or never was — all there is is a directory or a
  * bucket prefix. The location is a table's directory, or one of its metadata files; which format
  * the table is in, its formats say, each by the layout it knows. Nothing here knows one.
  *
  * Taken before a directory catalog would take the location as a warehouse: a directory is a
  * table when a format finds its metadata there, and a warehouse otherwise.
  */
final case class PathConnector(formats: List[TableFormat], storages: List[StorageProvider]) extends CatalogConnector:
  val name = "path"

  /** A metadata file; any location in an object store this build reads, where a directory
    * catalog cannot go; or a local directory a format finds its metadata in. Any other location —
    * `hdfs://`, `abfss://` — is a directory catalog's: Hadoop's file systems reach those.
    */
  def accepts(ref: CatalogRef): Boolean =
    ref.uri.isEmpty && ref.warehouse.exists { location =>
      val scheme = Storage.scheme(location)
      PathConnector.isMetadataFile(location) ||
      (scheme != "file" && storages.exists(_.schemes.contains(scheme))) ||
      (scheme == "file" && detected(ref, location).isDefined)
    }

  def connect(ref: CatalogRef): CatalogConnection =
    val location = PathConnector.absolute(ref.warehouse.getOrElse(ref.location))
    val root = PathConnector.root(location)
    if !storages.exists(_.schemes.contains(Storage.scheme(location))) then
      throw FailureException(
        Failure.Unsupported("storage for", s"${Storage.scheme(location)}://", storages.flatMap(_.schemes))
      )
    val format = detected(ref, location)
      .getOrElse(throw FailureException(Failure.NoTable(location, formats.map(_.name))))
    PathConnection(ref, TableName(Namespace.root, PathConnector.lastSegment(root)), format.name, location)

  /** The format that finds a table at the location, looked for through a store opened for the
    * purpose and closed after: the table, once opened, reads through its session's.
    */
  private def detected(ref: CatalogRef, location: String): Option[TableFormat] =
    storages
      .find(_.schemes.contains(Storage.scheme(location)))
      .flatMap(provider =>
        scala.util.Using.resource(provider.open(ref.properties))(storage => formats.find(_.detect(storage, location)))
      )

object PathConnector:
  /** A metadata file names one version of a table, so a reader opens exactly that version. */
  def isMetadataFile(location: String): Boolean =
    location.endsWith(".metadata.json") || location.endsWith(".metadata.json.gz")

  /** The table's directory: the location itself, or for a metadata file the directory above its
    * `metadata/`.
    */
  def root(location: String): String =
    if !isMetadataFile(location) then location.stripSuffix("/")
    else
      val dir = location.substring(0, location.lastIndexOf('/').max(0))
      if dir.endsWith("/metadata") then dir.stripSuffix("/metadata") else dir

  def lastSegment(location: String): String = location.stripSuffix("/").split('/').last

  /** A local path in full, so that `.` is named after the directory it is. */
  def absolute(location: String): String =
    if Storage.scheme(location) != "file" || location.startsWith("file:") then location
    else java.nio.file.Path.of(location).toAbsolutePath.normalize.toString

/** The one table at a location, under a root with no namespaces. */
final case class PathConnection(ref: CatalogRef, table: TableName, format: String, location: String)
    extends CatalogConnection:

  def list(namespace: Namespace): List[CatalogEntry] =
    if namespace.isRoot then List(CatalogEntry.TableEntry(table)) else Nil

  def resolve(name: TableName): TableRef =
    if name == table then LocatedTableRef(table, format, location)
    else throw FailureException(Failure.TableNotFound(name.toString, ref))

  def close(): Unit = ()
