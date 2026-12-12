// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import scala.jdk.CollectionConverters.*

/** Every implementation this build includes, one list per axis: what the composition root in
  * `app` builds.
  *
  * Every axis is a strategy with one implementation per case, made by a factory method — a
  * connector connects to a [[CatalogConnection]], a table format opens a [[TableReader]], a file
  * format a [[File]], a provider a [[Storage]] — and looked up here. Nothing in `core` knows a
  * format, a catalog or a store by name: this module depends on no library that does.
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

  /** The connector `type` names, or the first that takes a reference that names none. */
  def connectorFor(ref: CatalogRef): Option[CatalogConnector] =
    ref.kind.fold(connectors.find(_.accepts(ref)))(kind => connectors.find(_.name == kind))

  def tableFormat(name: String): Option[TableFormat] = tableFormats.find(_.name == name)
  def fileFormat(name: String): Option[FileFormat] = fileFormats.find(_.name == name)
  def storageFor(scheme: String): Option[StorageProvider] = storages.find(_.schemes.contains(scheme))

  /** Connects to the catalog `ref` names. */
  def connect(ref: CatalogRef): CatalogConnection =
    connectorFor(ref)
      .getOrElse(
        throw FailureException(
          Failure.Unsupported("catalog type", ref.kind.getOrElse(ref.location), connectors.map(_.name))
        )
      )
      .connect(ref)

/** One connected catalog and the registry it was connected with: the context every load reads
  * through.
  *
  * A class, not a case class: two sessions are the same only if they are the same object, which
  * is what lets loads and nodes hold one and still be compared as keys.
  *
  * It owns the stores it opens, and closes them when it is closed — not the catalog, which was
  * opened before it and is closed after.
  */
final class Session(val catalog: CatalogConnection, val registry: Registry) extends AutoCloseable:

  /** One store per provider and properties: a table opened again reads through the same client. */
  private val stores = java.util.concurrent.ConcurrentHashMap[(StorageProvider, Map[String, String]), Storage]()

  def ref: CatalogRef = catalog.ref

  /** Resolves a name and opens it with the format its reference names. */
  def open(table: TableName): TableReader =
    val tableRef = catalog.resolve(table)
    val format = registry
      .tableFormat(tableRef.format)
      .getOrElse(
        throw FailureException(Failure.Unsupported("table format", tableRef.format, registry.tableFormats.map(_.name)))
      )
    format.open(tableRef, this)

  /** A store for a location, by its scheme, opened with the catalog's properties and the ones
    * given — what the catalog vended for a table, its [[TableRef.properties]].
    *
    * For a format whose library has no I/O of its own: Delta Kernel, Hudi, Paimon, a file read on
    * its own. Iceberg brings its `FileIO`, already holding whatever its catalog vended.
    *
    * Opened once for each provider and properties, and kept until the session is closed.
    */
  def storage(location: String, properties: Map[String, String] = Map.empty): Storage =
    val scheme = Storage.scheme(location)
    val provider = registry
      .storageFor(scheme)
      .getOrElse(
        throw FailureException(Failure.Unsupported("storage for", s"$scheme://", registry.storages.flatMap(_.schemes)))
      )
    val merged = ref.properties ++ properties
    stores.computeIfAbsent((provider, merged), _ => provider.open(merged))

  /** Closes every store this session opened. */
  def close(): Unit =
    val opened = stores.values.asScala.toList
    stores.clear()
    opened.foreach(_.close())

  /** What went wrong, in the words the CLI would use for the same failure. */
  def failure(error: Throwable, subject: String): List[String] =
    Render.failure.lines(Failure.from(error, FailureContext(subject, ref), registry.failures))
