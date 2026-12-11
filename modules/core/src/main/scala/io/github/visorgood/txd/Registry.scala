// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

/** Every implementation this build includes, one list per axis: what the composition root in
  * `app` builds.
  *
  * Every axis is a strategy with one implementation per case, made by a factory method — a
  * connector connects to a [[CatalogConnection]], a table format opens a [[TableReader]], a file
  * format a [[File]], a provider a [[Storage]] — and looked up here. Nothing in `core` knows a format, a catalog or a
  * store by name: this module depends on no library that does.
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

  /** Connects to the catalog `ref` names, with the first connector that accepts it. */
  def connect(ref: CatalogRef): CatalogConnection =
    connectorFor(ref).getOrElse(throw IllegalArgumentException(s"no connector for ${ref.location}")).connect(ref)

/** One opened catalog and the registry it was opened with: the context every load reads through.
  *
  * A class, not a case class: two sessions are the same only if they are the same object, which
  * is what lets loads and nodes hold one and still be compared as keys.
  */
final class Session(val catalog: CatalogConnection, val registry: Registry):

  def ref: CatalogRef = catalog.ref

  /** Resolves a name and opens it with the format its reference names. */
  def open(table: String): TableReader =
    val tableRef = catalog.resolve(table)
    val format = registry
      .tableFormat(tableRef.format)
      .getOrElse(throw IllegalStateException(s"no table format ${tableRef.format} in this build"))
    format.open(tableRef, this)

  /** What went wrong, in the words the CLI would use for the same failure. */
  def failure(error: Throwable, subject: String): List[String] =
    Render.failure.lines(Failure.from(error, FailureContext(subject, ref), registry.failures))
