// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{CatalogEntry, CatalogRef, TableName}
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.catalog.{Catalog, Namespace, SupportsNamespaces, TableIdentifier}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.rest.RESTCatalog

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*

/** Iceberg's own client: a catalog built, and listed (R1).
  *
  * The reads of a table are elsewhere, one object each, over the table a catalog loaded:
  * [[MetadataReads]], [[ManifestReads]], [[PartitionReads]], [[StorageReads]], [[PuffinReads]];
  * [[Decode]] turns Iceberg's values into the model's. Functions here take the narrowest
  * interface they use, so the Hadoop and REST catalogs share everything — only the two
  * constructors differ, and which one runs is the connector's choice (`Catalogs.scala`).
  */
object Iceberg:

  /** What both catalog kinds are: the intersection every read below is written against. */
  type Client = Catalog & SupportsNamespaces & AutoCloseable

  /** Opens `ref` with the default connectors: for fixtures and tests, which need no strategy. */
  def open(ref: CatalogRef): Client = IcebergConnector.default(ref).client(ref)

  /** No Hadoop `Configuration` here: everything the read commands need from a REST catalog
    * comes over HTTP. `loadTable` carries the table's metadata inline in the response, so
    * `describe`, `snapshots` and `refs` never open `metadata.json`, let alone a manifest.
    *
    * Files and footers do read storage. Each table gets its own FileIO, built from the catalog's
    * properties plus the `config` the catalog sent with that table — where vended keys arrive.
    * That FileIO is `ResolvingFileIO` unless the catalog names another, and it picks by scheme
    * when the first file is read: `S3FileIO` from iceberg-aws for `s3://`.
    *
    * `properties` are Iceberg's own catalog properties — `uri`, `warehouse`, `token`, `header.*`
    * — as the reference carries them, with whatever the connector's strategies add.
    */
  def rest(properties: Map[String, String]): RESTCatalog =
    val catalog = new RESTCatalog()
    catalog.initialize("rest", properties.asJava)
    catalog

  def hadoop(properties: Map[String, String]): HadoopCatalog =
    val warehouse = properties.getOrElse(CatalogRef.Warehouse, "")
    // Checked here rather than left to surface from a listing: Iceberg reports a missing
    // directory as "Namespace does not exist: " with an empty name, which names nothing.
    if !warehouse.contains("://") && !Files.isDirectory(Path.of(warehouse)) then throw WarehouseMissing(warehouse)
    val catalog = new HadoopCatalog()
    catalog.setConf(new Configuration())
    catalog.initialize("local", properties.asJava)
    catalog

  /** The tool's namespace as Iceberg's: level for level, nothing split or joined. */
  def namespace(namespace: io.github.visorgood.txd.Namespace): Namespace = Namespace.of(namespace.levels*)

  def identifier(table: TableName): TableIdentifier = TableIdentifier.of(namespace(table.namespace), table.name)

  private def nameOf(id: TableIdentifier): TableName =
    TableName(io.github.visorgood.txd.Namespace(id.namespace.levels.toList), id.name)

  // ---------------------------------------------------------------- R1: ls

  /** What sits directly inside `ns` — one level only, like `ls` itself.
    *
    * Sorted because the catalog returns filesystem order, so which rows `--limit` keeps would
    * otherwise vary between runs.
    */
  def list(catalog: Catalog & SupportsNamespaces, ns: Namespace): List[CatalogEntry] =
    val namespaces = catalog
      .listNamespaces(ns)
      .asScala
      .toList
      .map(child => CatalogEntry.NamespaceEntry(io.github.visorgood.txd.Namespace(child.levels.toList)))

    // Neither catalog has tables at the root. HadoopCatalog rejects listTables there — in its
    // layout a table lives inside a namespace directory — and the REST client refuses an empty
    // namespace before sending anything, since the spec has no route for one.
    val tables =
      if ns.isEmpty then Nil
      else
        catalog
          .listTables(ns)
          .asScala
          .toList
          .map(id => CatalogEntry.TableEntry(nameOf(id)))

    (namespaces ::: tables).sortBy(entry => (entry.ordinal, entry.fullName))
