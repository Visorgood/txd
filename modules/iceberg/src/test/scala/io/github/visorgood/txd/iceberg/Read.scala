// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.Storage
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.{Catalog, TableIdentifier}

import java.time.{Duration, Instant}

/** The reads, as a test asks for them: by a table, or by a catalog and a name. The tool asks by an
  * opened table's context, built once; a test builds one per call, which costs it nothing.
  */
object Read:
  def describe(catalog: Catalog, id: TableIdentifier): TableDescription =
    MetadataReads.describe(TableContext(catalog.loadTable(id)), id.toString)
  def snapshots(catalog: Catalog, id: TableIdentifier): List[SnapshotRow] = snapshots(catalog.loadTable(id))
  def snapshots(table: Table): List[SnapshotRow] = MetadataReads.snapshots(TableContext(table))
  def refs(catalog: Catalog, id: TableIdentifier): List[RefRow] =
    MetadataReads.refs(TableContext(catalog.loadTable(id)))
  def history(table: Table): MetadataHistory = MetadataReads.history(TableContext(table))

  def manifests(table: Table): Option[ManifestList] = ManifestReads.current(TableContext(table))
  def snapshot(table: Table, id: Long): SnapshotDetail = ManifestReads.snapshot(TableContext(table), id)
  def manifestEntries(table: Table, path: String): Vector[ManifestEntryRow] =
    ManifestReads.entries(TableContext(table), path)

  def partitions(table: Table): PartitionIndex = PartitionReads.partitions(TableContext(table))
  def partitionFiles(table: Table, key: PartitionKey): PartitionFiles = PartitionReads.files(TableContext(table), key)
  def fileMetrics(table: Table, manifest: String, key: PartitionKey, path: String): List[ColumnMetrics] =
    PartitionReads.metrics(TableContext(table), manifest, key, path)

  def storageReport(table: Table, storage: Storage, now: Instant, olderThan: Duration): StorageReport =
    StorageReads.report(TableContext(table), storage, now, olderThan)
