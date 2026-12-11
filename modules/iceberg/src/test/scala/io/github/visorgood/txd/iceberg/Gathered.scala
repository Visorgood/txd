// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.Loadable
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.{Catalog, TableIdentifier}

/** A whole table's files, read the way `explore` reads them — the index, then each partition's
  * files, then the metrics of each manifest's files — and gathered, for a test to look at all of
  * them at once. What the tool itself never holds (decision 6).
  */
final case class Gathered(
    index: PartitionIndex,
    partitions: Map[PartitionKey, PartitionFiles],
    metrics: Map[String, List[ColumnMetrics]]
):

  /** Every file, with its metrics, by partition and then as each partition lists them. */
  lazy val files: Vector[FileRow] =
    index.partitions
      .flatMap(p => partitions(p.key).files)
      .map(row => row.copy(columns = metrics.getOrElse(row.path, Nil)))

  def named(name: String): FileRow =
    files
      .find(_.name == name)
      .getOrElse(throw java.util.NoSuchElementException(s"no $name in ${files.map(_.name).mkString(", ")}"))

  def partitionOf(path: String): PartitionFiles = partitions.values.find(_.byPath.contains(path)).get

  /** A file's panel, as the tree shows it once its metrics are in. */
  def fileTabs(path: String, formatTabs: List[io.github.visorgood.txd.Tab] = Nil): List[io.github.visorgood.txd.Tab] =
    val partition = partitionOf(path)
    IcebergPanels.file(
      index,
      partition,
      partition.byPath(path),
      Some(Loadable.Loaded(metrics.getOrElse(path, Nil))),
      formatTabs
    )

  def snapshotId: Option[Long] = index.snapshotId
  def specs: Map[Int, String] = index.specs
  def deletesOf: Map[String, List[String]] = index.deletesOf
  def appliesTo: Map[String, List[String]] = index.appliesTo
  def isEvolved: Boolean = index.isEvolved

object Gathered:

  def of(catalog: Catalog, id: TableIdentifier): Gathered = of(catalog.loadTable(id))

  def of(table: Table): Gathered =
    val index = Iceberg.partitions(table)
    val partitions = index.partitions.map(p => p.key -> Iceberg.partitionFiles(table, p.key, p.tuple)).toMap
    val metrics = for
      summary <- index.partitions
      file <- partitions(summary.key).files
    yield file.path -> Iceberg.fileMetrics(table, file.manifest.get, summary.key, summary.tuple, file.path)
    Gathered(index, partitions, metrics.toMap)
