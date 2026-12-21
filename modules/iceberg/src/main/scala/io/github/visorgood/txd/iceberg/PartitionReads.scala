// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import org.apache.iceberg.expressions.{Expression, Expressions, ManifestEvaluator}
import org.apache.iceberg.util.PartitionSet
import org.apache.iceberg.{
  ContentFile,
  ManifestFile,
  ManifestFiles,
  ManifestReader,
  PartitionData,
  PartitionSpec,
  Snapshot
}

import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.{Try, Using}

/** A table's partitions, one partition's files, one file's metrics (R6, R7; decision 6): three
  * reads, never one, so no read holds the table's files with their metrics. I/O: each reads
  * manifests, in the table's worker pool where there are several.
  */
object PartitionReads:

  /** The current snapshot's partitions, summed up, with Iceberg's matching of deletes to data
    * files.
    *
    * Two reads, neither with column metrics. Scan planning yields each data file with the delete
    * files that apply to it, which is not worth re-deriving; it runs over the manifests in
    * Iceberg's worker pool. The delete manifests are then read on their own, because planning only
    * mentions a delete file that applies to something, and one that applies to nothing is exactly
    * what a reader of this table should see. Each file is added to its partition's totals and
    * dropped: the map of totals is mutable, for speed over a million files; each total is a value.
    */
  def partitions(context: TableContext): PartitionIndex =
    val table = context.table
    val specs = context.specs.asScala.toMap.map((specId, spec) => specId.intValue -> Decode.specText(context, spec))
    context.current match
      case None => PartitionIndex(None, specs, Vector.empty, Map.empty)
      case Some(snapshot) =>
        // A partition's values are spelled out once, from its first file; its totals grow.
        val sums = mutable.HashMap.empty[PartitionKey, (List[PartitionValue], PartitionTotals)]
        val thresholds = HealthReads.thresholds(context)
        val layout = HealthReads.LayoutCounter(thresholds)
        def add(file: ContentFile[?]): Unit =
          val spec = context.spec(file.specId)
          val key = Decode.key(spec, file.partition)
          val counted = Decode.totals(file)
          val size = file.fileSizeInBytes
          val totals =
            if counted.dataFiles == 1 && thresholds.isCandidate(size) then
              counted.copy(candidates = 1, candidateBytes = size)
            else counted
          sums.updateWith(key) {
            case Some((values, sum)) => Some(values -> (sum |+| totals))
            case None => Some(Decode.values(context, spec, file.partition) -> totals)
          }: Unit
        val deletesOf = Map.newBuilder[String, List[String]]
        Using.resource(table.newScan().planFiles()) { tasks =>
          tasks.forEach { task =>
            add(task.file)
            layout.add(task)
            if !task.deletes.isEmpty then deletesOf += task.file.location -> task.deletes.asScala.toList.map(Decode.ref)
          }
        }
        snapshot.deleteManifests(context.io).forEach { manifest =>
          Using.resource(
            ManifestFiles.readDeleteManifest(manifest, context.io, context.specs).select(ManifestReads.Light)
          )(
            _.forEach(file => add(file))
          )
        }
        PartitionIndex(
          snapshotId = Some(snapshot.snapshotId),
          specs = specs,
          partitions = sums.toVector
            .map { case (key, (values, totals)) => PartitionSummary(key, values, totals) }
            .sortBy(_.key)(using PartitionIndex.ByKey),
          deletesOf = deletesOf.result(),
          layout = Some(layout.result)
        )

  /** One partition's live files, data and deletes, without their column metrics.
    *
    * Only the manifests that can hold it are read: those written under its spec whose partition
    * bounds include its values – Iceberg's own pruning, the way a query with a filter on the
    * partition is planned. A table appended to in small batches has manifests that each span
    * every partition, and then none can be skipped; they are read in the worker pool. Each entry
    * is matched to the partition by its spec and values, so the pruning only decides how much is
    * read.
    */
  def files(context: TableContext, key: PartitionKey): PartitionFiles =
    val files = context.current.fold(Vector.empty[FileRow]) { snapshot =>
      val spec = context.spec(key.specId)
      WorkerPool
        .traverse(context.pool)(candidates(context, snapshot, spec, key.tuple)) { manifest =>
          Using.resource(reader(context, manifest, spec, key.tuple).select(ManifestReads.Light))(
            _.iterator.asScala.toVector.map(Decode.file(context, _, Some(manifest.path)))
          )
        }
        .flatten
    }
    PartitionFiles(key, files.sortBy(file => (file.content.isDelete, file.path)))

  /** One file's column metrics, from the manifest that lists it: read when it is selected.
    *
    * A manifest is Avro, read entry by entry; the read stops at the file and keeps nothing of
    * the entries before it. Kept per file, not per manifest: that would make the next file of
    * the same manifest free, but hold the metrics of every file it lists – tens of thousands, in
    * a partition of a hundred thousand files.
    */
  def metrics(context: TableContext, manifestPath: String, key: PartitionKey, ref: String): List[ColumnMetrics] =
    val spec = context.spec(key.specId)
    context.current
      .flatMap(_.allManifests(context.io).asScala.find(_.path == manifestPath))
      .flatMap { manifest =>
        Using.resource(reader(context, manifest, spec, key.tuple))(
          _.iterator.asScala.find(entry => Decode.ref(entry) == ref).map(Decode.metrics(context, _))
        )
      }
      .getOrElse(Nil)

  /** The current snapshot's manifests that can hold a partition: written under its spec, with
    * partition bounds that include its values. All of that spec's, if its values cannot be put
    * into a filter.
    */
  private def candidates(context: TableContext, snapshot: Snapshot, spec: PartitionSpec, tuple: PartitionTuple) =
    val ofSpec = snapshot.allManifests(context.io).asScala.toVector.filter(_.partitionSpecId == spec.specId)
    Try(ManifestEvaluator.forPartitionFilter(partitionFilter(spec, tuple), spec, true))
      .fold(_ => ofSpec, evaluator => ofSpec.filter(evaluator.eval))

  /** Each of the partition's fields equal to its value, or null. */
  private def partitionFilter(spec: PartitionSpec, tuple: PartitionTuple): Expression =
    spec.fields.asScala.toList.zip(tuple.values).foldLeft[Expression](Expressions.alwaysTrue()) {
      case (filter, (field, value)) =>
        Expressions.and(
          filter,
          if value == null then Expressions.isNull[Any](field.name) else Expressions.equal[Any](field.name, value)
        )
    }

  /** A manifest's live entries that are in the partition: matched by its values, as Iceberg matches. */
  private def reader(
      context: TableContext,
      manifest: ManifestFile,
      spec: PartitionSpec,
      tuple: PartitionTuple
  ): ManifestReader[? <: ContentFile[?]] =
    val partition = PartitionData(spec.partitionType)
    tuple.values.zipWithIndex.foreach((value, i) => partition.set(i, value))
    val only = PartitionSet.create(context.specs)
    val _ = only.add(spec.specId, partition)
    ManifestReads.open(context, manifest).filterPartitions(only)
