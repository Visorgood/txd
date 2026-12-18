// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{SizeBands, SizeSketch, Threshold}
import org.apache.iceberg.actions.{BinPackRewriteFilePlanner, SizeBasedFileRewritePlanner}
import org.apache.iceberg.expressions.{Expressions, ManifestEvaluator}
import org.apache.iceberg.types.{Comparators, Conversions, Type, TypeUtil}
import org.apache.iceberg.util.{BinPacking, ContentFileUtil, PropertyUtil}
import org.apache.iceberg.{
  BaseTable,
  FileContent,
  FileScanTask,
  ManifestContent,
  ManifestFile,
  MetricsConfig,
  MetricsModes,
  RowLevelOperationMode,
  StaticTableOperations,
  TableProperties
}

import java.nio.ByteBuffer
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** A table's health (R17): what it declares, what its metadata and manifest list say, and the
  * counter the planning pass of [[PartitionReads.partitions]] adds every live data file to.
  *
  * Iceberg's numbers are read from Iceberg's constants – `TableProperties`, and the defaults of
  * the planner `rewrite_data_files` runs – never written out here, so that a check moves when
  * Iceberg moves them. I/O: the manifest list, and the size of `metadata.json`.
  */
object HealthReads:

  /** A week, the stretch of history commits are summed over. */
  val Week: Long = 7L * 24 * 60 * 60 * 1000

  /** What the table declares, each with its source: a property it set, or Iceberg's default. */
  def thresholds(context: TableContext): HealthThresholds =
    val properties = context.table.properties
    def declared[A](key: String, default: A)(parse: String => A): Declared[A] =
      Option(properties.get(key)).flatMap(value => Try(parse(value.trim)).toOption) match
        case Some(value) => Declared(key, value, Threshold.Source.TableProperty)
        case None => Declared(key, default, Threshold.Source.Default("iceberg"))
    // A mode as Iceberg spells it; a value it does not know is the default, as for any other.
    def mode(key: String, default: String) = declared(key, default)(RowLevelOperationMode.fromName(_).modeName)
    val target =
      declared(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT)(
        _.toLong
      )
    HealthThresholds(
      target = target,
      openFileCost =
        declared(TableProperties.SPLIT_OPEN_FILE_COST, TableProperties.SPLIT_OPEN_FILE_COST_DEFAULT)(_.toLong),
      manifestTarget =
        declared(TableProperties.MANIFEST_TARGET_SIZE_BYTES, TableProperties.MANIFEST_TARGET_SIZE_BYTES_DEFAULT)(
          _.toLong
        ),
      manifestMinCountToMerge =
        declared(TableProperties.MANIFEST_MIN_MERGE_COUNT, TableProperties.MANIFEST_MIN_MERGE_COUNT_DEFAULT)(_.toInt),
      manifestMergeEnabled =
        declared(TableProperties.MANIFEST_MERGE_ENABLED, TableProperties.MANIFEST_MERGE_ENABLED_DEFAULT)(
          _.toBoolean
        ),
      deleteMode = mode(TableProperties.DELETE_MODE, TableProperties.DELETE_MODE_DEFAULT),
      updateMode = mode(TableProperties.UPDATE_MODE, TableProperties.UPDATE_MODE_DEFAULT),
      mergeMode = mode(TableProperties.MERGE_MODE, TableProperties.MERGE_MODE_DEFAULT),
      previousVersionsMax = declared(
        TableProperties.METADATA_PREVIOUS_VERSIONS_MAX,
        TableProperties.METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT
      )(_.toInt),
      maxSnapshotAgeMs =
        declared(TableProperties.MAX_SNAPSHOT_AGE_MS, TableProperties.MAX_SNAPSHOT_AGE_MS_DEFAULT)(_.toLong),
      minFileSize = (target.value * SizeBasedFileRewritePlanner.MIN_FILE_SIZE_DEFAULT_RATIO).toLong,
      maxFileSize = (target.value * SizeBasedFileRewritePlanner.MAX_FILE_SIZE_DEFAULT_RATIO).toLong,
      minRatio = SizeBasedFileRewritePlanner.MIN_FILE_SIZE_DEFAULT_RATIO,
      maxRatio = SizeBasedFileRewritePlanner.MAX_FILE_SIZE_DEFAULT_RATIO,
      minInputFiles = SizeBasedFileRewritePlanner.MIN_INPUT_FILES_DEFAULT,
      maxGroupBytes = SizeBasedFileRewritePlanner.MAX_FILE_GROUP_SIZE_BYTES_DEFAULT,
      deleteRatio = BinPackRewriteFilePlanner.DELETE_RATIO_THRESHOLD_DEFAULT
    )

  /** The live data files of a pass, counted: one file at a time, none kept (decision 6). Mutable,
    * for a million files; [[result]] is a value.
    */
  private[iceberg] final class LayoutCounter(thresholds: HealthThresholds):
    private val sizes = SizeBands.Counter(thresholds.edges)
    private val sketch = SizeSketch.Counter()
    private var withScopedDeletes = 0L
    private var withScopedDeletesBytes = 0L
    private val sortOrders = mutable.HashMap.empty[Option[Int], (Long, Long)]
    private val specs = mutable.HashMap.empty[Int, (Long, Long)]
    private var withDeletes = 0L
    private var withEqualityDeletes = 0L
    private var highDeleteRatio = 0L
    private var highDeleteRatioBytes = 0L

    def add(task: FileScanTask): Unit =
      val file = task.file
      val size = file.fileSizeInBytes
      sizes.add(size)
      sketch.add(size)
      val order = Option(file.sortOrderId).map(_.intValue)
      sortOrders.updateWith(order)(sum => Some(plus(sum, size))): Unit
      specs.updateWith(file.specId)(sum => Some(plus(sum, size))): Unit
      val deletes = task.deletes
      if !deletes.isEmpty then
        withDeletes += 1
        if deletes.asScala.exists(_.content == FileContent.EQUALITY_DELETES) then withEqualityDeletes += 1
        // As rewrite_data_files' planner counts them (BinPackRewriteFilePlanner.tooHighDeleteRatio):
        // only deletes scoped to one file say how many of its rows are gone.
        val known = deletes.asScala.filter(ContentFileUtil.isFileScoped).map(_.recordCount).sum
        val records = file.recordCount
        if records > 0 && known > 0 then
          val ratio = math.min(known, records).toDouble / records
          withScopedDeletes += 1
          withScopedDeletesBytes += size
          if ratio >= thresholds.deleteRatio then
            highDeleteRatio += 1
            highDeleteRatioBytes += size

    private def plus(sum: Option[(Long, Long)], size: Long): (Long, Long) =
      sum.fold((1L, size))((files, bytes) => (files + 1, bytes + size))

    def result: FileLayout = FileLayout(
      sizes = sizes.result,
      sketch = sketch.result,
      sortOrders = sortOrders.toMap,
      specs = specs.toMap,
      withDeletes = withDeletes,
      withEqualityDeletes = withEqualityDeletes,
      highDeleteRatio = highDeleteRatio,
      highDeleteRatioBytes = highDeleteRatioBytes,
      withScopedDeletes = withScopedDeletes,
      withScopedDeletesBytes = withScopedDeletesBytes
    )

  /** What `metadata.json`, the snapshots it keeps and the current manifest list say: the cheap
    * part of health. Reads the manifest list, and asks storage for `metadata.json`'s size.
    */
  def facts(context: TableContext, name: String, nowMs: Long): HealthFacts =
    val metadata = context.metadata
    val thresholds = HealthReads.thresholds(context)
    val (withBounds, leaves) = coverage(context)
    HealthFacts(
      description = MetadataReads.describe(context, name),
      thresholds = thresholds,
      nowMs = nowMs,
      history = history(context),
      expiry = expiry(context, name),
      metadataBytes = Option(metadata.metadataFileLocation).flatMap(location =>
        Try(context.io.newInputFile(location).getLength).toOption
      ),
      metadataLog = metadata.previousFiles.size,
      manifests = manifests(context, thresholds),
      columnsWithBounds = withBounds,
      columns = leaves,
      statisticsBehind = statisticsBehind(context)
    )

  private def history(context: TableContext): HistoryFacts =
    val snapshots = context.table.snapshots.asScala.toList
    val newest = snapshots.map(_.timestampMillis).maxOption
    val recent = newest.fold(Nil) { last =>
      snapshots
        .filter(_.timestampMillis > last - Week)
        .groupBy { snapshot =>
          val summary = snapshot.summary.asScala
          (
            summary.get("engine-name").map(n => summary.get("engine-version").fold(n)(v => s"$n $v")),
            snapshot.operation
          )
        }
        .toList
        .map { case ((engine, operation), commits) =>
          val added = commits.flatMap(_.summary.asScala.get("added-data-files").flatMap(_.toLongOption))
          val withSizes = commits.flatMap { commit =>
            val summary = commit.summary.asScala
            for
              files <- summary.get("added-data-files").flatMap(_.toLongOption)
              bytes <- summary.get("added-files-size").flatMap(_.toLongOption)
              if files > 0
            yield (files, bytes)
          }
          Commits(
            engine,
            operation,
            commits.size,
            Option.when(added.nonEmpty)(added.sorted.apply(added.size / 2)),
            Option.when(withSizes.nonEmpty)(withSizes.map(_._2).sum / withSizes.map(_._1).sum.max(1))
          )
        }
        .sortBy(commits => (-commits.count, commits.label))
    }
    val refs = context.table.refs.asScala.values.toList
    def engineOf(summary: collection.Map[String, String]) =
      summary.get("engine-name").map(n => summary.get("engine-version").fold(n)(v => s"$n $v"))
    val deleteWrites = snapshots
      .flatMap { snapshot =>
        val summary = snapshot.summary.asScala
        def added(key: String) = summary.get(key).flatMap(_.toLongOption).getOrElse(0L)
        Option.when(added("added-delete-files") > 0)(
          DeleteWrites(
            engineOf(summary),
            snapshot.operation,
            1,
            added("added-delete-files"),
            added("added-dvs"),
            added("added-position-delete-files"),
            added("added-equality-delete-files"),
            snapshot.timestampMillis
          )
        )
      }
      .groupBy(writes => (writes.engine, writes.operation))
      .values
      .toList
      .map(
        _.reduce((a, b) =>
          a.copy(
            commits = a.commits + b.commits,
            deleteFiles = a.deleteFiles + b.deleteFiles,
            dvs = a.dvs + b.dvs,
            positionFiles = a.positionFiles + b.positionFiles,
            equalityFiles = a.equalityFiles + b.equalityFiles,
            lastMs = math.max(a.lastMs, b.lastMs)
          )
        )
      )
      .sortBy(writes => (-writes.commits, writes.label))
    HistoryFacts(
      snapshots = snapshots.size,
      oldestMs = snapshots.map(_.timestampMillis).minOption,
      newestMs = newest,
      branches = refs.count(_.isBranch),
      tags = refs.count(_.isTag),
      recent = recent,
      lastReplaceMs = snapshots.filter(_.operation == "replace").map(_.timestampMillis).maxOption,
      deleteWrites = deleteWrites
    )

  /** What `expire_snapshots` would remove now: Iceberg's own `RemoveSnapshots`, over operations
    * that hold the metadata already read and cannot commit, applied and never committed.
    */
  private def expiry(context: TableContext, name: String): Expiry =
    val properties = context.table.properties
    if !PropertyUtil.propertyAsBoolean(properties, TableProperties.GC_ENABLED, TableProperties.GC_ENABLED_DEFAULT) then
      Expiry.Refuses("gc.enabled is false: expire_snapshots refuses to run")
    else
      val static = BaseTable(StaticTableOperations(context.metadata, context.io), name)
      val removed = static.expireSnapshots().apply().asScala.toList
      Expiry.Removes(removed.size, removed.map(_.timestampMillis).minOption)

  private def manifests(context: TableContext, thresholds: HealthThresholds): Option[ManifestFacts] =
    context.current.map { snapshot =>
      val all = snapshot.allManifests(context.io).asScala.toVector
      val data = all.filter(_.content == ManifestContent.DATA)
      val sizes = data.map(_.length).sorted
      ManifestFacts(
        dataManifests = data.size,
        deleteManifests = all.size - data.size,
        medianBytes = if sizes.isEmpty then 0L else sizes(sizes.size / 2),
        underTarget = data.count(_.length < thresholds.manifestTarget.value),
        merges = merges(data, thresholds.manifestTarget.value, thresholds.manifestMinCountToMerge.value),
        reach = reach(context, data)
      )
    }

  /** What a merging commit would merge of the data manifests as they are, by Iceberg's own packing
    * (`ManifestMergeManager.mergeGroup`): each spec's apart, in the manifest list's order, packed
    * from the end to the target with a lookback of one. A bin of one is kept as it is; the bin that
    * holds the list's first manifest – the newest – is merged once it holds `min-count-to-merge`;
    * any other bin is merged.
    *
    * Asked of the manifests as they are, not with the next commit's own in front: the question is
    * what the merge has not kept up with, not what the next commit happens to do.
    */
  private[iceberg] def merges(data: Vector[ManifestFile], target: Long, minCount: Int): List[ManifestMerge] =
    data.headOption.toList.flatMap { first =>
      data.groupBy(_.partitionSpecId.toInt).toList.sortBy(_._1).map { (spec, group) =>
        val bins = BinPacking
          .ListPacker[ManifestFile](target, 1, false)
          .packEnd(group.asJava, (manifest: ManifestFile) => java.lang.Long.valueOf(manifest.length))
          .asScala
          .map(_.asScala.toList)
          .toList
        val merged = bins.filter(bin => bin.size > 1 && !(bin.exists(_ eq first) && bin.size < minCount))
        ManifestMerge(spec, group.size, merged.map(_.size).sum, merged.size)
      }
    }

  /** The data manifests a filter on the newest value of the default spec's first field still
    * reads, by Iceberg's own pruning of manifests, against all of that spec's.
    */
  private def reach(context: TableContext, data: Vector[ManifestFile]): Option[ManifestReach] =
    val spec = context.table.spec
    if spec.isUnpartitioned then None
    else
      val field = spec.fields.get(0)
      val fieldType: Type = spec.partitionType.fields.get(0).`type`
      val ofSpec = data.filter(_.partitionSpecId == spec.specId)
      val uppers = ofSpec.flatMap(manifest =>
        Option(manifest.partitions).flatMap(_.asScala.headOption).flatMap(summary => Option(summary.upperBound))
      )
      val comparator = Comparators.forType(fieldType.asPrimitiveType).asInstanceOf[java.util.Comparator[Any]]
      val newest = uppers
        .map(buffer => Conversions.fromByteBuffer[Any](fieldType, buffer))
        .reduceOption((a, b) => if comparator.compare(a, b) >= 0 then a else b)
      newest.flatMap { value =>
        Try(ManifestEvaluator.forPartitionFilter(Expressions.equal[Any](field.name, value), spec, true)).toOption
          .map { evaluator =>
            val shown = uppers
              .find(buffer => comparator.compare(Conversions.fromByteBuffer[Any](fieldType, buffer), value) == 0)
              .fold(value.toString)(buffer => Decode.human(fieldType, ByteBuffer.wrap(bytes(buffer))))
            ManifestReach(s"${field.name}=$shown", ofSpec.count(evaluator.eval), ofSpec.size)
          }
      }

  private def bytes(buffer: ByteBuffer): Array[Byte] =
    val copy = buffer.duplicate
    val out = Array.ofDim[Byte](copy.remaining)
    copy.get(out)
    out

  /** Leaf columns whose bounds the table's metrics settings keep, as Iceberg's writers read them. */
  private def coverage(context: TableContext): (Int, Int) =
    val table = context.table
    val config = MetricsConfig.forTable(table)
    val leaves = TypeUtil.indexById(table.schema.asStruct).asScala.toList.filter(_._2.`type`.isPrimitiveType)
    val withBounds = leaves.count { (id, _) =>
      config.columnMode(id.intValue) match
        case _: MetricsModes.Truncate | _: MetricsModes.Full => true
        case _ => false
    }
    (withBounds, leaves.size)

  /** Commits since the newest snapshot with column statistics in `metadata.json`. */
  private def statisticsBehind(context: TableContext): Option[Int] =
    val table = context.table
    val sequences = table.snapshots.asScala.map(s => s.snapshotId -> s.sequenceNumber).toMap
    val withStatistics = table.statisticsFiles.asScala.toList.flatMap(file => sequences.get(file.snapshotId))
    withStatistics.maxOption.map { newest =>
      table.snapshots.asScala.count(_.sequenceNumber > newest)
    }
