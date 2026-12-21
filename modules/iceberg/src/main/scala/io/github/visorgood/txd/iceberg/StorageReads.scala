// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.Storage
import org.apache.iceberg.{BaseTable, ManifestContent, ManifestFiles, ReachableFileUtil, StaticTableOperations}

import java.time.{Duration, Instant}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** The table's location as storage lists it, against every file its metadata names (R16).
  *
  * An imperative shell round a pure core: the reads gather what is named and list the location;
  * [[StorageReport.compare]] does the rest, with no read.
  */
object StorageReads:

  /** Named: the current `metadata.json` and the earlier ones its log keeps, every snapshot's
    * manifest list and manifests, every file those manifests list, statistics files – what
    * Iceberg's own orphan-file action counts as reachable.
    */
  def report(context: TableContext, storage: Storage, now: Instant, olderThan: Duration): StorageReport =
    val location = context.table.location
    // Opened at an older metadata file, the table has moved on: the newest's files are named too,
    // or they would be taken for orphans that `remove_orphan_files` never removes.
    val newest = context.newerMetadata.map(path =>
      TableContext(BaseTable(StaticTableOperations(path, context.io), context.name), context.pool)
    )
    StorageReport.compare(
      location,
      named(context) ++ newest.toVector.flatMap(named),
      Option(ReachableFileUtil.versionHintLocation(context.table)),
      storage
        .list(location.stripSuffix("/") + "/")
        .map(info => StoredFile(info.path, info.size, info.modified.map(_.toEpochMilli))),
      now,
      olderThan,
      context.newerMetadata
    )

  /** Every file the metadata names, in the order it is named: the metadata first, the data last.
    * Every manifest list, then every manifest, is read in the worker pool: a table with a long
    * history has hundreds of each.
    */
  private def named(context: TableContext): Vector[NamedFile] =
    import NamedFile.Kind
    val table = context.table
    val metadata = context.metadata
    def all(kind: Kind)(paths: Iterable[String]) = paths.iterator.filter(_ != null).map(NamedFile(kind, _)).toVector
    val manifests = WorkerPool
      .traverse(context.pool)(table.snapshots.asScala.toVector)(_.allManifests(context.io).asScala.toVector)
      .flatten
      .distinctBy(_.path)
    val listed = WorkerPool.traverse(context.pool)(manifests) { manifest =>
      if manifest.content == ManifestContent.DELETES then
        Using.resource(
          ManifestFiles.readDeleteManifest(manifest, context.io, context.specs).select(ManifestReads.Light)
        )(_.asScala.toVector.map(file => NamedFile(Kind.Deletes, file.location)))
      else
        Using.resource(ManifestFiles.readPaths(manifest, context.io, context.specs))(
          _.asScala.toVector.map(NamedFile(Kind.Data, _))
        )
    }
    all(Kind.Metadata)(List(metadata.metadataFileLocation)) ++
      all(Kind.Metadata)(ReachableFileUtil.metadataFileLocations(table, false).asScala) ++
      all(Kind.ManifestList)(ReachableFileUtil.manifestListLocations(table).asScala) ++
      all(Kind.PartitionStatistics)(metadata.partitionStatisticsFiles.asScala.map(_.path)) ++
      all(Kind.Statistics)(ReachableFileUtil.statisticsFilesLocations(table).asScala) ++
      manifests.map(manifest => NamedFile(Kind.Manifest, manifest.path)) ++
      listed.flatten
