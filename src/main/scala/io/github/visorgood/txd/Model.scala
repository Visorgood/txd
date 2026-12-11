// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import org.apache.iceberg.{PartitionSpec, Schema, SortOrder}

/** Which catalog to open, as named on the command line.
  *
  * One location covers both kinds: a directory holds a Hadoop warehouse, an `http(s)` URI is a
  * REST endpoint. A REST catalog holds several warehouses and so needs one named; a Hadoop
  * warehouse *is* the location, so there is nothing further to name.
  */
final case class CatalogRef(
    location: String,
    warehouse: Option[String],
    storage: StorageAccess = StorageAccess.VendedCredentials
):

  def kind: CatalogKind =
    if location.startsWith("http://") || location.startsWith("https://") then CatalogKind.Rest
    else CatalogKind.Hadoop

  /** What names the warehouse: the location itself for a path, the flag for a REST catalog.
    *
    * A REST catalog holds many warehouses and names one; a Hadoop warehouse is the location.
    */
  def warehouseName: String = warehouse.getOrElse(location)

  /** This reference as it would be typed again, so an error can suggest a command that works. */
  def asArguments: String = warehouse.fold(location)(name => s"$location --warehouse $name")

enum CatalogKind:
  case Hadoop, Rest

/** How the client gets at a table's files once the catalog has said where they are.
  *
  * A catalog serves metadata; manifests and data files are read by the client, straight from
  * object storage, with credentials from somewhere. The REST spec lets the client ask the catalog
  * to arrange that, through the `X-Iceberg-Access-Delegation` header, in one of two ways — or the
  * client brings keys of its own. Three strategies, then, of which one is built:
  *
  *   - `vended-credentials`: the catalog hands out short-lived keys scoped to the table, with
  *     each `loadTable`;
  *   - `remote-signing`: the catalog signs every storage request, and its keys never leave it;
  *   - client-managed: keys from the client's own environment, nothing delegated.
  *
  * Each becomes a set of catalog properties in `Iceberg`, which is the only place that needs to
  * know what Iceberg calls them. A local warehouse needs none of this; the strategy applies to
  * REST catalogs only.
  */
enum StorageAccess:
  case VendedCredentials

/** One row of `ls`: something that lives in a catalog, named in full.
  *
  * Iceberg has no noun for "a namespace or a table" — it lists them through separate calls — so
  * this is ours. Full names mean every row can be pasted straight into another command.
  */
final case class CatalogEntry(name: String, kind: CatalogEntry.Kind)

object CatalogEntry:
  /** Declared namespace-first so sorting groups namespaces above tables. */
  enum Kind:
    case Namespace, Table

/** One snapshot in a table's history (R4), with what that commit changed.
  *
  * The counts here are per-commit deltas from the snapshot summary, not the running totals of
  * [[CurrentSnapshot]] — a snapshot records both, and confusing them is easy.
  */
final case class SnapshotRow(
    id: Long,
    parentId: Option[Long],
    sequenceNumber: Long,
    timestampMs: Long,
    operation: String,
    addedFiles: Option[Long],
    removedFiles: Option[Long],
    addedRecords: Option[Long],
    removedRecords: Option[Long],
    deletes: DeleteChanges,
    engine: Option[String],
    refs: List[String]
)

/** How much a commit changed one summary counter.
  *
  * Both sides are optional because a summary carries only the keys its writer set, and Iceberg's
  * own writer leaves a key out rather than writing a zero.
  */
final case class Change(added: Option[Long], removed: Option[Long])

object Change:
  val none: Change = Change(None, None)

/** What a commit did to delete files and to deleted rows (R4), kind by kind.
  *
  * The kinds are never added together. A position delete removes one row; an equality delete is
  * one predicate that may match any number of rows, so a sum of the two counts nothing.
  *
  * A deletion vector is Iceberg's v3 encoding of position deletes. The summary counts DVs apart
  * from position-delete *files* — `added-dvs` against `added-position-delete-files` — but the
  * rows a DV deletes are in `added-position-deletes` like any others. The fields follow that
  * split rather than redrawing it.
  */
final case class DeleteChanges(
    /** Every kind of delete file at once: what a writer that sets no per-kind keys still sets. */
    deleteFiles: Change,
    deletionVectors: Change,
    positionDeleteFiles: Change,
    equalityDeleteFiles: Change,
    /** Rows, including the rows deleted through deletion vectors. */
    positionDeletes: Change,
    /** Predicates, not rows. */
    equalityDeletes: Change
)

object DeleteChanges:
  val none: DeleteChanges = DeleteChanges(Change.none, Change.none, Change.none, Change.none, Change.none, Change.none)

/** A branch or a tag (R5), with the retention it declares for itself.
  *
  * Every retention field is optional because a ref need not set one: when it does not, the
  * table's own `history.expire.*` property applies instead.
  */
final case class RefRow(
    name: String,
    kind: RefRow.Kind,
    snapshotId: Long,
    minSnapshotsToKeep: Option[Int],
    maxSnapshotAgeMs: Option[Long],
    maxRefAgeMs: Option[Long]
)

object RefRow:
  /** Branch-first so sorting groups branches above tags. */
  enum Kind:
    case Branch, Tag

/** The snapshot a table currently points at, with the running totals Iceberg keeps in its
  * summary. The totals are optional because a summary is only as complete as its writer made it.
  *
  * `records` counts the rows in data files, deleted or not. Under merge-on-read the rows a delete
  * removed are counted again in `positionDeletes`, which is why the two are shown side by side
  * and never subtracted: in a v2 table two position-delete files may delete the same row, so the
  * difference would undercount.
  */
final case class CurrentSnapshot(
    id: Long,
    timestampMs: Long,
    operation: String,
    dataFiles: Option[Long],
    deleteFiles: Option[Long],
    records: Option[Long],
    positionDeletes: Option[Long],
    equalityDeletes: Option[Long],
    sizeInBytes: Option[Long]
)

/** The physical shape of a table (R3).
  *
  * Every field here comes out of `metadata.json`: Iceberg maintains the file and byte totals in
  * each snapshot summary, so no manifest is read to produce this.
  */
final case class TableLayout(
    formatVersion: Int,
    location: String,
    uuid: String,
    lastUpdatedMs: Long,
    snapshotCount: Int,
    refs: List[String],
    /** The row id the next commit will start from. Row lineage exists from format v3 on. */
    nextRowId: Option[Long],
    current: Option[CurrentSnapshot]
)

/** The logical shape of a table (R2), with its physical shape attached (R3).
  *
  * Iceberg's own `Schema`, `PartitionSpec` and `SortOrder` are carried as-is: we only read
  * fields off them, so mirroring them in Scala would duplicate the spec for no gain.
  */
final case class TableDescription(
    name: String,
    layout: TableLayout,
    schema: Schema,
    spec: PartitionSpec,
    sortOrder: SortOrder,
    properties: Map[String, String]
)

/** What a content file holds (R6).
  *
  * Iceberg's own `FileContent` has three values; a deletion vector is one of them —
  * `POSITION_DELETES` — stored in Puffin rather than in a data file format. It is a case of its
  * own here because everything about it differs: it targets one data file, it is a blob inside
  * a larger file, and the snapshot summary counts it apart (`added-dvs`).
  */
enum Content:
  case Data, PositionDeletes, DeletionVector, EqualityDeletes

  def isDelete: Boolean = this != Data

  /** As the snapshot history tags them: `dv`, `pos`, `eq`. */
  def tag: String = this match
    case Data => "data"
    case PositionDeletes => "pos"
    case DeletionVector => "dv"
    case EqualityDeletes => "eq"

  def label: String = this match
    case Data => "data"
    case PositionDeletes => "position deletes"
    case DeletionVector => "deletion vector"
    case EqualityDeletes => "equality deletes"

/** Which partition a content file belongs to.
  *
  * The spec is part of the key. After partition evolution a table holds files under several
  * specs at once, and the same tuple under two specs is two partitions, not one. The path is
  * Iceberg's `PartitionSpec.partitionToPath` — escaped, so two tuples never share one — and is
  * empty for an unpartitioned spec.
  */
final case class PartitionKey(specId: Int, path: String):
  def isUnpartitioned: Boolean = path.isEmpty

/** One field of a partition tuple: `event_ts_day` from `day(event_ts)` is `2026-09-06`. */
final case class PartitionValue(field: String, transform: String, source: String, value: String)

/** Iceberg's metrics for one column of one file, as its manifest entry keeps them.
  *
  * Every metric is optional: the table's metrics mode decides which were written — `none`,
  * `counts`, `truncate(16)` (the default, which also shortens string bounds) or `full`. The
  * bounds are rendered by Iceberg itself, so a timestamp reads as a timestamp.
  */
final case class ColumnMetrics(
    fieldId: Int,
    /** The column's name now. A column dropped since the file was written keeps its old name. */
    name: String,
    typeName: String,
    dropped: Boolean,
    columnSize: Option[Long],
    valueCount: Option[Long],
    nullValueCount: Option[Long],
    nanValueCount: Option[Long],
    lowerBound: Option[String],
    upperBound: Option[String]
)

/** A live content file of the current snapshot (R6): one row of Iceberg's `files` metadata
  * table, with the field names of that table's columns.
  */
final case class FileRow(
    content: Content,
    path: String,
    /** A name, not a closed set: Iceberg's file formats are pluggable since 1.11. */
    format: String,
    partition: PartitionKey,
    partitionValues: List[PartitionValue],
    recordCount: Long,
    fileSizeInBytes: Long,
    columns: List[ColumnMetrics],
    /** `key_metadata` is set: the file is encrypted. */
    encrypted: Boolean,
    splitOffsets: List[Long],
    equalityIds: List[Int],
    sortOrderId: Option[Int],
    dataSequenceNumber: Option[Long],
    fileSequenceNumber: Option[Long],
    /** v3 row lineage: the id of the file's first row. */
    firstRowId: Option[Long],
    /** A deletion vector names the one data file it deletes from; so may a position-delete file. */
    referencedDataFile: Option[String],
    contentOffset: Option[Long],
    contentSizeInBytes: Option[Long]
):
  def name: String = path.substring(path.lastIndexOf('/') + 1)

/** A partition (R7): what the live files that share one tuple under one spec add up to.
  *
  * Partitions are not stored anywhere in Iceberg — this is the grouping its `partitions`
  * metadata table performs, done over [[TableFiles]] instead of a second scan. Deletion vectors
  * are counted apart from position-delete files, as the snapshot summary counts them.
  */
final case class PartitionSummary(
    key: PartitionKey,
    values: List[PartitionValue],
    dataFiles: Int,
    recordCount: Long,
    dataSizeInBytes: Long,
    positionDeleteFiles: Int,
    deletionVectors: Int,
    equalityDeleteFiles: Int,
    /** Rows deleted by position, through files and deletion vectors alike. */
    positionDeletes: Long,
    /** Predicates, not rows: the records of the equality-delete files. */
    equalityDeletes: Long
)

/** Every live content file of the current snapshot, read once per table (R6, R7).
  *
  * Data files come from scan planning, which also says which delete files apply to each — the
  * answer to "what does a reader of this file have to merge". Delete files come from the delete
  * manifests directly, so a delete file that no longer applies to anything is still listed.
  */
final case class TableFiles(
    snapshotId: Option[Long],
    /** Every spec the table has had, by id: `day(event_ts), identity(country)`. */
    specs: Map[Int, String],
    files: Vector[FileRow],
    /** Data file path → the delete files a reader merges into it, as planning matched them. */
    deletesOf: Map[String, List[String]]
):

  lazy val byPath: Map[String, FileRow] = files.map(file => file.path -> file).toMap

  /** Data files first, then delete files, each by path: the order the tree lists them in. */
  lazy val byPartition: Map[PartitionKey, Vector[FileRow]] =
    files.groupBy(_.partition).view.mapValues(_.sortBy(file => (file.content.isDelete, file.path))).toMap

  /** Delete file path → the data files it applies to: [[deletesOf]] turned around. */
  lazy val appliesTo: Map[String, List[String]] =
    deletesOf.toList
      .flatMap((data, deletes) => deletes.map(_ -> data))
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.sorted)
      .toMap

  /** One per partition with live files, by spec and then by path. */
  lazy val partitions: List[PartitionSummary] =
    byPartition.toList
      .sortBy((key, _) => (key.specId, key.path))
      .map { (key, files) =>
        def of(content: Content) = files.filter(_.content == content)
        val data = of(Content.Data)
        val positional = of(Content.PositionDeletes) ++ of(Content.DeletionVector)
        PartitionSummary(
          key = key,
          values = files.head.partitionValues,
          dataFiles = data.size,
          recordCount = data.map(_.recordCount).sum,
          dataSizeInBytes = data.map(_.fileSizeInBytes).sum,
          positionDeleteFiles = of(Content.PositionDeletes).size,
          deletionVectors = of(Content.DeletionVector).size,
          equalityDeleteFiles = of(Content.EqualityDeletes).size,
          positionDeletes = positional.map(_.recordCount).sum,
          equalityDeletes = of(Content.EqualityDeletes).map(_.recordCount).sum
        )
      }

  /** More than one spec has live files, so a partition's path alone does not say which. */
  def isEvolved: Boolean = files.map(_.partition.specId).distinct.size > 1
