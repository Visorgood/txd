// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import org.apache.iceberg.{PartitionSpec, Schema, SortOrder}

import java.util.Locale

// Iceberg's own model (docs/architecture.md, decision 1): the values its reads produce, in its
// own vocabulary. Nothing outside this module sees them.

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
    current: Option[CurrentSnapshot],
    /** The highest sequence number assigned: v2 on, where every commit gets one. */
    lastSequenceNumber: Option[Long],
    /** The highest field id ever assigned, so a new column never reuses a dropped one's id. */
    lastColumnId: Int,
    /** The same for partition fields, which have ids of their own from 1000 on. */
    lastPartitionId: Int,
    /** v3 table encryption: the keys `metadata.json` keeps, by id, with the key that wraps each. */
    encryptionKeys: List[EncryptionKeyRow],
    /** The `metadata.json` this is read from: what a catalog points at, or a path chose (R13). */
    metadataFile: Option[String] = None
)

final case class EncryptionKeyRow(keyId: String, encryptedBy: Option[String])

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

/** Which partition a content file belongs to: a spec, and the tuple of values under it.
  *
  * The spec is part of the key. After partition evolution a table holds files under several
  * specs at once, and the same tuple under two specs is two partitions, not one.
  *
  * The tuple is the key, not Iceberg's partition path. The path is for reading: it spells a null
  * `null`, as it spells the string `"null"`, so two partitions would share one.
  */
final case class PartitionKey(specId: Int, tuple: PartitionTuple):
  def isUnpartitioned: Boolean = tuple.values.isEmpty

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
    contentSizeInBytes: Option[Long],
    /** The manifest that lists it: where its column metrics are read from when it is opened. */
    manifest: Option[String] = None
):
  def name: String = path.substring(path.lastIndexOf('/') + 1)

/** A partition's values as Iceberg stores them — days since 1970 for `day(event_ts)`, not
  * `2026-09-07` — in the order of its spec's fields, a null where the value is null. What tells
  * two partitions apart, and what Iceberg's own code is given to find a partition's files again;
  * [[PartitionValue]] is what is shown.
  */
final case class PartitionTuple(values: Vector[Any])

object PartitionTuple:
  val empty: PartitionTuple = PartitionTuple(Vector.empty)

/** A partition (R7): what the live files that share one tuple under one spec add up to.
  *
  * Partitions are not stored anywhere in Iceberg — this is the grouping its `partitions`
  * metadata table performs, done while planning, without keeping the files. Deletion vectors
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
):
  def deleteFiles: Int = positionDeleteFiles + deletionVectors + equalityDeleteFiles

  /** `country=US/event_ts_day=2026-09-07`, unescaped: for reading, not for telling apart. */
  def label: String =
    if key.isUnpartitioned then "unpartitioned" else values.map(value => s"${value.field}=${value.value}").mkString("/")

/** The current snapshot's partitions, each summed up, and nothing of its files but which deletes
  * apply to which data file (R7; decision 6).
  *
  * One pass of scan planning with no column metrics, summed as it goes: a table of a million
  * files is a few thousand summaries here, not a million rows. The pairs of data file and delete
  * files are Iceberg's own matching — by partition, sequence number and referenced file — kept
  * for the data files that have any. Delete files are counted from the delete manifests
  * directly, so one that no longer applies to anything is still counted.
  */
final case class PartitionIndex(
    snapshotId: Option[Long],
    /** Every spec the table has had, by id: `day(event_ts), identity(country)`. */
    specs: Map[Int, String],
    /** By spec, then by label. */
    partitions: Vector[PartitionSummary],
    /** Data file path → the delete files a reader merges into it, as planning matched them. */
    deletesOf: Map[String, List[String]]
):

  lazy val byKey: Map[PartitionKey, PartitionSummary] = partitions.map(p => p.key -> p).toMap

  /** Delete file path → the data files it applies to: [[deletesOf]] turned around. */
  lazy val appliesTo: Map[String, List[String]] =
    deletesOf.toList
      .flatMap((data, deletes) => deletes.map(_ -> data))
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.sorted)
      .toMap

  /** More than one spec has live files, so a partition's path alone does not say which. */
  lazy val isEvolved: Boolean = partitions.map(_.key.specId).distinct.size > 1

  /** The whole table, summed the way each partition is. */
  lazy val total: PartitionSummary =
    PartitionSummary(
      key = PartitionKey(-1, PartitionTuple.empty),
      values = Nil,
      dataFiles = partitions.map(_.dataFiles).sum,
      recordCount = partitions.map(_.recordCount).sum,
      dataSizeInBytes = partitions.map(_.dataSizeInBytes).sum,
      positionDeleteFiles = partitions.map(_.positionDeleteFiles).sum,
      deletionVectors = partitions.map(_.deletionVectors).sum,
      equalityDeleteFiles = partitions.map(_.equalityDeleteFiles).sum,
      positionDeletes = partitions.map(_.positionDeletes).sum,
      equalityDeletes = partitions.map(_.equalityDeletes).sum
    )

/** One partition's live files, read when it is opened: data files first, then delete files,
  * each by path. Without column metrics — those are read per manifest, for a file opened.
  */
final case class PartitionFiles(key: PartitionKey, files: Vector[FileRow]):
  lazy val byPath: Map[String, FileRow] = files.map(file => file.path -> file).toMap

// ---------------------------------------------------------------- the metadata layer

/** A manifest, as the manifest list describes it: one row of Iceberg's `manifests` table.
  *
  * The layer between a snapshot and its files, and the one query planning reads: every scan
  * opens the manifest list, prunes manifests by their partition summaries, and reads the rest.
  */
final case class ManifestRow(
    path: String,
    length: Long,
    specId: Int,
    /** A manifest lists one kind of file. */
    content: ManifestRow.Content,
    sequenceNumber: Long,
    minSequenceNumber: Long,
    /** The snapshot that wrote the manifest. */
    addedSnapshotId: Option[Long],
    addedFiles: Option[Int],
    existingFiles: Option[Int],
    deletedFiles: Option[Int],
    addedRows: Option[Long],
    existingRows: Option[Long],
    deletedRows: Option[Long],
    /** One per field of its spec, in spec order: what pruning by partition reads. */
    partitions: List[FieldSummary],
    /** v3 row lineage: the id of the first row its added files hold. */
    firstRowId: Option[Long],
    encrypted: Boolean
):
  def name: String = path.substring(path.lastIndexOf('/') + 1)
  def isDelete: Boolean = content == ManifestRow.Content.Deletes

object ManifestRow:
  enum Content:
    case Data, Deletes
    def label: String = this match
      case Data => "data"
      case Deletes => "deletes"

/** A partition field's range across one manifest's files. */
final case class FieldSummary(
    field: String,
    transform: String,
    source: String,
    containsNull: Boolean,
    containsNaN: Option[Boolean],
    lower: Option[String],
    upper: Option[String]
)

/** One entry of a manifest, as written: whether the snapshot that wrote the manifest added the
  * file, kept it from an earlier manifest, or deleted it — a tombstone, which stays until the
  * manifest is rewritten. A live entry carries the file as the table reads it.
  */
final case class ManifestEntryRow(
    status: ManifestEntryRow.Status,
    /** The snapshot that added the file — for a tombstone, the one that deleted it. */
    snapshotId: Option[Long],
    dataSequenceNumber: Option[Long],
    fileSequenceNumber: Option[Long],
    path: String,
    content: Content,
    records: Option[Long],
    size: Option[Long],
    file: Option[FileRow]
):
  def name: String = path.substring(path.lastIndexOf('/') + 1)

object ManifestEntryRow:
  /** What the snapshot that wrote the manifest did to the file. `Live` for an encrypted manifest,
    * which only Iceberg's reader opens, and which says no more than that the file is live;
    * `Unknown` for a status code the spec does not have.
    */
  enum Status:
    case Existing, Added, Deleted, Live
    case Unknown(code: Option[Long])
    def label: String = this match
      case Existing => "existing"
      case Added => "added"
      case Deleted => "deleted"
      case Live => "live"
      case Unknown(code) => s"status ${code.fold("?")(_.toString)}"

/** A snapshot's manifest list. */
final case class ManifestList(snapshotId: Long, location: Option[String], manifests: Vector[ManifestRow])

/** One snapshot in full (R12 for one commit): every summary key, and the files it changed. */
final case class SnapshotDetail(
    row: SnapshotRow,
    schemaId: Option[Int],
    manifestList: Option[String],
    /** v3 encryption: the key the manifest list was encrypted with. */
    keyId: Option[String],
    summary: List[(String, String)],
    firstRowId: Option[Long],
    addedRows: Option[Long],
    addedData: Vector[FileRow],
    removedData: Vector[FileRow],
    addedDeletes: Vector[FileRow],
    removedDeletes: Vector[FileRow],
    manifests: Vector[ManifestRow]
)

/** What `metadata.json` keeps of the table's own past: the files it was written to, the moves of
  * the current snapshot, and every schema, spec and sort order the table has had.
  */
final case class MetadataHistory(
    metadataFile: String,
    lastUpdatedMs: Long,
    /** Earlier `metadata.json` files, oldest first, as many as `write.metadata.previous-versions-max` keeps. */
    previousFiles: List[MetadataLogRow],
    /** Every move of `main`'s snapshot, oldest first, as far back as no snapshot was expired. */
    snapshotLog: List[SnapshotLogRow],
    schemas: List[SchemaVersion],
    specs: List[VersionRow],
    sortOrders: List[VersionRow],
    statistics: List[StatisticsRow],
    partitionStatistics: List[PartitionStatisticsRow],
    currentSnapshotId: Option[Long]
):

  /** Both kinds of statistics file, Puffin first, each as a file of its format. */
  def statisticsFiles: List[StatisticsFileRef] =
    statistics.map(file =>
      StatisticsFileRef(StatisticsFileRef.Kind.Statistics, "puffin", file.path, file.size, file.snapshotId)
    ) :::
      partitionStatistics.map { file =>
        // The metadata does not say the format; Iceberg names the file with its extension.
        val format = file.path.substring(file.path.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT)
        StatisticsFileRef(StatisticsFileRef.Kind.PartitionStatistics, format, file.path, file.size, file.snapshotId)
      }

/** A statistics file of either kind, by what opens it. */
final case class StatisticsFileRef(
    kind: StatisticsFileRef.Kind,
    format: String,
    path: String,
    size: Long,
    snapshotId: Long
)

object StatisticsFileRef:
  /** Puffin sketches for a snapshot, or a partition statistics table. */
  enum Kind:
    case Statistics, PartitionStatistics
    def label: String = this match
      case Statistics => "statistics"
      case PartitionStatistics => "partition statistics"

final case class MetadataLogRow(timestampMs: Long, file: String)

/** One move of the current snapshot: how it relates to the one before it.
  *
  * `commit` when the new one descends from the old, `rollback` when the old descends from the new,
  * `jump` when neither does — a cherry-pick or a snapshot set by hand — and `unknown` when either
  * has been expired, so the line between them cannot be followed.
  */
final case class SnapshotLogRow(timestampMs: Long, snapshotId: Long, move: SnapshotLogRow.Move)

object SnapshotLogRow:
  enum Move:
    /** The log's first entry: nothing before it to move from. */
    case First
    case Commit, Rollback, Jump, Unknown
    def label: String = this match
      case First => "first"
      case Commit => "commit"
      case Rollback => "rollback"
      case Jump => "jump"
      case Unknown => "unknown"

final case class SchemaVersion(schemaId: Int, isCurrent: Boolean, fieldCount: Int, changes: List[String])

/** A partition spec or a sort order, by id, as `describe` spells its fields. */
final case class VersionRow(id: Int, fields: String, isDefault: Boolean)

/** A Puffin file of statistics — sketches of distinct values, say — for one snapshot. */
final case class StatisticsRow(
    snapshotId: Long,
    path: String,
    size: Long,
    footerSize: Long,
    blobs: List[BlobRow]
)

final case class BlobRow(kind: String, fields: List[String], properties: Map[String, String])

final case class PartitionStatisticsRow(snapshotId: Long, path: String, size: Long)

/** A file as storage lists it. */
final case class StoredFile(path: String, size: Long, modifiedMs: Option[Long])

/** A file the metadata names, and which part of the metadata names it. */
final case class NamedFile(kind: String, path: String)

/** The table's location as storage has it, against every file its metadata names (R16).
  *
  * A report only: nothing is deleted. A file is an orphan when nothing names it and it is older
  * than the threshold — younger, it may belong to a commit still being written, which names its
  * files only once it lands.
  */
final case class StorageReport(
    location: String,
    olderThanMs: Long,
    checkedAtMs: Long,
    /** How many files the location holds, and their bytes: counted, not kept. */
    listed: Int,
    listedBytes: Long,
    referenced: Int,
    referencedBytes: Long,
    orphans: Vector[StoredFile],
    recent: Vector[StoredFile],
    missing: Vector[NamedFile],
    /** Named under another prefix — `write.data.path`, say — so this listing cannot vouch for them. */
    outside: Vector[NamedFile],
    /** The same path spelled with another scheme or authority: `s3a://` against `s3://`. Neither an
      * orphan nor missing until the two are known to be one store.
      */
    mismatched: Vector[(StoredFile, NamedFile)]
)

// ---------------------------------------------------------------- Puffin

/** A Puffin file's footer: what a reader learns before reading any blob.
  *
  * Puffin is Iceberg's own file format for what is not rows: statistics sketches, and in v3 the
  * deletion vectors. A file is a magic, the blobs, then the footer — a JSON payload between a
  * magic and twelve bytes that give its size and flags, then the magic again.
  */
final case class PuffinFooter(
    fileSize: Long,
    footerSize: Long,
    footerCompressed: Boolean,
    properties: Map[String, String],
    blobs: Vector[PuffinBlob]
)

/** One blob, as the footer describes it. Its bytes are not read. */
final case class PuffinBlob(
    ordinal: Int,
    kind: String,
    /** Field ids of the table's columns the blob was computed from. */
    fields: List[Int],
    snapshotId: Long,
    sequenceNumber: Long,
    offset: Long,
    length: Long,
    /** `lz4` or `zstd`; none when the blob is stored as it is. */
    compression: Option[String],
    properties: Map[String, String]
)
