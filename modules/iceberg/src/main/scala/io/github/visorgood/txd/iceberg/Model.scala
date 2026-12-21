// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{SizeBands, SizeSketch, Threshold}

import java.time.{Duration, Instant}
import java.util.Locale

import scala.collection.mutable

// Iceberg's own model (docs/architecture.md, decision 1): the values its reads produce, in its
// own vocabulary. Nothing outside this module sees them.

/** One snapshot in a table's history (R4), with what that commit changed.
  *
  * The counts here are per-commit deltas from the snapshot summary, not the running totals of
  * [[CurrentSnapshot]] – a snapshot records both, and confusing them is easy.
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
  * from position-delete *files* – `added-dvs` against `added-position-delete-files` – but the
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
  enum Kind(val label: String):
    case Branch extends Kind("branch")
    case Tag extends Kind("tag")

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
    metadataFile: Option[String] = None,
    /** The newest `metadata.json` of the table's directory, when a path chose an older one. */
    newerMetadata: Option[String] = None
)

final case class EncryptionKeyRow(keyId: String, encryptedBy: Option[String])

/** The logical shape of a table (R2), with its physical shape attached (R3).
  *
  * As values of our own, not Iceberg's `Schema`, `PartitionSpec` and `SortOrder`: only what is
  * shown, so that two descriptions of one table are equal – Iceberg's `Schema` has no `equals` –
  * and a description can be written out as data (`--json`, decision 7).
  */
final case class TableDescription(
    name: String,
    layout: TableLayout,
    schema: TableSchema,
    spec: TableSpec,
    sortOrder: TableOrder,
    properties: Map[String, String]
)

/** The current schema: its columns, the fields of a struct, list or map under their parent, and
  * the columns that identify a row.
  */
final case class TableSchema(id: Int, fields: List[SchemaField], identifierFields: List[String]):
  /** Whether any column has a v3 default: only then are defaults shown. */
  def hasDefaults: Boolean =
    def any(fields: List[SchemaField]): Boolean =
      fields.exists(field => field.initialDefault.isDefined || field.writeDefault.isDefined || any(field.children))
    any(fields)

/** A column. `typeName` is Iceberg's own spelling: `long`, `decimal(9, 2)`, `struct`. */
final case class SchemaField(
    id: Int,
    name: String,
    typeName: String,
    required: Boolean,
    /** v3: what a file written before the column existed reads as. */
    initialDefault: Option[String],
    /** v3: what a writer fills in when given no value. */
    writeDefault: Option[String],
    doc: Option[String],
    children: List[SchemaField]
)

/** A partition spec: its fields in order; none for an unpartitioned table. */
final case class TableSpec(id: Int, fields: List[SpecField]):
  def isUnpartitioned: Boolean = fields.isEmpty

  /** `day(event_ts), identity(country)`: every field, its transform spelled out. */
  def text: String = fields.map(field => s"${field.transform}(${field.source})").mkString(", ")

/** A field of a spec: its id, its name, and the transform of which source column. */
final case class SpecField(fieldId: Int, name: String, transform: String, source: String)

/** A sort order: its fields in order; none for an unsorted table. */
final case class TableOrder(id: Int, fields: List[OrderField]):
  def isUnsorted: Boolean = fields.isEmpty

  /** `event_ts desc nulls last, country asc nulls first`. */
  def text: String = fields.map(_.text).mkString(", ")

/** A field of a sort order: the column, or a transform of it, then which way and where nulls go. */
final case class OrderField(term: String, direction: OrderField.Direction, nulls: OrderField.Nulls):
  def text: String = s"$term ${direction.label} ${nulls.label}"

object OrderField:
  enum Direction(val label: String):
    case Asc extends Direction("asc")
    case Desc extends Direction("desc")

  enum Nulls(val label: String):
    case First extends Nulls("nulls first")
    case Last extends Nulls("nulls last")

/** What a content file holds (R6).
  *
  * Iceberg's own `FileContent` has three values; a deletion vector is one of them –
  * `POSITION_DELETES` – stored in Puffin rather than in a data file format. It is a case of its
  * own here because everything about it differs: it targets one data file, it is a blob inside
  * a larger file, and the snapshot summary counts it apart (`added-dvs`).
  */
enum Content(val label: String, val tag: String):
  case Data extends Content("data", "data")
  case PositionDeletes extends Content("position deletes", "pos")
  case DeletionVector extends Content("deletion vector", "dv")
  case EqualityDeletes extends Content("equality deletes", "eq")

  def isDelete: Boolean = this != Data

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
  * Every metric is optional: the table's metrics mode decides which were written – `none`,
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

  /** What tells it from every other live file: its path – and, for a deletion vector, where in
    * its Puffin file it is, since one Puffin file holds the vectors of many data files.
    */
  def ref: String = FileRow.ref(path, contentOffset)

  /** Its size: a deletion vector's is its blob's, not the whole Puffin file's. */
  def size: Long = if content == Content.DeletionVector then contentSizeInBytes.getOrElse(fileSizeInBytes)
  else fileSizeInBytes

object FileRow:
  def ref(path: String, contentOffset: Option[Long]): String = contentOffset.fold(path)(offset => s"$path#$offset")

/** A partition's values as Iceberg stores them – days since 1970 for `day(event_ts)`, not
  * `2026-09-07` – in the order of its spec's fields, a null where the value is null. What tells
  * two partitions apart, and what Iceberg's own code is given to find a partition's files again;
  * [[PartitionValue]] is what is shown.
  */
final case class PartitionTuple(values: Vector[Any])

object PartitionTuple:
  val empty: PartitionTuple = PartitionTuple(Vector.empty)

/** What some live files add up to: one file's, a partition's, the table's.
  *
  * A value with an empty element and an associative `|+|` – a monoid, in the algebra's words –
  * so a partition's totals are its files' combined, and the table's its partitions' combined, by
  * the same operation. Written by hand: one instance does not need cats' `Monoid`, and the laws
  * are tested as properties (`IcebergProperties`).
  */
final case class PartitionTotals(
    dataFiles: Int,
    recordCount: Long,
    dataSizeInBytes: Long,
    positionDeleteFiles: Int,
    deletionVectors: Int,
    equalityDeleteFiles: Int,
    /** Rows deleted by position, through files and deletion vectors alike. */
    positionDeletes: Long,
    /** Predicates, not rows: the records of the equality-delete files. */
    equalityDeletes: Long,
    /** Data files `rewrite_data_files` would take by their size alone: outside its
      * `min-file-size-bytes` to `max-file-size-bytes`, with its defaults (R17).
      */
    candidates: Int = 0,
    candidateBytes: Long = 0L
):
  def deleteFiles: Int = positionDeleteFiles + deletionVectors + equalityDeleteFiles

  def |+|(other: PartitionTotals): PartitionTotals =
    PartitionTotals(
      dataFiles + other.dataFiles,
      recordCount + other.recordCount,
      dataSizeInBytes + other.dataSizeInBytes,
      positionDeleteFiles + other.positionDeleteFiles,
      deletionVectors + other.deletionVectors,
      equalityDeleteFiles + other.equalityDeleteFiles,
      positionDeletes + other.positionDeletes,
      equalityDeletes + other.equalityDeletes,
      candidates + other.candidates,
      candidateBytes + other.candidateBytes
    )

object PartitionTotals:
  val empty: PartitionTotals = PartitionTotals(0, 0L, 0L, 0, 0, 0, 0L, 0L)

/** A partition (R7): what the live files that share one tuple under one spec add up to.
  *
  * Partitions are not stored anywhere in Iceberg – this is the grouping its `partitions`
  * metadata table performs, done while planning, without keeping the files. Deletion vectors
  * are counted apart from position-delete files, as the snapshot summary counts them.
  */
final case class PartitionSummary(key: PartitionKey, values: List[PartitionValue], totals: PartitionTotals):
  // The totals' fields read as the summary's own: `summary.dataFiles`.
  export totals.*

  /** `country=US/event_ts_day=2026-09-07`, unescaped: for reading, not for telling apart. */
  def label: String =
    if key.isUnpartitioned then "unpartitioned" else values.map(value => s"${value.field}=${value.value}").mkString("/")

/** The current snapshot's partitions, each summed up, and nothing of its files but which deletes
  * apply to which data file (R7; decision 6).
  *
  * One pass of scan planning with no column metrics, summed as it goes: a table of a million
  * files is a few thousand summaries here, not a million rows. The pairs of data file and delete
  * files are Iceberg's own matching – by partition, sequence number and referenced file – kept
  * for the data files that have any. Delete files are counted from the delete manifests
  * directly, so one that no longer applies to anything is still counted.
  */
final case class PartitionIndex(
    snapshotId: Option[Long],
    /** Every spec the table has had, by id: `day(event_ts), identity(country)`. */
    specs: Map[Int, String],
    /** By spec, then by value: see [[PartitionIndex.ByKey]]. */
    partitions: Vector[PartitionSummary],
    /** Data file path → the delete files a reader merges into it, as planning matched them: each
      * by its [[FileRow.ref]], so that a deletion vector is its own and not its Puffin file's.
      */
    deletesOf: Map[String, List[String]],
    /** The live data files' sizes, orders, specs and deletes, counted in the same pass (R17). */
    layout: Option[FileLayout] = None
):

  lazy val byKey: Map[PartitionKey, PartitionSummary] = partitions.map(p => p.key -> p).toMap

  /** A delete file's [[FileRow.ref]] → the data files it applies to: [[deletesOf]] turned around. */
  lazy val appliesTo: Map[String, List[String]] =
    deletesOf.toList
      .flatMap((data, deletes) => deletes.map(_ -> data))
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.sorted)
      .toMap

  /** More than one spec has live files, so a partition's path alone does not say which. */
  lazy val isEvolved: Boolean = specsWithFiles.size > 1

  /** The specs that have live files, in the partitions' order. */
  lazy val specsWithFiles: Vector[Int] = partitions.map(_.key.specId).distinct

  /** The partitions one field at a time: below a spec and the values of its first fields, the
    * next field's values, each with what its partitions add up to, in the partitions' order.
    * A spec of one field has its partitions right below it; an unpartitioned spec has none.
    */
  lazy val levels: Map[PartitionPrefix, Vector[PartitionGroup]] =
    val below = mutable.LinkedHashMap.empty[PartitionPrefix, mutable.LinkedHashMap[PartitionPrefix, PartitionGroup]]
    for
      partition <- partitions
      depth <- 1 to partition.values.size
    do
      val values = partition.key.tuple.values
      val parent = PartitionPrefix(partition.key.specId, values.take(depth - 1))
      val at = PartitionPrefix(partition.key.specId, values.take(depth))
      val complete = depth == partition.values.size
      val groups = below.getOrElseUpdate(parent, mutable.LinkedHashMap.empty)
      val group = groups.getOrElse(
        at,
        PartitionGroup(at, partition.values(depth - 1), 0, PartitionTotals.empty, Option.when(complete)(partition.key))
      )
      groups(at) = group.copy(partitions = group.partitions + 1, totals = group.totals |+| partition.totals)
    below.view.mapValues(_.values.toVector).toMap

  /** Delete files of the current snapshot that apply to no live data file: planning matched them to
    * none, and every read still lists them.
    */
  lazy val dangling: Int = (total.deleteFiles - appliesTo.size).max(0)

  /** Every group by its prefix: what the tree labels a level with. */
  lazy val groupAt: Map[PartitionPrefix, PartitionGroup] =
    levels.valuesIterator.flatten.map(group => group.prefix -> group).toMap

  /** `event_ts_day=2026-09-07/country=US`: the values a prefix fixes. */
  def path(prefix: PartitionPrefix): String =
    (1 to prefix.values.size)
      .flatMap(n => groupAt.get(PartitionPrefix(prefix.specId, prefix.values.take(n))))
      .map(group => s"${group.value.field}=${group.value.value}")
      .mkString("/")

  /** How many partitions are below a prefix, and what they add up to: its groups combined. */
  def within(prefix: PartitionPrefix): (Int, PartitionTotals) =
    levels.getOrElse(prefix, Vector.empty).foldLeft((0, PartitionTotals.empty)) { case ((n, sum), group) =>
      (n + group.partitions, sum |+| group.totals)
    }

  /** The whole table, summed the way each partition is: one fold of the partitions' totals. */
  lazy val total: PartitionSummary =
    PartitionSummary(
      PartitionKey(-1, PartitionTuple.empty),
      Nil,
      partitions.foldLeft(PartitionTotals.empty)(_ |+| _.totals)
    )

object PartitionIndex:

  /** Partition values in their own order: buckets 0, 1, 2 … 10, not 0, 1, 10 – and days, months
    * and hours by their number, which is their order in time. A null goes last; values of
    * different kinds, which one field never has, by their text.
    */
  val ByValue: Ordering[Any] = (a, b) =>
    (a, b) match
      case (null, null) => 0
      case (null, _) => 1
      case (_, null) => -1
      case (x: Comparable[?], y) if x.getClass == y.getClass => x.asInstanceOf[Comparable[Any]].compareTo(y)
      case _ => a.toString.compareTo(b.toString)

  /** Partitions by spec, then by their values, field by field in [[ByValue]]'s order. */
  val ByKey: Ordering[PartitionKey] = (a, b) =>
    if a.specId != b.specId then a.specId.compareTo(b.specId)
    else
      a.tuple.values
        .zip(b.tuple.values)
        .iterator
        .map((x, y) => ByValue.compare(x, y))
        .find(_ != 0)
        .getOrElse(a.tuple.values.size.compareTo(b.tuple.values.size))

/** Where in a spec's partitions: the spec, and the values of its first fields as Iceberg stores
  * them. No values is the whole spec; all of them, one partition.
  */
final case class PartitionPrefix(specId: Int, values: Vector[Any])

/** The partitions that share a prefix: `event_ts_day=2026-09-07` under spec 1, say, with what
  * they add up to. `value` is the prefix's last field, as shown; `key` is set when the prefix is
  * a whole partition.
  */
final case class PartitionGroup(
    prefix: PartitionPrefix,
    value: PartitionValue,
    partitions: Int,
    totals: PartitionTotals,
    key: Option[PartitionKey]
)

/** One partition's live files, read when it is opened: data files first, then delete files,
  * each by path. Without column metrics – those are read per manifest, for a file opened.
  */
final case class PartitionFiles(key: PartitionKey, files: Vector[FileRow]):
  lazy val byRef: Map[String, FileRow] = files.map(file => file.ref -> file).toMap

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
  enum Content(val label: String):
    case Data extends Content("data")
    case Deletes extends Content("deletes")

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
  * file, kept it from an earlier manifest, or deleted it – a tombstone, which stays until the
  * manifest is rewritten. A live entry carries the file as the table reads it.
  */
final case class ManifestEntryRow(
    status: ManifestEntryRow.Status,
    /** The snapshot that added the file – for a tombstone, the one that deleted it. */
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
  enum Status(val label: String):
    case Existing extends Status("existing")
    case Added extends Status("added")
    case Deleted extends Status("deleted")
    case Live extends Status("live")
    case Unknown(code: Option[Long]) extends Status(s"status ${code.fold("?")(_.toString)}")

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
    /** The newest `metadata.json` of the table's directory, when a path chose an older one. */
    newerMetadata: Option[String],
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
  enum Kind(val label: String):
    case Statistics extends Kind("statistics")
    case PartitionStatistics extends Kind("partition statistics")

final case class MetadataLogRow(timestampMs: Long, file: String)

/** One move of the current snapshot: how it relates to the one before it.
  *
  * `commit` when the new one descends from the old, `rollback` when the old descends from the new,
  * `jump` when neither does – a cherry-pick or a snapshot set by hand – and `unknown` when either
  * has been expired, so the line between them cannot be followed.
  */
final case class SnapshotLogRow(timestampMs: Long, snapshotId: Long, move: SnapshotLogRow.Move)

object SnapshotLogRow:
  enum Move(val label: String):
    /** The log's first entry: nothing before it to move from. */
    case First extends Move("first")
    case Commit extends Move("commit")
    case Rollback extends Move("rollback")
    case Jump extends Move("jump")
    case Unknown extends Move("unknown")

final case class SchemaVersion(schemaId: Int, isCurrent: Boolean, fieldCount: Int, changes: List[String])

/** A partition spec or a sort order, by id, as `describe` spells its fields. */
final case class VersionRow(id: Int, fields: Option[String], isDefault: Boolean)

/** A Puffin file of statistics – sketches of distinct values, say – for one snapshot. */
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
final case class NamedFile(kind: NamedFile.Kind, path: String)

object NamedFile:
  /** What names a file, in the order the report lists them: the metadata first, the data last. */
  enum Kind(val label: String):
    case Metadata extends Kind("metadata")
    case VersionHint extends Kind("version hint")
    case ManifestList extends Kind("manifest list")
    case Manifest extends Kind("manifest")
    case Statistics extends Kind("statistics")
    case PartitionStatistics extends Kind("partition statistics")
    case Data extends Kind("data")
    case Deletes extends Kind("deletes")

/** The table's location as storage has it, against every file its metadata names (R16).
  *
  * A report only: nothing is deleted. A file is an orphan when nothing names it and it is older
  * than the threshold – younger, it may belong to a commit still being written, which names its
  * files only once it lands.
  */
final case class StorageReport(
    location: String,
    /** Opened at an older `metadata.json`: the newest, whose files count as named too. */
    newerMetadata: Option[String],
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
    /** Named under another prefix – `write.data.path`, say – so this listing cannot vouch for them. */
    outside: Vector[NamedFile],
    /** The same path spelled with another scheme or authority: `s3a://` against `s3://`. Neither an
      * orphan nor missing until the two are known to be one store.
      */
    mismatched: Vector[(StoredFile, NamedFile)]
)

object StorageReport:

  /** The listing of `location` against the files the metadata names: the report, with no read.
    *
    * Pure, so every way the two can disagree is tested without a store. One pass over the
    * listing, which may be long: each file is counted and dropped unless the report shows it.
    * A file named twice keeps the kind it was first named as. A version hint is named only where
    * it is: only a Hadoop table has one, and its absence is not a missing file.
    */
  def compare(
      location: String,
      named: Vector[NamedFile],
      versionHint: Option[String],
      listed: Iterator[StoredFile],
      now: Instant,
      olderThan: Duration,
      newerMetadata: Option[String] = None
  ): StorageReport =
    val prefix = StorageLocation(location).path.stripSuffix("/") + "/"
    val byPath = named.reverseIterator.map(file => StorageLocation(file.path).path -> file).toMap
    val hint = versionHint.map(StorageLocation(_).path)
    val cutoff = now.minus(olderThan).toEpochMilli
    val tally = listed.foldLeft(Tally.empty) { (tally, file) =>
      val at = StorageLocation(file.path)
      val counted = tally.copy(paths = tally.paths + at.path, count = tally.count + 1, bytes = tally.bytes + file.size)
      byPath.get(at.path) match
        case Some(found) if !StorageLocation(found.path).sameStore(at) =>
          counted.copy(mismatched = counted.mismatched :+ (file -> found))
        case Some(_) => counted.named(file)
        case None if hint.contains(at.path) => counted.named(file)
        case None if file.modifiedMs.forall(_ < cutoff) => counted.copy(orphans = counted.orphans :+ file)
        case None => counted.copy(recent = counted.recent :+ file)
    }
    StorageReport(
      location = location,
      newerMetadata = newerMetadata,
      olderThanMs = olderThan.toMillis,
      checkedAtMs = now.toEpochMilli,
      listed = tally.count,
      listedBytes = tally.bytes,
      referenced = tally.referenced,
      referencedBytes = tally.referencedBytes,
      orphans = tally.orphans.sortBy(_.path),
      recent = tally.recent.sortBy(_.path),
      missing = byPath.toVector
        .collect { case (path, file) if path.startsWith(prefix) && !tally.paths(path) => file }
        .sortBy(file => (file.kind.ordinal, file.path)),
      outside = byPath.toVector.collect { case (path, file) if !path.startsWith(prefix) => file }.sortBy(_.path),
      mismatched = tally.mismatched
    )

  /** What the pass over the listing keeps: every path, for what is missing; counts; and the files
    * the report lists one by one.
    */
  private final case class Tally(
      paths: Set[String],
      count: Int,
      bytes: Long,
      referenced: Int,
      referencedBytes: Long,
      orphans: Vector[StoredFile],
      recent: Vector[StoredFile],
      mismatched: Vector[(StoredFile, NamedFile)]
  ):
    def named(file: StoredFile): Tally =
      copy(referenced = referenced + 1, referencedBytes = referencedBytes + file.size)

  private object Tally:
    val empty: Tally = Tally(Set.empty, 0, 0L, 0, 0L, Vector.empty, Vector.empty, Vector.empty)

/** A file's location taken apart, so two spellings of one file compare equal.
  *
  * `/tmp/wh/t`, `file:/tmp/wh/t` and `file:///tmp/wh/t` are one local file; `s3a://` and `s3n://`
  * are Hadoop's names for `s3://`.
  */
private[iceberg] final case class StorageLocation(scheme: String, authority: String, path: String):
  def sameStore(other: StorageLocation): Boolean = scheme == other.scheme && authority == other.authority

private[iceberg] object StorageLocation:
  /** Compiled once: a storage scan makes a location of every file it lists. */
  private val Slashes = java.util.regex.Pattern.compile("/{2,}")

  def apply(location: String): StorageLocation =
    val (scheme, rest) =
      if location.startsWith("file:") then ("file", location.stripPrefix("file:").replaceFirst("^//", ""))
      else
        val at = location.indexOf("://")
        if at > 0 then (location.take(at).toLowerCase(Locale.ROOT), location.drop(at + 1))
        else ("file", location)
    val (authority, path) =
      if scheme == "file" then ("", rest)
      else
        val withoutSlashes = rest.stripPrefix("//")
        val end = withoutSlashes.indexOf('/')
        if end < 0 then (withoutSlashes, "/") else (withoutSlashes.take(end), withoutSlashes.drop(end))
    val normalised = if scheme == "s3a" || scheme == "s3n" then "s3" else scheme
    new StorageLocation(
      normalised,
      authority,
      if path.contains("//") then Slashes.matcher(path).replaceAll("/") else path
    )

// ---------------------------------------------------------------- Puffin

/** A Puffin file's footer: what a reader learns before reading any blob.
  *
  * Puffin is Iceberg's own file format for what is not rows: statistics sketches, and in v3 the
  * deletion vectors. A file is a magic, the blobs, then the footer – a JSON payload between a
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

// ---------------------------------------------------------------- health (R17)

/** A value the table is measured against, and where it came from: the table's own, or Iceberg's
  * documented default (docs/diagnostics.md).
  */
final case class Declared[A](key: String, value: A, source: Threshold.Source)

/** What the table's health measures it against, each as the table declares it, and the defaults of
  * `rewrite_data_files` that turn its target into a range: Iceberg's own numbers, read from
  * Iceberg's constants, so they move when Iceberg moves them.
  */
final case class HealthThresholds(
    target: Declared[Long],
    openFileCost: Declared[Long],
    manifestTarget: Declared[Long],
    manifestMinCountToMerge: Declared[Int],
    /** `commit.manifest-merge.enabled`: whether appends merge manifests at all. */
    manifestMergeEnabled: Declared[Boolean],
    /** `write.delete.mode`, `write.update.mode`, `write.merge.mode`: how row-level changes are to
      * be written, `copy-on-write` or `merge-on-read`.
      */
    deleteMode: Declared[String],
    updateMode: Declared[String],
    mergeMode: Declared[String],
    previousVersionsMax: Declared[Int],
    maxSnapshotAgeMs: Declared[Long],
    /** `rewrite_data_files`' `min-file-size-bytes` and `max-file-size-bytes`, by default 75 % and
      * 180 % of the target.
      */
    minFileSize: Long,
    maxFileSize: Long,
    minRatio: Double,
    maxRatio: Double,
    /** `rewrite_data_files`' `min-input-files` and `max-file-group-size-bytes`. */
    minInputFiles: Int,
    maxGroupBytes: Long,
    /** `rewrite_data_files`' `delete-ratio-threshold`. */
    deleteRatio: Double
):
  def isCandidate(size: Long): Boolean = size < minFileSize || size > maxFileSize

  /** The bands sizes are counted in: below the cost of opening a file, below the range a rewrite
    * leaves alone, in it, above it.
    */
  def edges: Vector[Long] = Vector(openFileCost.value, minFileSize, maxFileSize)

/** The live data files of the current snapshot, counted as planning goes by, none kept
  * (decision 6): their sizes two ways, the sort orders and specs they were written in, and the
  * deletes Iceberg matched to them.
  */
final case class FileLayout(
    /** Against the table's own thresholds: [[HealthThresholds.edges]]. */
    sizes: SizeBands,
    /** Finely, to be drawn as bars of whatever width the spread asks for. */
    sketch: SizeSketch,
    /** Data files and bytes by `sort_order_id`; none when the writer recorded none. */
    sortOrders: Map[Option[Int], (Long, Long)],
    /** Data files and bytes by spec id. */
    specs: Map[Int, (Long, Long)],
    withDeletes: Long,
    withEqualityDeletes: Long,
    /** Data files whose file-scoped deletes – deletion vectors, position deletes that name one
      * file – remove at least `rewrite_data_files`' `delete-ratio-threshold` of their rows, as its
      * planner counts them.
      */
    highDeleteRatio: Long,
    highDeleteRatioBytes: Long,
    /** Data files with deletes scoped to them, whose share of rows deleted is known: the whole the
      * high ratios are counted out of.
      */
    withScopedDeletes: Long,
    withScopedDeletesBytes: Long
):
  def dataFiles: Long = sizes.totalFiles
  def dataBytes: Long = sizes.totalBytes

/** Commits of one engine and operation, over a stretch of history. */
final case class Commits(
    engine: Option[String],
    operation: String,
    count: Int,
    /** The median of `added-data-files`, over the commits that record it. */
    medianAddedFiles: Option[Long],
    /** `added-files-size` over `added-data-files`, summed over the same commits. */
    meanAddedFileBytes: Option[Long]
):
  def label: String = engine.fold(operation)(name => s"$name $operation")

/** The commits kept of one engine and operation that wrote delete files – merge-on-read, whatever
  * the table declares – from their summaries: `added-delete-files`, of which `added-dvs`,
  * `added-position-delete-files` and `added-equality-delete-files`.
  */
final case class DeleteWrites(
    engine: Option[String],
    operation: String,
    commits: Int,
    deleteFiles: Long,
    dvs: Long,
    positionFiles: Long,
    equalityFiles: Long,
    lastMs: Long
):
  def label: String = engine.getOrElse("engine not named")

/** What the snapshots `metadata.json` keeps say about how the table is written, at no read. */
final case class HistoryFacts(
    snapshots: Int,
    oldestMs: Option[Long],
    newestMs: Option[Long],
    branches: Int,
    tags: Int,
    /** The commits of the week before the newest, by engine and operation, most first. */
    recent: List[Commits],
    /** The newest `replace` kept: a rewrite of data files or manifests. */
    lastReplaceMs: Option[Long],
    /** Every commit kept that wrote delete files, by engine and operation, most first. */
    deleteWrites: List[DeleteWrites] = Nil
)

/** What `expire_snapshots` would remove now, by Iceberg's own computation, or why it would not run. */
enum Expiry:
  case Removes(snapshots: Int, oldestMs: Option[Long])
  case Refuses(reason: String)

/** The current snapshot's manifests, from its manifest list. */
final case class ManifestFacts(
    dataManifests: Int,
    deleteManifests: Int,
    medianBytes: Long,
    /** Data manifests under `commit.manifest.target-size-bytes`. */
    underTarget: Int,
    /** What a merging commit would merge, spec by spec: Iceberg merges each spec's apart. */
    merges: List[ManifestMerge],
    reach: Option[ManifestReach]
)

/** One spec's data manifests, and how many of them a merging commit would merge, into how many. */
final case class ManifestMerge(spec: Int, manifests: Int, merged: Int, into: Int)

/** How many data manifests a filter on one partition value still reads: its value within their
  * partition bounds. The newest value of the spec's first field, which is what most queries ask for.
  */
final case class ManifestReach(partition: String, read: Int, of: Int)

/** What the table's metadata, its snapshots and its current manifest list say, before any manifest
  * is read: the cheap part of its health.
  */
final case class HealthFacts(
    description: TableDescription,
    thresholds: HealthThresholds,
    nowMs: Long,
    history: HistoryFacts,
    expiry: Expiry,
    /** `metadata.json`'s own size; none where storage cannot be asked. */
    metadataBytes: Option[Long],
    metadataLog: Int,
    manifests: Option[ManifestFacts],
    /** Columns whose bounds `write.metadata.metrics.*` keeps, of all the leaf columns. */
    columnsWithBounds: Int,
    columns: Int,
    /** Commits since the newest snapshot with column statistics; none when there are none. */
    statisticsBehind: Option[Int]
)
