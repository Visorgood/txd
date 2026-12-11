// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*

import java.time.{Duration, Instant}

/** Iceberg behind the table format axis: opens what an Iceberg catalog resolved. */
object IcebergFormat extends TableFormat:

  val name = "iceberg"

  def open(ref: TableRef, session: Session): TableReader = ref match
    case loaded: IcebergTableRef => IcebergTable(loaded, session)
    case located: LocatedTableRef => IcebergTable(IcebergPath.load(located, session), session)
    // The one downcast on this axis: a reference is opened by the format that made it, or found
    // by a path, where the format reads its own metadata.
    case other => throw IllegalArgumentException(s"${other.name.toString} was not loaded by an Iceberg catalog")

  override def detect(storage: Storage, location: String): Boolean = IcebergPath.detect(storage, location)

/** An Iceberg table, opened: what its nodes read, and the way down into its files. */
final class IcebergTable(val ref: IcebergTableRef, val session: Session) extends TableReader:

  /** As a person types it: `prod.events.clicks`. */
  def name: String = ref.name.toString

  /** The table as the catalog loaded it. */
  def loaded: org.apache.iceberg.Table = ref.table

  def root: Node = IcebergNode.Table(this)

  /** The table's own FileIO, which every file below is read through; for a table found by path,
    * the store the tool opened itself.
    */
  lazy val storage: Storage = loaded.io match
    case adapted: StorageFileIO => adapted.storage
    case io => FileIOStorage(io)

  /** The file as its format reads it, when this build has a reader for that format.
    *
    * The format is a name, not a closed set — Iceberg's file formats are pluggable since 1.11 —
    * so a file in one this build does not know is shown as a file and nothing below it.
    */
  def openFile(row: FileRow): Option[File] = open(row.format, row.path, hints(row))

  /** Any file of the table's, by its format's name; nothing when this build has no reader for it. */
  def open(format: String, path: String, hints: FileHints): Option[File] =
    session.registry.fileFormat(format).map(_.open(storage, path, hints, session))

  /** What the table knows of a file of its own metadata — a statistics file: the columns its
    * blobs name by field id, and its size.
    */
  def metadataHints(size: Long): FileHints = FileHints(columns = Iceberg.columns(loaded), size = Some(size))

  /** What the table knows about the file: its columns' names and types now, by field id — the
    * only way Iceberg finds a column — with the metrics the manifest keeps for each, the file's
    * size, so the store is not asked for it, and its record count.
    */
  private def hints(row: FileRow): FileHints =
    FileHints(
      columns = row.columns.map(column =>
        ColumnHint(
          fieldId = Some(column.fieldId),
          physicalName = None,
          name = column.name,
          typeName = column.typeName,
          valueCount = column.valueCount,
          nullCount = column.nullValueCount,
          lower = column.lowerBound,
          upper = column.upperBound
        )
      ),
      size = Some(row.fileSizeInBytes),
      records = Some(row.recordCount)
    )

  def failure(error: Throwable): List[String] = session.failure(error, name)

/** The reads below an Iceberg table, each a [[Source]] the explorer can run.
  *
  * Description, history, refs and the metadata log come from the metadata the catalog already
  * sent. The rest go deeper: a manifest list, manifests, or — for storage — a listing of the
  * table's whole location.
  */
sealed trait IcebergSource[A] extends Source[A]:
  def table: IcebergTable
  def failure(error: Throwable): List[String] = table.failure(error)

object IcebergSource:

  final case class Description(table: IcebergTable) extends IcebergSource[TableDescription]:
    def fetch(): TableDescription = Iceberg.describe(table.loaded, table.name)

  final case class History(table: IcebergTable) extends IcebergSource[List[SnapshotRow]]:
    def fetch(): List[SnapshotRow] = Iceberg.snapshots(table.loaded)

  final case class Refs(table: IcebergTable) extends IcebergSource[List[RefRow]]:
    def fetch(): List[RefRow] = Iceberg.refs(table.loaded)

  /** Every live file of the current snapshot: one scan per table, shared by every node below it. */
  final case class Files(table: IcebergTable) extends IcebergSource[TableFiles]:
    def fetch(): TableFiles = Iceberg.files(table.loaded)

  /** One snapshot in full: its manifest list, and the manifests it wrote. */
  final case class Snapshot(table: IcebergTable, snapshotId: Long) extends IcebergSource[SnapshotDetail]:
    def fetch(): SnapshotDetail = Iceberg.snapshot(table.loaded, snapshotId)

  /** The current snapshot's manifest list. */
  final case class Manifests(table: IcebergTable) extends IcebergSource[Option[ManifestList]]:
    def fetch(): Option[ManifestList] = Iceberg.manifests(table.loaded)

  final case class ManifestEntries(table: IcebergTable, path: String) extends IcebergSource[Vector[ManifestEntryRow]]:
    def fetch(): Vector[ManifestEntryRow] = Iceberg.manifestEntries(table.loaded, path)

  /** What `metadata.json` keeps of the table's past. */
  final case class Metadata(table: IcebergTable) extends IcebergSource[MetadataHistory]:
    def fetch(): MetadataHistory = Iceberg.history(table.loaded)

  /** The table's location listed, against everything its metadata names: every manifest of
    * every snapshot is read. Run only when asked for, and given up when the user moves on.
    */
  final case class StorageScan(table: IcebergTable) extends IcebergSource[StorageReport]:
    def fetch(): StorageReport = Iceberg.storageReport(table.loaded, table.storage, Instant.now, StorageScan.OlderThan)

  object StorageScan:
    /** What Iceberg's own orphan-file action waits before it calls a file an orphan. */
    val OlderThan: Duration = Duration.ofDays(3)

/** A place below an Iceberg table. Each kind answers for itself; nothing matches on the kind. */
sealed trait IcebergNode extends Node:
  def table: IcebergTable

  protected def files: IcebergSource.Files = IcebergSource.Files(table)
  protected def loadedFiles(loads: Loads): Option[TableFiles] = loads.loaded(files)

object IcebergNode:

  /** The table: its description, and the ways down, in the order Iceberg's layers stack —
    * `metadata.json`, the snapshots it lists, their manifests, the files those list by partition,
    * and storage under it all — then the refs that name snapshots.
    */
  final case class Table(table: IcebergTable) extends IcebergNode:
    private def description = IcebergSource.Description(table)

    def label(loads: Loads): String = table.ref.name.name
    def title(loads: Loads): String = table.name
    def needs(loads: Loads): List[Source[?]] = List(description)
    override def isExpandable(loads: Loads): Boolean = true
    override def children(loads: Loads): List[Node] =
      List(Metadata(table), Snapshots(table), Manifests(table), Partitions(table), Storage(table), Refs(table))
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, description)(IcebergPanels.table)

  /** The live files of the current snapshot, grouped as Iceberg's `partitions` table groups them. */
  final case class Partitions(table: IcebergTable) extends IcebergNode:
    def label(loads: Loads): String = "partitions"
    def title(loads: Loads): String = s"${table.name} · partitions"
    override def tone(loads: Loads): Tone = Tone.Accent
    def needs(loads: Loads): List[Source[?]] = List(files)
    override def feeds(loads: Loads): Option[Source[?]] = Some(files)
    override def isExpandable(loads: Loads): Boolean = true

    override def children(loads: Loads): List[Node] =
      loadedFiles(loads).fold(Nil)(_.partitions.map(partition => Partition(table, partition.key)))

    def tabs(loads: Loads): List[Tab] = Panels.from(loads, files)(IcebergPanels.partitions)

  final case class Partition(table: IcebergTable, key: PartitionKey) extends IcebergNode:

    /** `country=US/event_ts_day=2026-09-07`, unescaped: Iceberg's path is the key, this is for reading. */
    def label(loads: Loads): String =
      if key.isUnpartitioned then "unpartitioned"
      else
        loadedFiles(loads)
          .flatMap(_.byPartition.get(key))
          .flatMap(_.headOption)
          .fold(key.path)(_.partitionValues.map(value => s"${value.field}=${value.value}").mkString("/"))

    def title(loads: Loads): String = s"${table.name} · ${label(loads)}"

    /** The spec, once the table has files under two: the same values under two specs are two partitions. */
    override def hint(loads: Loads): Option[String] =
      loadedFiles(loads).filter(_.isEvolved).map(_ => s"spec ${key.specId.toString}")

    override def tone(loads: Loads): Tone = Tone.Heading
    def needs(loads: Loads): List[Source[?]] = List(files)
    override def feeds(loads: Loads): Option[Source[?]] = Some(files)
    override def isExpandable(loads: Loads): Boolean = true

    override def children(loads: Loads): List[Node] =
      loadedFiles(loads).fold(Nil)(
        _.byPartition.getOrElse(key, Vector.empty).toList.map(file => ContentFile(table, file.path))
      )

    def tabs(loads: Loads): List[Tab] = Panels.from(loads, files)(IcebergPanels.partition(_, key))

  /** A data or delete file: Iceberg's `ContentFile`. What is below it, and the tabs after
    * Iceberg's own, come from its file format.
    */
  final case class ContentFile(table: IcebergTable, path: String) extends IcebergNode:
    private def row(loads: Loads): Option[FileRow] = loadedFiles(loads).flatMap(_.byPath.get(path))
    private def opened(loads: Loads): Option[File] = row(loads).flatMap(table.openFile)

    def label(loads: Loads): String = path.substring(path.lastIndexOf('/') + 1)
    def title(loads: Loads): String = s"${table.name} · ${label(loads)}"
    override def hint(loads: Loads): Option[String] = row(loads).filter(_.content.isDelete).map(_.content.tag)
    override def tone(loads: Loads): Tone = if row(loads).exists(_.content.isDelete) then Tone.Bad else Tone.Plain

    // What the format needs is asked for as soon as the file is selected, not when it is opened:
    // its tabs are part of the file's panel, and selecting is the moment the user asks to see them.
    def needs(loads: Loads): List[Source[?]] = files :: opened(loads).fold(Nil)(_.needs(loads))
    override def feeds(loads: Loads): Option[Source[?]] = opened(loads).flatMap(_.feeds(loads))
    // A format whose files have parts says where they come from; a Puffin file has none.
    override def isExpandable(loads: Loads): Boolean = opened(loads).exists(_.feeds(loads).isDefined)
    override def children(loads: Loads): List[Node] = opened(loads).fold(Nil)(_.parts(loads))

    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, files)(IcebergPanels.file(_, path, opened(loads).fold(Nil)(_.tabs(loads))))

  /** The history, newest first; each snapshot opens on its own. */
  final case class Snapshots(table: IcebergTable) extends IcebergNode:
    private def history = IcebergSource.History(table)

    def label(loads: Loads): String = "snapshots"
    def title(loads: Loads): String = s"${table.name} · snapshots"
    override def tone(loads: Loads): Tone = Tone.Accent
    def needs(loads: Loads): List[Source[?]] = List(history)
    override def feeds(loads: Loads): Option[Source[?]] = Some(history)
    override def isExpandable(loads: Loads): Boolean = true
    override def children(loads: Loads): List[Node] =
      loads.loaded(history).fold(Nil)(_.map(row => Snapshot(table, row.id)))
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, history)(IcebergPanels.history)

  /** One commit: every summary key, the files it added and removed, its manifests. */
  final case class Snapshot(table: IcebergTable, snapshotId: Long) extends IcebergNode:
    private def detail = IcebergSource.Snapshot(table, snapshotId)
    private def row(loads: Loads) = loads.loaded(IcebergSource.History(table)).flatMap(_.find(_.id == snapshotId))

    def label(loads: Loads): String = snapshotId.toString
    def title(loads: Loads): String = s"${table.name} · snapshot ${snapshotId.toString}"
    override def hint(loads: Loads): Option[String] =
      row(loads).map(row => (row.operation :: row.refs).mkString(" · "))
    def needs(loads: Loads): List[Source[?]] = List(detail)
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, detail)(MetadataPanels.snapshot)

  /** The current snapshot's manifests: the layer query planning reads between a snapshot and its files. */
  final case class Manifests(table: IcebergTable) extends IcebergNode:
    private def list = IcebergSource.Manifests(table)

    def label(loads: Loads): String = "manifests"
    def title(loads: Loads): String = s"${table.name} · manifests"
    override def tone(loads: Loads): Tone = Tone.Accent
    def needs(loads: Loads): List[Source[?]] = List(list)
    override def feeds(loads: Loads): Option[Source[?]] = Some(list)
    override def isExpandable(loads: Loads): Boolean = true
    override def children(loads: Loads): List[Node] =
      loads.loaded(list).flatten.fold(Nil)(_.manifests.toList.map(row => Manifest(table, row.path)))
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, list)(MetadataPanels.manifests)

  final case class Manifest(table: IcebergTable, path: String) extends IcebergNode:
    private def list = IcebergSource.Manifests(table)
    private def entries = IcebergSource.ManifestEntries(table, path)
    private def row(loads: Loads) = loads.loaded(list).flatten.flatMap(_.manifests.find(_.path == path))

    def label(loads: Loads): String = path.substring(path.lastIndexOf('/') + 1)
    def title(loads: Loads): String = s"${table.name} · ${label(loads)}"
    override def hint(loads: Loads): Option[String] = row(loads).filter(_.isDelete).map(_.content)
    override def tone(loads: Loads): Tone = if row(loads).exists(_.isDelete) then Tone.Bad else Tone.Path
    def needs(loads: Loads): List[Source[?]] = List(list, entries)

    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, list) { found =>
        found.flatMap(_.manifests.find(_.path == path)) match
          case None => Panels.single(Section.text(Cell(s"no manifest $path in the current snapshot", Tone.Warn)))
          case Some(row) =>
            val listed = loads(entries) match
              case Some(Loadable.Loaded(rows)) => MetadataPanels.entries(rows)
              case pending => Panels.pending(pending)
            MetadataPanels.manifest(row, listed)
      }

  /** What `metadata.json` keeps of the table's past: its earlier files, the moves of the current
    * snapshot, every schema, spec and sort order — and the statistics files it names, which open
    * as files of their format.
    */
  final case class Metadata(table: IcebergTable) extends IcebergNode:
    private def history = IcebergSource.Metadata(table)

    def label(loads: Loads): String = "metadata"
    def title(loads: Loads): String = s"${table.name} · metadata"
    override def tone(loads: Loads): Tone = Tone.Accent
    def needs(loads: Loads): List[Source[?]] = List(history)
    override def feeds(loads: Loads): Option[Source[?]] = Some(history)
    override def isExpandable(loads: Loads): Boolean = loads.loaded(history).forall(_.statisticsFiles.nonEmpty)
    override def children(loads: Loads): List[Node] =
      loads.loaded(history).fold(Nil)(_.statisticsFiles.map(file => StatisticsFile(table, file.path)))
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, history)(MetadataPanels.metadata)

  /** A statistics file `metadata.json` names: Puffin sketches for a snapshot, or a partition
    * statistics table — a Parquet file, read as any other.
    */
  final case class StatisticsFile(table: IcebergTable, path: String) extends IcebergNode:
    private def history = IcebergSource.Metadata(table)
    private def found(loads: Loads) =
      loads.loaded(history).flatMap(h => h.statisticsFiles.find(_.path == path).map(h -> _))
    private def opened(loads: Loads): Option[File] =
      found(loads).flatMap((_, file) => table.open(file.format, path, table.metadataHints(file.size)))

    def label(loads: Loads): String = path.substring(path.lastIndexOf('/') + 1)
    def title(loads: Loads): String = s"${table.name} · ${label(loads)}"
    override def hint(loads: Loads): Option[String] =
      found(loads)
        .map { (history, file) =>
          (List(file.kind).filter(_ != "statistics") :::
            List("not current").filterNot(_ => history.currentSnapshotId.contains(file.snapshotId))).mkString(" · ")
        }
        .filter(_.nonEmpty)
    override def tone(loads: Loads): Tone = Tone.Path
    def needs(loads: Loads): List[Source[?]] = history :: opened(loads).fold(Nil)(_.needs(loads))
    override def feeds(loads: Loads): Option[Source[?]] = opened(loads).flatMap(_.feeds(loads))
    override def isExpandable(loads: Loads): Boolean = opened(loads).exists(_.feeds(loads).isDefined)
    override def children(loads: Loads): List[Node] = opened(loads).fold(Nil)(_.parts(loads))
    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, history)(MetadataPanels.statisticsFile(_, path, opened(loads).fold(Nil)(_.tabs(loads))))

  /** The table's location against its metadata: orphans, missing files (R16). A report only. */
  final case class Storage(table: IcebergTable) extends IcebergNode:
    private def scan = IcebergSource.StorageScan(table)

    def label(loads: Loads): String = "storage"
    def title(loads: Loads): String = s"${table.name} · storage"
    override def tone(loads: Loads): Tone = Tone.Accent
    def needs(loads: Loads): List[Source[?]] = List(scan)
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, scan)(MetadataPanels.storage)

  final case class Refs(table: IcebergTable) extends IcebergNode:
    private def refs = IcebergSource.Refs(table)

    def label(loads: Loads): String = "refs"
    def title(loads: Loads): String = s"${table.name} · refs"
    override def tone(loads: Loads): Tone = Tone.Accent
    def needs(loads: Loads): List[Source[?]] = List(refs)
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, refs)(IcebergPanels.refs)
