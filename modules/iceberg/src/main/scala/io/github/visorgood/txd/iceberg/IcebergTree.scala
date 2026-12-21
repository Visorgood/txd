// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*

import java.time.{Duration, Instant}

/** Iceberg behind the table format axis: opens a table from its metadata where it is. A table an
  * Iceberg catalog loaded comes already open ([[IcebergTableRef.preopened]]).
  */
object IcebergFormat extends TableFormat:

  val name = "iceberg"

  def open(ref: LocatedTableRef, session: Session): TableReader =
    IcebergTable(IcebergPath.load(ref, session), session)

  override def detect(storage: Storage, location: String): Boolean = IcebergPath.detect(storage, location)

  /** Where Iceberg keeps field ids in the file formats that have none of their own, under the
    * keys those formats' readers name in [[FileHints.properties]]. ORC: in each type's attribute
    * `iceberg.id` (`ORCSchemaUtil.ICEBERG_ID_ATTRIBUTE`, package-private in iceberg-orc).
    */
  val FileProperties: Map[String, String] = Map("orc.field-id-attribute" -> "iceberg.id")

/** An Iceberg table, opened: what its nodes read, and the way down into its files. */
final class IcebergTable(val ref: IcebergTableRef, val session: Session) extends TableReader:

  /** As a person types it: `prod.events.clicks`. */
  def name: String = ref.name.toString

  /** The table as the catalog loaded it. */
  def loaded: org.apache.iceberg.Table = ref.table

  /** What every read of this table shares, built once: see [[TableContext]]. */
  lazy val context: TableContext = TableContext(loaded)

  def root: Node = IcebergNode.Table(this)

  override def health: Option[Node] = Some(IcebergNode.Health(this))

  /** What every file below is read through: the table's own FileIO, which holds what the catalog
    * vended; for a table found by path, the store the tool opened itself.
    *
    * Local files go through the tool's local store either way. They need nothing a catalog could
    * vend, and Hadoop's local file system – what Iceberg's `HadoopFileIO` reads them with – starts
    * a process per file it lists, to read the file's permissions: over a minute for a table of
    * twenty thousand files, where `java.nio` takes a second.
    */
  lazy val storage: Storage = loaded.io match
    case adapted: StorageFileIO => adapted.storage
    case io =>
      session.registry
        .storageFor("file")
        .fold(FileIOStorage(io))(local => LocalFirst(local.open(Map.empty), FileIOStorage(io)))

  /** The file as its format reads it, when this build has a reader for that format.
    *
    * The format is a name, not a closed set – Iceberg's file formats are pluggable since 1.11 –
    * so a file in one this build does not know is shown as a file and nothing below it.
    */
  def openFile(row: FileRow): Option[File] = open(row.format, row.path, hints(row))

  /** Any file of the table's, by its format's name; nothing when this build has no reader for it. */
  def open(format: String, path: String, hints: FileHints): Option[File] =
    session.registry.fileFormat(format).map(_.open(storage, path, hints, session))

  /** What the table knows of a file of its own metadata – a statistics file: the columns its
    * blobs name by field id, and its size.
    */
  def metadataHints(size: Long): FileHints = FileHints(columns = Decode.columns(loaded), size = Some(size))

  /** What the table knows about the file: its columns' names and types now, by field id – the
    * only way Iceberg finds a column – with the metrics the manifest keeps for each, the file's
    * size, so the store is not asked for it, and its record count; and where Iceberg keeps field
    * ids in a format with none of its own.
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
      properties = IcebergFormat.FileProperties,
      records = Some(row.recordCount)
    )

  def failure(error: Throwable): Failure = session.failure(error, name)

/** The reads below an Iceberg table, each a [[Source]] the explorer can run.
  *
  * Description, history, refs and the metadata log come from the metadata the catalog already
  * sent. The rest go deeper: a manifest list, manifests, or – for storage – a listing of the
  * table's whole location.
  */
sealed trait IcebergSource[A] extends Source[A]:
  def table: IcebergTable
  def failure(error: Throwable): Failure = table.failure(error)

object IcebergSource:

  final case class Description(table: IcebergTable) extends IcebergSource[TableDescription]:
    def fetch(): TableDescription = MetadataReads.describe(table.context, table.name)

  final case class History(table: IcebergTable) extends IcebergSource[List[SnapshotRow]]:
    def fetch(): List[SnapshotRow] = MetadataReads.snapshots(table.context)

  final case class Refs(table: IcebergTable) extends IcebergSource[List[RefRow]]:
    def fetch(): List[RefRow] = MetadataReads.refs(table.context)

  /** What `metadata.json`, its snapshots and the current manifest list say of the table's health (R17). */
  final case class Health(table: IcebergTable) extends IcebergSource[HealthFacts]:
    def fetch(): HealthFacts = HealthReads.facts(table.context, table.name, System.currentTimeMillis)

  /** The current snapshot's partitions, summed up: one planning pass per table, no files kept. */
  final case class Partitions(table: IcebergTable) extends IcebergSource[PartitionIndex]:
    def fetch(): PartitionIndex = PartitionReads.partitions(table.context)

  /** One partition's files, without column metrics: read when it is selected or opened. */
  final case class Partition(table: IcebergTable, key: PartitionKey) extends IcebergSource[PartitionFiles]:
    def fetch(): PartitionFiles = PartitionReads.files(table.context, key)

  /** One file's column metrics, from the manifest that lists it: read when it is selected. */
  final case class FileMetrics(table: IcebergTable, manifest: String, key: PartitionKey, ref: String)
      extends IcebergSource[List[ColumnMetrics]]:
    def fetch(): List[ColumnMetrics] = PartitionReads.metrics(table.context, manifest, key, ref)

  /** One snapshot in full: its manifest list, and the manifests it wrote. */
  final case class Snapshot(table: IcebergTable, snapshotId: Long) extends IcebergSource[SnapshotDetail]:
    def fetch(): SnapshotDetail = ManifestReads.snapshot(table.context, snapshotId)

  /** The current snapshot's manifest list. */
  final case class Manifests(table: IcebergTable) extends IcebergSource[Option[ManifestList]]:
    def fetch(): Option[ManifestList] = ManifestReads.current(table.context)

  final case class ManifestEntries(table: IcebergTable, path: String) extends IcebergSource[Vector[ManifestEntryRow]]:
    def fetch(): Vector[ManifestEntryRow] = ManifestReads.entries(table.context, path)

  /** What `metadata.json` keeps of the table's past. */
  final case class Metadata(table: IcebergTable) extends IcebergSource[MetadataHistory]:
    def fetch(): MetadataHistory = MetadataReads.history(table.context)

  /** The table's location listed, against everything its metadata names: every manifest of
    * every snapshot is read. Run only when asked for, and given up when the user moves on.
    */
  final case class StorageScan(table: IcebergTable) extends IcebergSource[StorageReport]:
    def fetch(): StorageReport = StorageReads.report(table.context, table.storage, Instant.now, StorageScan.OlderThan)

  object StorageScan:
    /** What Iceberg's own orphan-file action waits before it calls a file an orphan. */
    val OlderThan: Duration = Duration.ofDays(3)

/** A place below an Iceberg table. Each kind answers for itself; nothing matches on the kind. */
sealed trait IcebergNode extends Node:
  def table: IcebergTable

  protected def index: IcebergSource.Partitions = IcebergSource.Partitions(table)
  protected def loadedIndex(loads: Loads): Option[PartitionIndex] = loads.loaded(index)

  /** A partition's summary, once the index has answered. */
  protected def summary(loads: Loads, key: PartitionKey): Option[PartitionSummary] =
    loadedIndex(loads).flatMap(_.byKey.get(key))

  /** Where a partition's files come from: its key says all that is needed to find them. */
  protected def filesOf(key: PartitionKey): IcebergSource.Partition = IcebergSource.Partition(table, key)

  /** What is below a prefix: the next field's values, a whole partition as its own node – or an
    * unpartitioned spec's one partition.
    */
  protected def below(index: PartitionIndex, prefix: PartitionPrefix): List[Node] =
    index.levels.get(prefix) match
      case Some(groups) =>
        groups.toList.map(group =>
          group.key.fold[Node](IcebergNode.PartitionLevel(table, group.prefix))(IcebergNode.Partition(table, _))
        )
      case None =>
        index.partitions.toList
          .filter(p => p.key.specId == prefix.specId && p.key.isUnpartitioned)
          .map(p => IcebergNode.Partition(table, p.key))

object IcebergNode:

  /** The table: its description, and the ways down, in the order Iceberg's layers stack –
    * `metadata.json`, the snapshots it lists, their manifests, the files those list by partition,
    * and storage under it all – then the refs that name snapshots.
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

  /** The table's health (R17): what it declares, against what its metadata, its manifest list and
    * one planning pass say – the pass the partitions share, so going from one to the other reads
    * nothing again.
    */
  final case class Health(table: IcebergTable) extends IcebergNode:
    private def facts = IcebergSource.Health(table)

    def label(loads: Loads): String = "health"
    def title(loads: Loads): String = s"${table.name} · health"
    override def tone(loads: Loads): Tone = Tone.Accent
    private def storage = IcebergSource.StorageScan(table)

    // The storage listing is read only when `storage` is opened: a health that read it would list
    // every table it is opened on. Once it is there, health says what it found missing.
    def needs(loads: Loads): List[Source[?]] = List(facts, index) ::: loads(storage).map(_ => storage).toList
    def tabs(loads: Loads): List[Tab] = HealthTabs.tabs(table.name, loads(facts), loads(index), loads(storage))

  /** The current snapshot's partitions, as Iceberg's `partitions` table sums them, a field at a
    * time: a day, then the countries of that day. Under each spec first, once files are under
    * two. Their files are read one partition at a time, when it is selected (decision 6).
    */
  final case class Partitions(table: IcebergTable) extends IcebergNode:
    def label(loads: Loads): String = "partitions"
    def title(loads: Loads): String = s"${table.name} · partitions"
    override def tone(loads: Loads): Tone = Tone.Accent
    def needs(loads: Loads): List[Source[?]] = List(index)
    override def feeds(loads: Loads): Option[Source[?]] = Some(index)
    override def isExpandable(loads: Loads): Boolean = true

    override def children(loads: Loads): List[Node] =
      loadedIndex(loads).fold(Nil) { found =>
        if found.isEvolved then found.specsWithFiles.toList.map(SpecPartitions(table, _))
        else found.specsWithFiles.headOption.fold(Nil)(spec => below(found, PartitionPrefix(spec, Vector.empty)))
      }

    def tabs(loads: Loads): List[Tab] = Panels.from(loads, index)(IcebergPanels.partitions)

  /** One spec's partitions, once the table has files under two: the same values under two specs
    * are two partitions.
    */
  final case class SpecPartitions(table: IcebergTable, specId: Int) extends IcebergNode:
    private def prefix = PartitionPrefix(specId, Vector.empty)

    def label(loads: Loads): String = s"spec ${specId.toString}"
    def title(loads: Loads): String = s"${table.name} · partitions of spec ${specId.toString}"
    override def hint(loads: Loads): Option[String] = loadedIndex(loads).flatMap(_.specs.get(specId))
    override def tone(loads: Loads): Tone = Tone.Heading
    def needs(loads: Loads): List[Source[?]] = List(index)
    override def feeds(loads: Loads): Option[Source[?]] = Some(index)
    override def isExpandable(loads: Loads): Boolean = true
    override def children(loads: Loads): List[Node] = loadedIndex(loads).fold(Nil)(below(_, prefix))
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, index)(IcebergPanels.level(_, prefix))

  /** The partitions that share their first values: `event_ts_day=2026-09-07`, and below it that
    * day's countries.
    */
  final case class PartitionLevel(table: IcebergTable, prefix: PartitionPrefix) extends IcebergNode:
    private def group(loads: Loads): Option[PartitionGroup] = loadedIndex(loads).flatMap(_.groupAt.get(prefix))

    def label(loads: Loads): String = group(loads).fold("…")(g => s"${g.value.field}=${g.value.value}")

    def title(loads: Loads): String =
      val path = loadedIndex(loads).fold("…")(_.path(prefix))
      s"${table.name} · $path"

    override def tone(loads: Loads): Tone = Tone.Heading
    def needs(loads: Loads): List[Source[?]] = List(index)
    override def feeds(loads: Loads): Option[Source[?]] = Some(index)
    override def isExpandable(loads: Loads): Boolean = true
    override def children(loads: Loads): List[Node] = loadedIndex(loads).fold(Nil)(below(_, prefix))
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, index)(IcebergPanels.level(_, prefix))

  final case class Partition(table: IcebergTable, key: PartitionKey) extends IcebergNode:

    /** Its last value – `country=US` below `event_ts_day=2026-09-07` – once the index has spelled
      * the values out.
      */
    def label(loads: Loads): String =
      if key.isUnpartitioned then "unpartitioned"
      else summary(loads, key).flatMap(_.values.lastOption).fold("…")(value => s"${value.field}=${value.value}")

    def title(loads: Loads): String =
      s"${table.name} · ${if key.isUnpartitioned then "unpartitioned" else summary(loads, key).fold("…")(_.label)}"

    override def tone(loads: Loads): Tone = Tone.Heading
    def needs(loads: Loads): List[Source[?]] = List(index, filesOf(key))
    override def feeds(loads: Loads): Option[Source[?]] = Some(filesOf(key))
    override def isExpandable(loads: Loads): Boolean = true

    override def children(loads: Loads): List[Node] =
      loads.loaded(filesOf(key)).fold(Nil)(_.files.toList.map(file => ContentFile(table, key, file.ref)))

    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, index)(found => IcebergPanels.partition(found, key, loads(filesOf(key))))

  /** A data or delete file: Iceberg's `ContentFile`. What is below it, and the tabs after
    * Iceberg's own, come from its file format – opened once its column metrics are in, since
    * the format checks its own footer against them.
    */
  /** A live file of a partition, by its [[FileRow.ref]]: the vectors of one Puffin file are as many
    * nodes.
    */
  final case class ContentFile(table: IcebergTable, key: PartitionKey, ref: String) extends IcebergNode:
    private def files = filesOf(key)
    private def row(loads: Loads): Option[FileRow] = loads.loaded(files).flatMap(_.byRef.get(ref))

    private def metrics(loads: Loads): Option[IcebergSource.FileMetrics] =
      row(loads).flatMap(_.manifest).map(manifest => IcebergSource.FileMetrics(table, manifest, key, ref))

    /** The row with its metrics, once they are read. */
    private def full(loads: Loads): Option[FileRow] =
      for
        listed <- row(loads)
        source <- metrics(loads)
        read <- loads.loaded(source)
      yield listed.copy(columns = read)

    private def opened(loads: Loads): Option[File] = full(loads).flatMap(table.openFile)

    def label(loads: Loads): String = row(loads).fold {
      val path = ref.replaceFirst("#[0-9]+$", "")
      path.substring(path.lastIndexOf('/') + 1)
    }(_.name)
    def title(loads: Loads): String = s"${table.name} · ${label(loads)}"

    /** A delete file's kind; a deletion vector's also names the one data file it is for. */
    override def hint(loads: Loads): Option[String] = row(loads).filter(_.content.isDelete).map { file =>
      file.referencedDataFile.filter(_ => file.content == Content.DeletionVector) match
        case Some(data) => s"${file.content.tag} for ${data.substring(data.lastIndexOf('/') + 1)}"
        case None => file.content.tag
    }
    override def tone(loads: Loads): Tone = if row(loads).exists(_.content.isDelete) then Tone.Bad else Tone.Plain

    // What the format needs is asked for as soon as the file is selected, not when it is opened:
    // its tabs are part of the file's panel, and selecting is the moment the user asks to see them.
    def needs(loads: Loads): List[Source[?]] =
      index :: files :: metrics(loads).toList ::: opened(loads).fold(Nil)(_.needs(loads))
    override def feeds(loads: Loads): Option[Source[?]] = opened(loads).flatMap(_.feeds(loads))
    // A format whose files have parts says where they come from; a Puffin file has none.
    override def isExpandable(loads: Loads): Boolean = opened(loads).exists(_.feeds(loads).isDefined)
    override def children(loads: Loads): List[Node] = opened(loads).fold(Nil)(_.parts(loads))

    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, index) { found =>
        loads(files) match
          case Some(Loadable.Loaded(listed)) =>
            listed.byRef.get(ref) match
              case None => Panels.single(Section.text(Cell("no longer a live file of the current snapshot", Tone.Warn)))
              case Some(listedRow) =>
                IcebergPanels.file(
                  found,
                  listed,
                  listedRow,
                  metrics(loads).flatMap(loads(_)),
                  opened(loads).fold(Nil)(_.tabs(loads))
                )
          case pending => Panels.single(Panels.pending(pending)*)
      }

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
    override def hint(loads: Loads): Option[String] = row(loads).filter(_.isDelete).map(_.content.label)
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
    * snapshot, every schema, spec and sort order – and the statistics files it names, which open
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
    * statistics table – a Parquet file, read as any other.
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
          (List(file.kind).filter(_ != StatisticsFileRef.Kind.Statistics).map(_.label) :::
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
