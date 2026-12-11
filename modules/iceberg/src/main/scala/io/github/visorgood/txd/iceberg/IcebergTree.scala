// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*

/** Iceberg behind the table format axis: opens what an Iceberg catalog resolved. */
object IcebergFormat extends TableFormat:

  val name = "iceberg"

  def open(ref: TableRef, session: Session): TableReader = ref match
    case loaded: IcebergTableRef => IcebergTable(loaded, session)
    // The one downcast on this axis: a reference is opened by the format that made it.
    case other => throw IllegalArgumentException(s"${other.name.toString} was not loaded by an Iceberg catalog")

/** An Iceberg table, opened: what its nodes read, and the way down into its files. */
final class IcebergTable(val ref: IcebergTableRef, val session: Session) extends TableReader:

  /** As a person types it: `prod.events.clicks`. */
  def name: String = ref.name.toString

  /** The table as the catalog loaded it. */
  def loaded: org.apache.iceberg.Table = ref.table

  def root: Node = IcebergNode.Table(this)

  /** The table's own FileIO, which every file below is read through. */
  lazy val storage: Storage = FileIOStorage(loaded.io)

  /** The file as its format reads it, when this build has a reader for that format.
    *
    * The format is a name, not a closed set — Iceberg's file formats are pluggable since 1.11 —
    * so a file in one this build does not know is shown as a file and nothing below it.
    */
  def openFile(row: FileRow): Option[File] =
    session.registry.fileFormat(row.format).map(_.open(storage, row.path, hints(row), session))

  /** What the table knows about the file: its columns' names and types now, by field id — the
    * only way Iceberg finds a column — and the file's size, so the store is not asked for it.
    */
  private def hints(row: FileRow): FileHints =
    FileHints(
      columns = row.columns.map(column => ColumnHint(Some(column.fieldId), None, column.name, column.typeName)),
      size = Some(row.fileSizeInBytes)
    )

  def failure(error: Throwable): List[String] = session.failure(error, name)

/** The reads below an Iceberg table, each a [[Source]] the explorer can run.
  *
  * Description, history and refs come from the metadata the catalog already sent; only the file
  * listing plans a scan and reads manifests.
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

/** A place below an Iceberg table. Each kind answers for itself; nothing matches on the kind. */
sealed trait IcebergNode extends Node:
  def table: IcebergTable

  protected def files: IcebergSource.Files = IcebergSource.Files(table)
  protected def loadedFiles(loads: Loads): Option[TableFiles] = loads.loaded(files)

object IcebergNode:

  /** The table: its description, and three ways down — its files, its history, its refs. */
  final case class Table(table: IcebergTable) extends IcebergNode:
    private def description = IcebergSource.Description(table)

    def label(loads: Loads): String = table.ref.name.name
    def title(loads: Loads): String = table.name
    def needs(loads: Loads): List[Source[?]] = List(description)
    override def isExpandable(loads: Loads): Boolean = true
    override def children(loads: Loads): List[Node] = List(Partitions(table), Snapshots(table), Refs(table))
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
    override def isExpandable(loads: Loads): Boolean = opened(loads).isDefined
    override def children(loads: Loads): List[Node] = opened(loads).fold(Nil)(_.parts(loads))

    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, files)(IcebergPanels.file(_, path, opened(loads).fold(Nil)(_.tabs(loads))))

  final case class Snapshots(table: IcebergTable) extends IcebergNode:
    private def history = IcebergSource.History(table)

    def label(loads: Loads): String = "snapshots"
    def title(loads: Loads): String = s"${table.name} · snapshots"
    override def tone(loads: Loads): Tone = Tone.Accent
    def needs(loads: Loads): List[Source[?]] = List(history)
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, history)(IcebergPanels.history)

  final case class Refs(table: IcebergTable) extends IcebergNode:
    private def refs = IcebergSource.Refs(table)

    def label(loads: Loads): String = "refs"
    def title(loads: Loads): String = s"${table.name} · refs"
    override def tone(loads: Loads): Tone = Tone.Accent
    def needs(loads: Loads): List[Source[?]] = List(refs)
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, refs)(IcebergPanels.refs)
