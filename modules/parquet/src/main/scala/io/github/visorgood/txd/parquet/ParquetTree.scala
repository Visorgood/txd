// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import io.github.visorgood.txd.*

/** Parquet behind the file format axis. */
object ParquetFormat extends FileFormat:
  val name = "parquet"

  def open(storage: Storage, path: String, hints: FileHints, session: Session): File =
    ParquetFile(storage, path, session)(hints)

/** A Parquet file: its footer, read once, and the row groups and column chunks below it.
  *
  * A value: equal to any other of the same file in the same store, so the footer it reads is a
  * key the explorer finds again from one frame to the next.
  *
  * What the table knows of the file, `hints`, is not part of that: in a second parameter list,
  * which a case class leaves out of `equals` and `hashCode`. It is derived — every column with
  * its counts and bounds, thousands in a wide table — and the file is part of every key below
  * it: each look-up in the loads, each check whether a row group is open, would walk it.
  */
final case class ParquetFile(storage: Storage, path: String, session: Session)(val hints: FileHints) extends File:

  def footer: FooterSource = FooterSource(this)
  def name: String = path.substring(path.lastIndexOf('/') + 1)

  def needs(loads: Loads): List[Source[?]] = List(footer)
  def feeds(loads: Loads): Option[Source[?]] = Some(footer)

  def parts(loads: Loads): List[Node] =
    loads.loaded(footer).fold(Nil)(_.rowGroups.toList.map(group => ParquetNode.RowGroup(this, group.ordinal)))

  /** The Parquet tabs are there from the start, so the tab bar does not jump when the footer
    * arrives; until then they say it is on its way, or why it never came.
    */
  def tabs(loads: Loads): List[Tab] = loads(footer) match
    case Some(Loadable.Loaded(read)) => ParquetPanels.file(read, hints)
    case pending => ParquetPanels.FileTabs.map(Tab(_, Panels.pending(pending)))

/** One Parquet file's footer: shared by the file, its row groups and their column chunks. */
final case class FooterSource(file: ParquetFile) extends Source[ParquetFooter]:
  def fetch(): ParquetFooter = Parquet.footer(file.storage, file.path, file.hints.size)
  def failure(error: Throwable): List[String] = file.session.failure(error, file.path)

/** One column chunk's page index: read only when the chunk is selected, a few hundred bytes. */
final case class PageIndexSource(file: ParquetFile, chunk: ColumnChunkMeta, rowCount: Long) extends Source[PageIndex]:
  def fetch(): PageIndex = Parquet.pageIndex(file.storage, file.path, chunk, rowCount)
  def failure(error: Throwable): List[String] = file.session.failure(error, file.path)

/** A place inside a Parquet file. Everything here is drawn from the one footer, and a column
  * chunk's pages from its page index.
  */
sealed trait ParquetNode extends Node:
  def file: ParquetFile
  def needs(loads: Loads): List[Source[?]] = List(file.footer)

object ParquetNode:

  /** A row group: Parquet's unit of parallelism and of skipping by statistics. */
  final case class RowGroup(file: ParquetFile, group: Int) extends ParquetNode:
    def label(loads: Loads): String = s"row group ${group.toString}"
    def title(loads: Loads): String = s"${file.name} · ${label(loads)}"
    override def feeds(loads: Loads): Option[Source[?]] = Some(file.footer)
    override def isExpandable(loads: Loads): Boolean = true

    override def children(loads: Loads): List[Node] =
      loads
        .loaded(file.footer)
        .flatMap(_.rowGroups.lift(group))
        .fold(Nil)(_.columns.toList.map(chunk => ColumnChunk(file, group, chunk.path)))

    def tabs(loads: Loads): List[Tab] = Panels.from(loads, file.footer)(ParquetPanels.rowGroup(_, group))

  /** One column of one row group: Parquet's unit of I/O. */
  final case class ColumnChunk(file: ParquetFile, group: Int, column: String) extends ParquetNode:
    def label(loads: Loads): String = column
    def title(loads: Loads): String = s"${file.name} · row group ${group.toString} · $column"
    override def tone(loads: Loads): Tone = Tone.Type

    /** Asked for once the footer says where the index is; never for a chunk without one. */
    private def pageIndex(loads: Loads): Option[PageIndexSource] =
      for
        rowGroup <- loads.loaded(file.footer).flatMap(_.rowGroups.lift(group))
        chunk <- rowGroup.columns.find(_.path == column)
        if chunk.offsetIndex.isDefined
      yield PageIndexSource(file, chunk, rowGroup.rowCount)

    override def needs(loads: Loads): List[Source[?]] = file.footer :: pageIndex(loads).toList

    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, file.footer) { footer =>
        val pages = pageIndex(loads).fold(ParquetPanels.pages(PageIndex.none)) { source =>
          loads(source) match
            case Some(Loadable.Loaded(index)) => ParquetPanels.pages(index)
            case pending => Panels.pending(pending)
        }
        ParquetPanels.columnChunk(footer, group, column, file.hints, pages)
      }
