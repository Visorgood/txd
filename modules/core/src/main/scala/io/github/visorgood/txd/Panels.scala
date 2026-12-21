// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.Section.{Grid, Text}

/** What every format's panels are built from: loads that have not answered, failures, grids that
  * may be empty, and the formatting of numbers.
  *
  * The panels themselves live with their format; only the shared pieces are here.
  */
object Panels:

  /** The tabs of a load's answer, or a single tab saying it is on its way or why it never came. */
  def from[A](loads: Loads, source: Source[A])(build: A => List[Tab]): List[Tab] =
    loads(source).fold(waiting)(answered(_)(build))

  def answered[A](load: Loadable[A])(build: A => List[Tab]): List[Tab] = load match
    case Loadable.Loaded(value) => build(value)
    case Loadable.Loading => waiting
    case Loadable.Failed(failure) => List(Tab("", List(failed(failure))))

  /** The sections of a pending load, for a tab that keeps its place while it waits. */
  def pending(load: Option[Loadable[?]]): List[Section] = load match
    case Some(Loadable.Failed(failure)) => List(failed(failure))
    case _ => List(Section.text(Cell.dim("loading…")))

  val waiting: List[Tab] = List(Tab("", List(Section.text(Cell.dim("loading…")))))

  /** A failure as the CLI prints it, each line marked bad – but a line that is a path, which, too
    * long for the pane, keeps its end: the file's name.
    */
  def failed(failure: Failure): Section =
    Text(Render.failure.lines(failure).map { line =>
      val text = line.trim
      List(Cell(line, if text.contains('/') && !text.contains(' ') then Tone.Path else Tone.Bad))
    })

  def single(sections: Section*): List[Tab] = List(Tab("", sections.toList))

  /** Rows a long grid shows. A panel sums up; the tree is where every one of a hundred thousand
    * files is walked, and a grid of all of them would take longer to build than to read
    * (decision 6).
    */
  val Shown = 1000

  /** The note of a grid cut at [[Shown]] rows, saying so when it was. */
  def shown(total: Int, note: String): String =
    if total <= Shown then note
    else
      s"the first ${Render.count(Shown.toLong)} of ${Render.count(total.toLong)}${
          if note.isEmpty then "" else s", $note"
        }"

  /** A grid, or a line saying there is nothing to put in one. */
  def gridOr(empty: String)(title: String, note: String, columns: List[Column], rows: List[List[Cell]]): Section =
    if rows.isEmpty then Section.titled(title, empty)
    else Grid(title, note, columns, rows)

  def opt(value: Option[Long]): Cell = value.fold(Cell.Dash)(Cell.number)
  def text(value: Option[String], tone: Tone = Tone.Plain): Cell = value.fold(Cell.Dash)(Cell(_, tone))
  def num(value: Long): Cell = Cell.number(value)

  def right(header: String): Column = Column(header, Align.Right)

  /** The column of bars beside a size: each row's size against the largest in the same grid, so
    * the full bar is that row and the rest are fractions of it. Never a share of a total.
    */
  val bars: Column = Column("VS LARGEST", optional = true)
  def left(header: String): Column = Column(header)

  /** `1.6x`: how much a codec saved. */
  def ratio(uncompressed: Long, compressed: Long): Cell =
    if compressed <= 0 then Cell.Dash else Cell(s"${Render.tenths(uncompressed.toDouble / compressed)}x", Tone.Number)

  def share(part: Long, whole: Long): Cell =
    if whole <= 0 then Cell.Dash else Cell.dim(s"${Render.tenths(100.0 * part / whole)}%")

  /** `1 table`, `2 tables`. */
  def counted(n: Long, one: String, many: String): String = s"${Render.count(n)} ${if n == 1 then one else many}"

  /** A catalog's listing: namespaces and tables, by full name. */
  def listing(entries: List[CatalogEntry]): List[Tab] =
    val namespaces = entries.count(_.isInstanceOf[CatalogEntry.NamespaceEntry])
    val tables = entries.size - namespaces
    val rows = entries.map {
      case entry @ CatalogEntry.NamespaceEntry(_) => List(Cell(entry.fullName, Tone.Accent), Cell.dim(entry.kind))
      case entry @ CatalogEntry.TableEntry(_) => List(Cell(entry.fullName, Tone.Name), Cell.dim(entry.kind))
    }
    single(
      gridOr("empty")(
        "CONTENTS",
        s"${counted(namespaces, "namespace", "namespaces")}, ${counted(tables, "table", "tables")}",
        List(left("NAME"), left("KIND")),
        rows
      )
    )
