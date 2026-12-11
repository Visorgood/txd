// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

import io.github.visorgood.txd.*

/** What the details pane shows: the selected node's title and its tabs.
  *
  * No TamboUI here. The layout below is pure: given a width, a tab becomes lines of toned runs,
  * and `Tui` only paints them, so every panel can be tested as plain text.
  */
final case class Panel(title: String, tabs: List[Tab])

object View:

  /** A line of the laid-out tab: runs of text, each in its tone. */
  type Line = List[Cell]

  private val Gap = "  "
  private val Indent = "  "

  /** The narrowest a shrinking column gets: room for a few characters and the ellipsis. */
  private val MinWidth = 8

  def lines(tab: Tab, width: Int): Vector[Line] =
    tab.sections
      .map(section(_, width))
      .reduceLeftOption((above, below) => (above :+ Nil) ++ below)
      .getOrElse(Vector.empty)

  private def section(section: Section, width: Int): Vector[Line] = section match
    case Section.Facts(title, note, rows) =>
      val labelWidth = rows.map(_.label.length).maxOption.getOrElse(0)
      heading(title, note) ++ rows.map { fact =>
        val label = Cell(Indent + fact.label.padTo(labelWidth, ' ') + Gap, Tone.Dim)
        fit(label :: fact.value, width)
      }
    case Section.Grid(title, note, columns, rows) =>
      val widths = columnWidths(columns, rows, width - Indent.length)
      val header = Indent + columns.zip(widths).map((column, w) => pad(column.header, w, column.align)).mkString(Gap)
      heading(title, note) ++ Vector(List(Cell(header.stripTrailing, Tone.Dim))) ++ rows.map(row(columns, widths, _))
    case Section.Text(lines) =>
      lines.toVector.map(line => fit(line, width))

  private def heading(title: String, note: String): Vector[Line] =
    if title.isEmpty then Vector.empty
    else if note.isEmpty then Vector(List(Cell(title, Tone.Heading)))
    else Vector(List(Cell(title, Tone.Heading), Cell(Gap + note, Tone.Dim)))

  private def row(columns: List[Column], widths: List[Int], cells: List[Cell]): Line =
    val laid = columns.zip(widths).zip(cells.padTo(columns.size, Cell(""))).map { case ((column, w), cell) =>
      cell.copy(text = pad(cut(cell.text, w, column.shrink), w, column.align))
    }
    // The separators are plain runs of their own, so a tone never bleeds into the gap.
    val runs = laid.zipWithIndex.flatMap((cell, i) => if i == 0 then List(cell) else List(Cell(Gap), cell))
    Cell(Indent) :: trimEnd(runs)

  /** Natural widths, then shrunk from the widest shrinkable column down until the grid fits.
    *
    * Taking from the widest first evens the shrinkable columns out rather than starving one,
    * which keeps two long columns — a path and a value, say — both partly readable.
    */
  private[txd] def columnWidths(columns: List[Column], rows: List[List[Cell]], width: Int): List[Int] =
    val natural = columns.zipWithIndex.map { (column, i) =>
      (column.header.length :: rows.map(_.lift(i).fold(0)(_.text.length))).max
    }
    val floor = columns
      .zip(natural)
      .map((column, w) => if column.shrink == Shrink.Never then w else w.min(MinWidth.max(column.header.length)))
    val total = (widths: List[Int]) => widths.sum + Gap.length * (widths.size - 1).max(0)
    @annotation.tailrec
    def shrink(widths: List[Int]): List[Int] =
      if total(widths) <= width then widths
      else
        val candidates = widths.indices.filter(i => widths(i) > floor(i))
        if candidates.isEmpty then widths
        else
          val widest = candidates.maxBy(widths)
          shrink(widths.updated(widest, widths(widest) - 1))
    shrink(natural)

  private def pad(text: String, width: Int, align: Align): String = align match
    case Align.Left => text.padTo(width, ' ')
    case Align.Right => " " * (width - text.length).max(0) + text

  private[txd] def cut(text: String, width: Int, shrink: Shrink): String =
    if text.length <= width then text
    else
      shrink match
        case Shrink.Never => text
        case Shrink.KeepStart => text.take(width - 1) + "…"
        case Shrink.KeepEnd => "…" + text.takeRight(width - 1)

  /** A line too wide for the pane gives up the end of its last run — or the start, for a path. */
  private def fit(line: Line, width: Int): Line =
    val length = line.map(_.text.length).sum
    if length <= width || line.isEmpty then line
    else
      val last = line.last
      val room = width - (length - last.text.length)
      if room < MinWidth then line
      else
        val shrink = if last.tone == Tone.Path then Shrink.KeepEnd else Shrink.KeepStart
        line.init :+ last.copy(text = cut(last.text, room, shrink))

  /** No trailing blanks, so a frame compared as text is not sensitive to padding. */
  private def trimEnd(runs: List[Cell]): List[Cell] =
    runs.reverse.dropWhile(_.text.isBlank) match
      case Nil => Nil
      case last :: earlier => (last.copy(text = last.text.stripTrailing) :: earlier).reverse

  /** A line as plain text, for tests and for anything that cannot show colour. */
  def plain(line: Line): String = line.map(_.text).mkString

  /** A whole panel as plain text, the way the CLI prints it: the title, then every section of
    * every tab in turn, laid out with no width to fit, `limit` keeping the first rows of each
    * grid (0 keeps them all).
    *
    * The tabs are the ones the TUI shows, so a format writes its panels once and both ends read
    * them (docs/architecture.md, decision 7).
    */
  def text(panel: Panel, limit: Int = 0): List[String] =
    val sections = panel.tabs.flatMap(_.sections).map {
      case grid: Section.Grid if limit > 0 && grid.rows.size > limit =>
        plainLines(grid.copy(rows = grid.rows.take(limit))) ::: Render.limitNote(grid.rows.size, limit).toList
      case section => plainLines(section)
    }
    Render.sections(List(panel.title).filter(_.nonEmpty) :: sections)

  private def plainLines(section: Section): List[String] =
    lines(Tab("", List(section)), Int.MaxValue).toList.map(plain)
