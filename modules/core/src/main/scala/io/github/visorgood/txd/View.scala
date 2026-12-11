// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

/** What the details pane shows, as values: tabs of sections of cells, each cell with a tone.
  *
  * No TamboUI here. A tone says what a piece of text *is* — a heading, a type, a path, a bad
  * sign — and `Tui` alone decides which colour that is, so the palette lives in one place and a
  * panel can be checked as plain text. The layout below is pure for the same reason: given a
  * width, a tab becomes lines of styled runs, and `Tui` only paints them.
  */
final case class Panel(title: String, tabs: List[Tab])

/** One view of a node. A panel with a single tab shows no tab bar. */
final case class Tab(name: String, sections: List[Section]):

  /** Lines the tab takes, whatever the width: nothing wraps, so this is fixed by the content. */
  def height: Int = sections.map(_.height).sum + (sections.size - 1).max(0)

/** A block of the tab, separated from the next by a blank line. */
enum Section:

  /** Label–value pairs under a heading: `records   600`. */
  case Facts(title: String, note: String, rows: List[Fact])

  /** A table with a header row. Columns are sized to their content, then shrunk if they must. */
  case Grid(title: String, note: String, columns: List[Column], rows: List[List[Cell]])

  /** Lines as they are: a message, a failure, an explanation. */
  case Text(lines: List[List[Cell]])

  def height: Int = this match
    case Facts(title, _, rows) => titled(title) + rows.size
    case Grid(title, _, _, rows) => titled(title) + 1 + rows.size
    case Text(lines) => lines.size

  private def titled(title: String) = if title.isEmpty then 0 else 1

object Section:
  def text(cells: Cell*): Text = Text(List(cells.toList))

final case class Fact(label: String, value: List[Cell])

object Fact:
  def apply(label: String, value: Cell*): Fact = Fact(label, value.toList)

final case class Cell(text: String, tone: Tone = Tone.Plain)

object Cell:
  val Dash: Cell = Cell("—", Tone.Dim)

  def number(value: Long): Cell = Cell(Render.count(value), Tone.Number)
  def bytes(value: Long): Cell = Cell(Render.bytes(value), Tone.Number)
  def dim(text: String): Cell = Cell(text, Tone.Dim)

  /** A horizontal bar, `value` against `max`, in eighths of a character: `█████▍`. */
  def bar(value: Long, max: Long, width: Int = 10): Cell =
    if max <= 0 || value <= 0 then Cell("")
    else
      val eighths = (value.toDouble / max.toDouble * width * 8).round.toInt.max(1)
      Cell("█" * (eighths / 8) + Partial.lift(eighths % 8 - 1).getOrElse(""), Tone.Accent)

  private val Partial = Vector("▏", "▎", "▍", "▌", "▋", "▊", "▉")

/** What a piece of text is. `Tui` maps each to a style. */
enum Tone:
  case Plain, Dim, Heading, Name, Number, Type, Path, Accent, Good, Warn, Bad

enum Align:
  case Left, Right

/** Which end of a value to give up when its column has to shrink.
  *
  * A path keeps its end — the file name is what tells files apart — and anything else keeps its
  * start. A column that does not shrink is never cut: numbers and ids are useless half-shown.
  */
enum Shrink:
  case Never, KeepStart, KeepEnd

final case class Column(header: String, align: Align = Align.Left, shrink: Shrink = Shrink.Never)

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
