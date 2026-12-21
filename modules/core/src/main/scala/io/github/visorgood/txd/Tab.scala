// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

/** What a panel shows, as values: tabs of sections of cells, each cell with a tone.
  *
  * The contract by which a format says how its own things look – only Iceberg knows what a
  * snapshot is worth showing, only Parquet what a row group is. Values, not a UI: a tone says
  * what a piece of text *is* – a heading, a type, a path, a bad sign – and the screen alone
  * decides which colour that is, so a panel can be checked as plain text. How a tab is laid out
  * at a given width is `explore`'s business, not this module's – but for prose, which wraps, and
  * whose lines whoever scrolls has to count (`Wrapped.at`).
  */
/** One view of a node. A node with a single tab shows no tab bar. */
final case class Tab(name: String, sections: List[Section]):

  /** Lines the tab takes at a width: prose wraps, and nothing else does. */
  def height(width: Int): Int = sections.map(_.height(width)).sum + (sections.size - 1).max(0)

  /** Lines the tab takes with nothing wrapped: the fewest it ever takes. */
  def height: Int = height(Int.MaxValue)

/** A block of the tab, separated from the next by a blank line. */
enum Section:

  /** Label–value pairs under a heading: `records   600`. */
  case Facts(title: String, note: String, rows: List[Fact])

  /** A table with a header row. Columns are sized to their content, then shrunk if they must. */
  case Grid(title: String, note: String, columns: List[Column], rows: List[List[Cell]])

  /** Lines as they are: a message, a failure, an explanation. */
  case Text(lines: List[List[Cell]])

  /** Lines that wrap at the width they are laid out at: a check told in labelled rows. */
  case Prose(lines: List[Wrapped])

  def height(width: Int): Int = this match
    case Facts(title, note, rows) => Section.heading(title, note, width).size + rows.size
    case Grid(title, note, _, rows) => Section.heading(title, note, width).size + 1 + rows.size
    case Text(lines) => lines.size
    case Prose(lines) => lines.map(_.at(width).size).sum

  def height: Int = height(Int.MaxValue)

object Section:
  def text(cells: Cell*): Text = Text(List(cells.toList))

  /** A title on a line of its own, and what is said of it under it, wrapped at the width. */
  def heading(title: String, note: String, width: Int): List[List[Cell]] =
    if title.isEmpty then Nil
    else List(Cell(title, Tone.Heading)) :: (if note.isEmpty then Nil else Wrapped(Nil, List(Cell.dim(note))).at(width))

  /** A section's title, and under it a line in place of its content: `none`, `unsorted`. As in
    * every section, the title has a line of its own.
    */
  def titled(title: String, line: String, tone: Tone = Tone.Dim): Text =
    Text(List(List(Cell(title, Tone.Heading)), List(Cell(line, tone))))

/** A line that wraps: `lead` once, then `text` word by word, each line after the first indented
  * as far as `lead` is long – `  what     ` and a sentence under it.
  */
final case class Wrapped(lead: List[Cell], text: List[Cell] = Nil):

  /** The line laid out at a width. Text is never wrapped narrower than [[Wrapped.Narrowest]]:
    * what is wider than the pane is cut there, as any line is.
    */
  def at(width: Int): List[List[Cell]] =
    val indent = lead.map(_.text.length).sum
    if text.isEmpty then List(lead)
    else
      Wrapped.cells(text, (width - indent).max(Wrapped.Narrowest)).zipWithIndex.map { (line, i) =>
        (if i == 0 then lead else List(Cell(" " * indent))) ::: line
      }

object Wrapped:
  val Narrowest = 24

  /** Words into lines of at most `width`; a word longer than that has a line of its own. A number
    * is one word, though `Render.count` groups its digits with spaces: `19 084` is not broken.
    */
  def wrap(text: String, width: Int): List[String] = cells(List(Cell(text)), width).map(_.map(_.text).mkString)

  /** Cells into lines of at most `width`, word by word, each word keeping its cell's tone. */
  def cells(cells: List[Cell], width: Int): List[List[Cell]] =
    val words = cells.flatMap(cell =>
      protect(cell.text).split(' ').toList.filter(_.nonEmpty).map(word => Cell(word.replace('\u00a0', ' '), cell.tone))
    )
    val lines = words.foldLeft(List.empty[(Int, List[Cell])]) {
      case (Nil, word) => List(word.text.length -> List(word))
      case ((length, line) :: done, word) if length + 1 + word.text.length <= width =>
        (length + 1 + word.text.length, Cell(s" ${word.text}", word.tone) :: line) :: done
      case (lines, word) => (word.text.length, List(word)) :: lines
    }
    if lines.isEmpty then List(Nil) else lines.reverse.map((_, line) => merged(line.reverse))

  /** Neighbouring cells of one tone as one. */
  private def merged(cells: List[Cell]): List[Cell] =
    cells.foldRight(List.empty[Cell]) {
      case (cell, next :: rest) if next.tone == cell.tone => Cell(cell.text + next.text, cell.tone) :: rest
      case (cell, rest) => cell :: rest
    }

  // A number's groups of digits, and a number and its unit, are held together: `19 084`, `4 d 4 h`,
  // `124.2 MiB`, `30 %`.
  private val Unbroken = "(\\d) (?=\\d{3}\\b|(?:d|h|min|s|ms|B|KiB|MiB|GiB|TiB|PiB|%)(?![\\w-]))".r

  private def protect(text: String): String = Unbroken.replaceAllIn(text, m => m.group(1) + "\u00a0")

final case class Fact(label: String, value: List[Cell])

object Fact:
  def apply(label: String, value: Cell*): Fact = Fact(label, value.toList)

final case class Cell(text: String, tone: Tone = Tone.Plain)

object Cell:
  val Dash: Cell = Cell("–", Tone.Dim)

  def number(value: Long): Cell = Cell(Render.count(value), Tone.Number)
  def bytes(value: Long): Cell = Cell(Render.bytes(value), Tone.Number)
  def dim(text: String): Cell = Cell(text, Tone.Dim)

  /** A horizontal bar, `value` against `max`, in eighths of a character: `█████▍`. */
  def bar(value: Long, max: Long, width: Int = 10): Cell =
    if max <= 0 || value <= 0 then Cell("")
    else
      val eighths = (value.toDouble / max.toDouble * width * 8).round.toInt.max(1)
      Cell("█" * (eighths / 8) + Partial.lift(eighths % 8 - 1).getOrElse(""), Tone.Bar)

  private val Partial = Vector("▏", "▎", "▍", "▌", "▋", "▊", "▉")

/** What a piece of text is. `Tui` maps each to a style.
  *
  * `Accent` marks what is worth noticing and asks nothing – `current`, a ref, where to look –
  * and `Warn` what asks for attention, or a fix; `Bar` is a histogram's bars.
  */
enum Tone:
  case Plain, Dim, Heading, Name, Number, Type, Path, Accent, Bar, Good, Warn, Bad

enum Align:
  case Left, Right

/** Which end of a value to give up when its column has to shrink.
  *
  * A path keeps its end – the file name is what tells files apart – and anything else keeps its
  * start; a file name keeps both, since the files of one write share their ends. A column that
  * does not shrink is never cut: numbers and ids are useless half-shown.
  */
enum Shrink:
  case Never, KeepStart, KeepEnd, Middle

/** A grid's column. The first names the row, so it gives up its width last: other shrinking
  * columns go down first, and an `optional` one – bars, a constant – is left out when the grid
  * still does not fit. `min` keeps another column readable the same way.
  */
final case class Column(
    header: String,
    align: Align = Align.Left,
    shrink: Shrink = Shrink.Never,
    optional: Boolean = false,
    min: Int = 0
)
