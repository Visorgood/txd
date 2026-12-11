// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

/** What a panel shows, as values: tabs of sections of cells, each cell with a tone.
  *
  * The contract by which a format says how its own things look — only Iceberg knows what a
  * snapshot is worth showing, only Parquet what a row group is. Values, not a UI: a tone says
  * what a piece of text *is* — a heading, a type, a path, a bad sign — and the screen alone
  * decides which colour that is, so a panel can be checked as plain text. How a tab is laid out
  * at a given width is `explore`'s business, not this module's.
  */
/** One view of a node. A node with a single tab shows no tab bar. */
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
