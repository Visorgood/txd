// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import cats.effect.std.{Dispatcher, Queue}
import cats.effect.{IO, Resource}
import dev.tamboui.backend.jline3.JLineBackend
import dev.tamboui.buffer.Buffer
import dev.tamboui.layout.{Constraint, Layout, Rect}
import dev.tamboui.style.{Color, Overflow, Style}
import dev.tamboui.terminal.{Frame, Terminal}
import dev.tamboui.text.{Line, Span, Text}
import dev.tamboui.tui.event.{EventParser, KeyCode, KeyEvent}
import dev.tamboui.widgets.block.{Block, BorderType, Borders}
import dev.tamboui.widgets.list.{ListItem, ListState, ListWidget}
import dev.tamboui.widgets.paragraph.Paragraph
import dev.tamboui.widgets.tabs.{Tabs, TabsState}
import fs2.Stream
import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*

import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** The boundary with TamboUI, as `Parquet.scala` is the boundary with parquet-hadoop.
  *
  * Two jobs: turn terminal input into `Msg` values, and turn an `Explorer` into a frame.
  * Nothing else imports `dev.tamboui`, so when its API moves – it is 0.x and says it will – the
  * change stops here. Only the immediate-mode layer is used: TamboUI draws widgets into a buffer
  * and diffs it onto the terminal; the event loop, the state and the threads are ours.
  */
object Tui:

  /** The real terminal: raw mode and the alternate screen for as long as the resource is open. */
  def screen: Resource[IO, Screen] =
    for
      // JLine reports a resize from its own signal thread; the dispatcher is how a plain Java
      // callback hands an effect to the runtime without blocking that thread. Acquired first, so
      // it is released last: a resize between the two releases still finds it open.
      dispatcher <- Dispatcher.sequential[IO]
      backend <- Resource.make(IO.blocking(open()))(release)
      events <- Resource.eval(Queue.unbounded[IO, Msg])
      _ <- Resource.eval(IO(backend.onResize(() => dispatcher.unsafeRunAndForget(events.offer(Msg.Redraw)))))
    yield TerminalScreen(new Terminal(backend), backend, events)

  /** `events` is what the screen itself has to say: that the terminal was resized, and how many
    * lines of the panel now fit – which only a frame knows, and scrolling has to stop at.
    */
  private final class TerminalScreen(terminal: Terminal[JLineBackend], backend: JLineBackend, events: Queue[IO, Msg])
      extends Screen:

    // What the screen keeps from one frame to the next: the tree's scroll offset, which depends
    // on the height of the pane, and the tabs it last laid out. The screen's, not the explorer's.
    private val kept = Kept()

    def messages: Stream[IO, Msg] =
      val keys = Stream
        .repeatEval(IO.blocking(Option(EventParser.readEvent(backend, Explore.PollMs))))
        .unNone
        .collect { case event: KeyEvent => event }
        .map(keyOf)
        .unNone
        .map(Msg.Pressed(_))
      keys.merge(Stream.fromQueueUnterminated(events))

    def draw(state: Explorer): IO[Unit] =
      IO.blocking {
        var fits = (state.viewport, state.panelWidth)
        val _ = terminal.draw(frame => fits = render(frame, state, kept))
        fits
      }.flatMap((lines, width) =>
        if (lines, width) != (state.viewport, state.panelWidth) then events.offer(Msg.Viewport(lines, width))
        else IO.unit
      )

  private def open(): JLineBackend =
    val backend = new JLineBackend()
    try
      backend.enableRawMode()
      backend.enterAlternateScreen()
      backend.hideCursor()
      backend
    catch
      case NonFatal(error) =>
        backend.close()
        throw error

  private def release(backend: JLineBackend): IO[Unit] =
    IO.blocking {
      backend.showCursor()
      backend.leaveAlternateScreen()
      backend.disableRawMode()
      backend.close()
    }

  // ---------------------------------------------------------------- input

  /** The keys as they are: arrows, Enter, Escape, Backspace, Tab and Shift-Tab, and any letter
    * typed. What a letter does – `j` moves, unless a search is being typed – is the explorer's
    * to decide.
    */
  private[txd] def keyOf(event: KeyEvent): Option[Key] =
    event.code match
      // Shift-Tab arrives as TAB with the shift modifier: the terminal sends `ESC [ Z`, and
      // TamboUI's parser decodes it that way rather than as a key code of its own.
      case KeyCode.TAB => Some(if event.hasShift then Key.PreviousTab else Key.NextTab)
      case KeyCode.UP => Some(Key.Up)
      case KeyCode.DOWN => Some(Key.Down)
      case KeyCode.LEFT => Some(Key.Left)
      case KeyCode.RIGHT => Some(Key.Right)
      case KeyCode.ENTER => Some(Key.Enter)
      case KeyCode.HOME => Some(Key.Home)
      case KeyCode.END => Some(Key.End)
      case KeyCode.PAGE_UP => Some(Key.PageUp)
      case KeyCode.PAGE_DOWN => Some(Key.PageDown)
      case KeyCode.ESCAPE => Some(Key.Escape)
      case KeyCode.BACKSPACE => Some(Key.Backspace)
      case KeyCode.CHAR if event.isCtrlC => Some(Key.Quit)
      case KeyCode.CHAR if !event.hasCtrl && !event.hasAlt && Character.isBmpCodePoint(event.codePoint) =>
        Some(Key.Char(event.codePoint.toChar))
      case _ => None

  // ---------------------------------------------------------------- output

  /** What one screen remembers between its frames; a snapshot starts with a fresh one. */
  private[txd] final class Kept:
    val tree: TreeWindow = TreeWindow()

    /** The last tabs laid out, by the tab – by identity, as the panel memo keeps it – and the
      * width: scrolling a long grid does not lay it out again.
      */
    val layouts: Last[(Tab, Int), Laid] = Last[(Tab, Int), Laid](16)((a, b) => (a._1 eq b._1) && a._2 == b._2)

  /** Which rows of the tree are on screen, from one frame to the next: the selection stays in
    * view, and the window moves only when it would leave it.
    */
  private[txd] final class TreeWindow:
    private var top = 0

    /** The first row to draw, for a pane `height` rows high. */
    def first(selected: Int, rows: Int, height: Int): Int =
      if selected < top then top = selected
      else if selected >= top + height then top = selected - height + 1
      top = top.min((rows - height).max(0)).max(0)
      top

  /** One frame: the tree on the left, the selected node's panel on the right, keys at the bottom.
    *
    * Only what fits is built: the tree's rows in view, the panel's lines in view. Everything
    * else waits for a frame that shows it (decision 6).
    */
  private[txd] def render(frame: Frame, state: Explorer, kept: Kept): (Int, Int) =
    val screen = Layout.vertical().constraints(Constraint.fill(), Constraint.length(1)).split(frame.area)
    // Wider than a plain file tree needs: a column chunk sits eight levels deep.
    val panes = Layout.horizontal().constraints(Constraint.percentage(35), Constraint.fill()).split(screen.get(0))
    val rows = state.rows
    val selected = rows.indexWhere(_.node == state.selected).max(0)
    val height = (panes.get(0).height - 2).max(1)
    val first = kept.tree.first(selected, rows.size, height)
    val shown = rows.slice(first, first + height)
    val treeWidth = (panes.get(0).width - 2).max(0)
    val list = new ListState()
    list.select(Integer.valueOf(selected - first))
    frame.renderStatefulWidget(treeWidget(state, shown, treeWidth), panes.get(0), list)
    val fits = renderPanel(frame, state, panes.get(1), kept.layouts)
    // The marker has a place of its own at the right, so a narrow terminal cuts the keys, not it.
    val status = Layout.horizontal().constraints(Constraint.fill(), Constraint.length(Busy.length)).split(screen.get(1))
    frame.renderWidget(statusWidget(state), status.get(0))
    val busy = if state.isLoading then Busy else ""
    frame.renderWidget(
      Paragraph.builder().text(Text.from(Line.from(Span.styled(busy, styleOf(Tone.Accent))))).build(),
      status.get(1)
    )
    fits

  /** Said at the right of the status line while anything is loading. */
  private val Busy = " loading…"

  /** The frame as plain text, one string per row: what a test compares against. */
  private[txd] def snapshot(state: Explorer, width: Int, height: Int): List[String] =
    val buffer = Buffer.empty(Rect.of(width, height))
    val _ = render(Frame.forTesting(buffer), state, Kept())
    List.tabulate(height)(y => (0 until width).map(x => buffer.get(x, y).symbol).mkString.stripTrailing)

  private def treeWidget(state: Explorer, rows: Vector[Row], width: Int): ListWidget =
    ListWidget
      .builder()
      .items(rows.map(row => ListItem.from(rowLine(state, row, width)))*)
      .block(pane("catalog", state.focus == Focus.Tree))
      .highlightStyle(Style.EMPTY.reversed())
      .highlightSymbol("")
      .build()

  private def rowLine(state: Explorer, row: Row, width: Int): Line =
    val node = row.node
    val fold =
      if !state.isExpandable(node) then "  "
      else if state.expanded(node) then "▾ "
      else "▸ "
    val status = state.status(node) match
      case Some(Loadable.Loading) => " …"
      case Some(Loadable.Failed(_)) => " ✗"
      case _ => ""
    val indent = "  " * row.depth + fold
    val (label, hint) = fitted(state.label(node), state.hint(node), width - indent.length - status.length)
    Line.from(
      Span.raw(indent),
      Span.styled(label, treeStyle(state.tone(node))),
      Span.styled(hint, Style.EMPTY.dim()),
      Span.styled(status, Style.EMPTY.dim())
    )

  /** A row's label and hint in `room` columns: the label keeps its first [[LabelKept]] or all of
    * it, and a hint too long for the rest is cut after its first two thirds – the hint is what
    * tells apart the deletion vectors of one Puffin file, whose labels are alike, and a data
    * file's name differs in its task number, near the start. With less room the hint keeps its
    * first word, its kind – `dv` – or, with none, goes.
    */
  private[txd] def fitted(label: String, hint: Option[String], room: Int): (String, String) =
    val rest = room - label.length.min(LabelKept) - Gap.length
    val shown = hint.fold("") { text =>
      val kind = text.takeWhile(_ != ' ')
      if text.length <= rest then s"$Gap$text"
      else if rest >= 16 then
        val tail = (rest - 1) / 3
        s"$Gap${text.take(rest - 1 - tail)}…${text.takeRight(tail)}"
      else if kind.length <= rest then s"$Gap$kind"
      else ""
    }
    (middle(label, room - shown.length), shown)

  private val LabelKept = 16
  private val Gap = "  "

  /** Cut from the middle: Iceberg's file names differ in the middle, and both ends say something. */
  private[txd] def middle(text: String, width: Int): String =
    if text.length <= width || width < 5 then text
    else
      val tail = (width - 1) / 2
      text.take(width - 1 - tail) + "…" + text.takeRight(tail)

  /** The tree's colours: the panel's palette, with containers in bold and no heading in bold. */
  private def treeStyle(tone: Tone): Style = tone match
    case Tone.Path => styleOf(tone).bold()
    case Tone.Heading => Style.EMPTY.fg(Color.CYAN)
    case other => styleOf(other)

  /** The panel's frame, its tab bar when it has more than one tab, and the current tab below.
    * Answers how many lines and columns of the tab fit.
    */
  private def renderPanel(frame: Frame, state: Explorer, area: Rect, layouts: Last[(Tab, Int), Laid]): (Int, Int) =
    val panel = state.panel
    val block = pane(panel.title, state.focus == Focus.Panel)
    frame.renderWidget(block, area)
    val inner = block.inner(area)
    val current = state.currentTab
    val body =
      if panel.tabs.size < 2 then inner
      else
        val parts = Layout.vertical().constraints(Constraint.length(1), Constraint.fill()).split(inner)
        val names = panel.tabs.map(_.name)
        val (from, until) = tabWindow(names.map(_.length), current, parts.get(0).width)
        // What does not fit is marked at its side, so the current tab is always in the bar.
        val bar = Layout
          .horizontal()
          .constraints(
            Constraint.length(if from > 0 then Before.length else 0),
            Constraint.fill(),
            Constraint.length(if until < names.size then After.length else 0)
          )
          .split(parts.get(0))
        val tabs = Tabs
          .builder()
          .titles(names.slice(from, until).map(name => Line.from(Span.raw(name)))*)
          .highlightStyle(Style.EMPTY.fg(Color.CYAN).bold().underlined())
          .divider(Span.styled("│", Style.EMPTY.dim()))
          .padding(" ", " ")
          .build()
        if from > 0 then
          frame.renderWidget(Paragraph.from(Line.from(Span.styled(Before, Style.EMPTY.dim()))), bar.get(0))
        frame.renderStatefulWidget(tabs, bar.get(1), new TabsState(current - from))
        if until < names.size then
          frame.renderWidget(Paragraph.from(Line.from(Span.styled(After, Style.EMPTY.dim()))), bar.get(2))
        parts.get(1)
    panel.tabs.lift(current).foreach { tab =>
      val laid = layouts((tab, body.width))(View.layout(tab, body.width))
      // The explorer keeps scroll within the content; only the frame knows how much of it fits.
      val scroll = state.scroll.min((laid.height - body.height).max(0))
      val shown = laid.slice(scroll, scroll + body.height)
      val paragraph = Paragraph
        .builder()
        .text(Text.from(shown.map(line => Line.from(line.map(span)*)).asJava))
        // Clipped, never wrapped: the panels are tables, and a wrapped table is unreadable.
        .overflow(Overflow.CLIP)
        .build()
      frame.renderWidget(paragraph, body)
    }
    (body.height, body.width)

  /** The marks of tabs out of sight, before the bar and after it: a title's own space sets the
    * first apart.
    */
  private val Before = "‹"
  private val After = " ›"

  /** Which tabs the bar shows, `from` until `until`, at a width: from the first, while the current
    * tab fits; else as far left as lets it in at the right. A title takes its length and a space
    * either side, a divider one, a mark of tabs out of sight its own.
    */
  private[txd] def tabWindow(lengths: List[Int], current: Int, width: Int): (Int, Int) =
    val count = lengths.size
    def fits(from: Int, until: Int) =
      lengths.slice(from, until).map(_ + 2).sum + (until - from - 1) +
        (if from > 0 then Before.length else 0) + (if until < count then After.length else 0) <= width
    val from = (0 to current).find(fits(_, current + 1)).getOrElse(current)
    val until = (current + 1 to count).takeWhile(fits(from, _)).lastOption.getOrElse(current + 1)
    (from, until)

  // The tab compared by identity: the explorer hands out the same panel, and so the same tabs,
  // until a key or a load changes it.

  private def span(cell: Cell): Span = Span.styled(cell.text, styleOf(cell.tone))

  /** The palette: the one place a tone becomes a colour. */
  private def styleOf(tone: Tone): Style = tone match
    case Tone.Plain => Style.EMPTY
    case Tone.Dim => Style.EMPTY.dim()
    case Tone.Heading => Style.EMPTY.fg(Color.CYAN).bold()
    case Tone.Name => Style.EMPTY.bold()
    case Tone.Number => Style.EMPTY
    case Tone.Type => Style.EMPTY.fg(Color.MAGENTA)
    case Tone.Path => Style.EMPTY.fg(Color.LIGHT_BLUE)
    // Soft, from the 256 colours: yellow is kept for what asks for a fix.
    case Tone.Accent => Style.EMPTY.fg(Color.indexed(110))
    case Tone.Bar => Style.EMPTY.fg(Color.indexed(104))
    case Tone.Good => Style.EMPTY.fg(Color.GREEN)
    case Tone.Warn => Style.EMPTY.fg(Color.LIGHT_YELLOW)
    case Tone.Bad => Style.EMPTY.fg(Color.LIGHT_RED)

  private def statusWidget(state: Explorer): Paragraph =
    val line = state.search match
      case Some(search) =>
        Line.from(
          Span.styled(s" /${search.text}", Style.EMPTY.bold()),
          Span.styled("▏", Style.EMPTY.fg(Color.CYAN)),
          Span.styled("   Enter keep  Esc back", Style.EMPTY.dim())
        )
      case None =>
        val help = state.focus match
          case Focus.Tree => " ↑↓ move  → open  ← back  Tab panel  [ ] view  / find  r reload  q quit"
          case Focus.Panel => " ↑↓ PgUp PgDn scroll  ← → view  Tab tree  r reload  q quit"
        Line.from(Span.styled(help, Style.EMPTY.dim()))
    Paragraph.builder().text(Text.from(line)).build()

  /** A pane's frame: the one the arrows move in is drawn bright, the other dim. */
  private def pane(title: String, focused: Boolean): Block =
    Block
      .builder()
      .borders(Borders.ALL)
      .borderType(BorderType.ROUNDED)
      .borderStyle(if focused then Style.EMPTY.fg(Color.CYAN) else Style.EMPTY.dim())
      .title(s" $title ")
      .build()
