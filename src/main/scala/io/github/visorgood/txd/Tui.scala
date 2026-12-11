// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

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

import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** The boundary with TamboUI, as `Iceberg.scala` is the boundary with Iceberg.
  *
  * Two jobs: turn terminal input into [[Msg]] values, and turn an [[Explorer]] into a frame.
  * Nothing else imports `dev.tamboui`, so when its API moves — it is 0.x and says it will — the
  * change stops here. Only the immediate-mode layer is used: TamboUI draws widgets into a buffer
  * and diffs it onto the terminal; the event loop, the state and the threads are ours.
  */
object Tui:

  /** The real terminal: raw mode and the alternate screen for as long as the resource is open. */
  def screen: Resource[IO, Screen] =
    for
      backend <- Resource.make(IO.blocking(open()))(release)
      // JLine reports a resize from its own signal thread; the dispatcher is how a plain Java
      // callback hands an effect to the runtime without blocking that thread.
      dispatcher <- Dispatcher.sequential[IO]
      resized <- Resource.eval(Queue.unbounded[IO, Unit])
      _ <- Resource.eval(IO(backend.onResize(() => dispatcher.unsafeRunAndForget(resized.offer(())))))
    yield TerminalScreen(new Terminal(backend), backend, resized)

  private final class TerminalScreen(terminal: Terminal[JLineBackend], backend: JLineBackend, resized: Queue[IO, Unit])
      extends Screen:

    // The tree's scroll offset belongs to the widget, not to the explorer: it depends on the
    // height of the pane, which only the frame knows. So it lives here, from one frame to the next.
    private val tree = new ListState()

    def messages: Stream[IO, Msg] =
      val keys = Stream
        .repeatEval(IO.blocking(Option(EventParser.readEvent(backend, Explore.PollMs))))
        .unNone
        .collect { case event: KeyEvent => event }
        .map(keyOf)
        .unNone
        .map(Msg.Pressed(_))
      keys.merge(Stream.fromQueueUnterminated(resized).as(Msg.Redraw))

    def draw(state: Explorer): IO[Unit] =
      IO.blocking {
        val _ = terminal.draw(frame => render(frame, state, tree))
      }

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

  /** Arrows, plus the vi keys for the same moves; Enter opens like →; Tab and Shift-Tab switch tabs. */
  private[txd] def keyOf(event: KeyEvent): Option[Key] =
    event.code match
      // Shift-Tab arrives as TAB with the shift modifier: the terminal sends `ESC [ Z`, and
      // TamboUI's parser decodes it that way rather than as a key code of its own.
      case KeyCode.TAB => Some(if event.hasShift then Key.PreviousTab else Key.NextTab)
      case KeyCode.UP => Some(Key.Up)
      case KeyCode.DOWN => Some(Key.Down)
      case KeyCode.LEFT => Some(Key.Left)
      case KeyCode.RIGHT | KeyCode.ENTER => Some(Key.Right)
      case KeyCode.HOME => Some(Key.Home)
      case KeyCode.END => Some(Key.End)
      case KeyCode.PAGE_UP => Some(Key.PageUp)
      case KeyCode.PAGE_DOWN => Some(Key.PageDown)
      case KeyCode.ESCAPE => Some(Key.Quit)
      case KeyCode.CHAR if event.isCtrlC => Some(Key.Quit)
      case KeyCode.CHAR => letters.collectFirst { case (letter, key) if event.isChar(letter) => key }
      case _ => None

  private val letters = List('q' -> Key.Quit, 'k' -> Key.Up, 'j' -> Key.Down, 'h' -> Key.Left, 'l' -> Key.Right)

  // ---------------------------------------------------------------- output

  /** One frame: the tree on the left, the selected node's panel on the right, keys at the bottom. */
  private[txd] def render(frame: Frame, state: Explorer, tree: ListState): Unit =
    val screen = Layout.vertical().constraints(Constraint.fill(), Constraint.length(1)).split(frame.area)
    // Wider than a plain file tree needs: a column chunk sits eight levels deep.
    val panes = Layout.horizontal().constraints(Constraint.percentage(35), Constraint.fill()).split(screen.get(0))
    val rows = state.rows
    tree.select(Integer.valueOf(rows.indexWhere(_.node == state.selected).max(0)))
    val treeWidth = (panes.get(0).width - 2).max(0)
    frame.renderStatefulWidget(treeWidget(state, rows, treeWidth), panes.get(0), tree)
    renderPanel(frame, state, panes.get(1))
    frame.renderWidget(statusWidget(state), screen.get(1))

  /** The frame as plain text, one string per row: what a test compares against. */
  private[txd] def snapshot(state: Explorer, width: Int, height: Int): List[String] =
    val buffer = Buffer.empty(Rect.of(width, height))
    render(Frame.forTesting(buffer), state, new ListState())
    List.tabulate(height)(y => (0 until width).map(x => buffer.get(x, y).symbol).mkString.stripTrailing)

  private def treeWidget(state: Explorer, rows: Vector[Row], width: Int): ListWidget =
    ListWidget
      .builder()
      .items(rows.map(row => ListItem.from(rowLine(state, row, width)))*)
      .block(pane("catalog"))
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
    val hint = state.hint(node).fold("")(text => s"  $text")
    val indent = "  " * row.depth + fold
    val room = width - indent.length - hint.length - status.length
    Line.from(
      Span.raw(indent),
      Span.styled(middle(state.label(node), room), styleOf(state, node)),
      Span.styled(hint, Style.EMPTY.dim()),
      Span.styled(status, Style.EMPTY.dim())
    )

  /** Cut from the middle: Iceberg's file names differ in the middle, and both ends say something. */
  private[txd] def middle(text: String, width: Int): String =
    if text.length <= width || width < 5 then text
    else
      val tail = (width - 1) / 2
      text.take(width - 1 - tail) + "…" + text.takeRight(tail)

  private def styleOf(state: Explorer, node: Node): Style = node match
    case Node.Warehouse => Style.EMPTY.bold()
    case Node.Namespace(_) => Style.EMPTY.fg(Color.LIGHT_BLUE).bold()
    case Node.Table(_) => Style.EMPTY
    case Node.Partitions(_) | Node.Snapshots(_) | Node.Refs(_) => Style.EMPTY.fg(Color.YELLOW)
    case Node.Partition(_, _) => Style.EMPTY.fg(Color.CYAN)
    case Node.File(table, path) =>
      if state.fileRow(table, path).exists(_.content.isDelete) then Style.EMPTY.fg(Color.LIGHT_RED) else Style.EMPTY
    case Node.RowGroup(_, _, _) => Style.EMPTY
    case Node.ColumnChunk(_, _, _, _) => Style.EMPTY.fg(Color.MAGENTA)

  /** The panel's frame, its tab bar when it has more than one tab, and the current tab below. */
  private def renderPanel(frame: Frame, state: Explorer, area: Rect): Unit =
    val panel = state.panel
    val block = pane(panel.title)
    frame.renderWidget(block, area)
    val inner = block.inner(area)
    val current = state.currentTab
    val body =
      if panel.tabs.size < 2 then inner
      else
        val parts = Layout.vertical().constraints(Constraint.length(1), Constraint.fill()).split(inner)
        val tabs = Tabs
          .builder()
          .titles(panel.tabs.map(tab => Line.from(Span.raw(tab.name)))*)
          .highlightStyle(Style.EMPTY.fg(Color.CYAN).bold().underlined())
          .divider(Span.styled("│", Style.EMPTY.dim()))
          .padding(" ", " ")
          .build()
        frame.renderStatefulWidget(tabs, parts.get(0), new TabsState(current))
        parts.get(1)
    panel.tabs.lift(current).foreach { tab =>
      val lines = View.lines(tab, body.width)
      // The explorer keeps scroll within the content; only the frame knows how much of it fits.
      val scroll = state.scroll.min((lines.size - body.height).max(0))
      val paragraph = Paragraph
        .builder()
        .text(Text.from(lines.map(line => Line.from(line.map(span)*)).asJava))
        // Clipped, never wrapped: the panels are tables, and a wrapped table is unreadable.
        .overflow(Overflow.CLIP)
        .scroll(scroll)
        .build()
      frame.renderWidget(paragraph, body)
    }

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
    case Tone.Accent => Style.EMPTY.fg(Color.YELLOW)
    case Tone.Good => Style.EMPTY.fg(Color.GREEN)
    case Tone.Warn => Style.EMPTY.fg(Color.LIGHT_YELLOW)
    case Tone.Bad => Style.EMPTY.fg(Color.LIGHT_RED)

  private def statusWidget(state: Explorer): Paragraph =
    val keys = Span.styled(" ↑↓ move  → open  ← back  Tab view  PgUp PgDn scroll  q quit", Style.EMPTY.dim())
    val busy = Span.styled(if state.isLoading then "   loading…" else "", Style.EMPTY.fg(Color.YELLOW))
    Paragraph.builder().text(Text.from(Line.from(keys, busy))).build()

  private def pane(title: String): Block =
    Block.builder().borders(Borders.ALL).borderType(BorderType.ROUNDED).title(s" $title ").build()
