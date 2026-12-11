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

  /** Arrows, plus the vi keys for the same moves; Enter opens like →. */
  private[txd] def keyOf(event: KeyEvent): Option[Key] =
    event.code match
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
    val panes = Layout.horizontal().constraints(Constraint.percentage(30), Constraint.fill()).split(screen.get(0))
    val rows = state.rows
    tree.select(Integer.valueOf(rows.indexWhere(_.node == state.selected).max(0)))
    frame.renderStatefulWidget(treeWidget(state, rows), panes.get(0), tree)
    frame.renderWidget(panelWidget(state.panel, state.scroll, panes.get(1)), panes.get(1))
    frame.renderWidget(statusWidget(state), screen.get(1))

  /** The frame as plain text, one string per row: what a test compares against. */
  private[txd] def snapshot(state: Explorer, width: Int, height: Int): List[String] =
    val buffer = Buffer.empty(Rect.of(width, height))
    render(Frame.forTesting(buffer), state, new ListState())
    List.tabulate(height)(y => (0 until width).map(x => buffer.get(x, y).symbol).mkString.stripTrailing)

  private def treeWidget(state: Explorer, rows: Vector[Row]): ListWidget =
    ListWidget
      .builder()
      .items(rows.map(row => ListItem.from(rowLine(state, row)))*)
      .block(pane("catalog"))
      .highlightStyle(Style.EMPTY.reversed())
      .highlightSymbol("")
      .build()

  private def rowLine(state: Explorer, row: Row): Line =
    val node = row.node
    val fold =
      if !node.isExpandable then "  "
      else if state.expanded(node) then "▾ "
      else "▸ "
    val status = state.loading(node) match
      case Some(Loadable.Loading) => " …"
      case Some(Loadable.Failed(_)) => " ✗"
      case _ => ""
    Line.from(
      Span.raw("  " * row.depth + fold),
      Span.styled(node.label(state.catalog), styleOf(node)),
      Span.styled(status, Style.EMPTY.dim())
    )

  private def styleOf(node: Node): Style = node match
    case Node.Warehouse => Style.EMPTY.bold()
    case Node.Namespace(_) => Style.EMPTY.fg(Color.LIGHT_BLUE).bold()
    case Node.Table(_) => Style.EMPTY
    case Node.Snapshots(_) | Node.Refs(_) => Style.EMPTY.fg(Color.YELLOW)

  private def panelWidget(panel: Panel, scroll: Int, area: Rect): Paragraph =
    val (lines, style) = panel.body match
      case Loadable.Loading => (List("loading…"), Style.EMPTY.dim())
      case Loadable.Loaded(lines) => (lines, Style.EMPTY)
      case Loadable.Failed(lines) => (lines, Style.EMPTY.fg(Color.LIGHT_RED))
    // The explorer keeps scroll within the content; only the frame knows how much of it fits.
    val visible = (area.height - 2).max(0)
    Paragraph
      .builder()
      .text(Text.from(lines.map(Line.styled(_, style)).asJava))
      .block(pane(panel.title))
      // Clipped, never wrapped: the panels are tables, and a wrapped table is unreadable.
      .overflow(Overflow.CLIP)
      .scroll(scroll.min((lines.size - visible).max(0)))
      .build()

  private def statusWidget(state: Explorer): Paragraph =
    val keys = Span.styled(" ↑↓ move  → open  ← back  PgUp PgDn scroll  q quit", Style.EMPTY.dim())
    val busy = Span.styled(if state.isLoading then "   loading…" else "", Style.EMPTY.fg(Color.YELLOW))
    Paragraph.builder().text(Text.from(Line.from(keys, busy))).build()

  private def pane(title: String): Block =
    Block.builder().borders(Borders.ALL).borderType(BorderType.ROUNDED).title(s" $title ").build()
