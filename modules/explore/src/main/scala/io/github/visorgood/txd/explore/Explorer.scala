// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

import io.github.visorgood.txd.*

import java.util.Locale

/** The state of `explore` and the one function that changes it.
  *
  * Pure on purpose: nothing here reads a catalog, a file, a key or a clock. A key press or a
  * finished load arrives as a [[Msg]]; [[Explorer.update]] answers with the next state and the
  * loads it wants started, as [[Cmd]] values. `Explore` runs those and feeds their results back
  * in, and a screen draws whatever state comes out. Everything that decides what the user sees
  * is therefore testable without a terminal and without threads.
  *
  * And generic: it walks [[Node]]s and runs [[Source]]s, and knows no format. What a place is
  * called, what is below it and what its panel holds, the node answers.
  */
final case class Explorer(
    root: Node,
    /** Everything asked for so far, by where it comes from. */
    loads: Loads,
    expanded: Set[Node],
    selected: Node,
    /** The tab last chosen, by name. Kept while the selection moves, so a second file opens on
      * the same view as the first; a panel without a tab of that name shows its first.
      */
    tab: Option[String],
    /** How far the current tab is scrolled, in lines. Reset whenever the selection or tab changes. */
    scroll: Int,
    running: Boolean,
    /** What is being typed after `/`, while it is. */
    search: Option[Search] = None,
    /** The last search confirmed, which `n` and `N` look for again. */
    query: Option[String] = None,
    /** Which pane the arrows move in: the tree's selection, or the panel's lines. */
    focus: Focus = Focus.Tree,
    /** Lines of the panel the screen shows at once, as it last said; 0 before it has. */
    viewport: Int = 0,
    /** Columns of the panel, as the screen last said; 0 before it has, and prose counts unwrapped. */
    panelWidth: Int = 0,
    /** Which answers stay in `loads` once nothing on screen reads them. */
    retained: Retained = Retained(),
    /** The panels built so far, shared by every state that came from this one. */
    built: PanelMemo = PanelMemo(),
    /** Where a reload left the selection from, while the tree it went back to is still answering. */
    restoring: Option[Restore] = None
):

  /** The tree as it is drawn: every node whose ancestors are all expanded, depth first.
    *
    * Once per state: a partition open on a hundred thousand files is that many rows, and a key
    * press, a frame and a finished load each need them.
    */
  lazy val rows: Vector[Row] =
    def walk(node: Node, depth: Int): Vector[Row] =
      val below = if expanded(node) then children(node).toVector.flatMap(walk(_, depth + 1)) else Vector.empty
      Row(node, depth) +: below
    walk(root, 0)

  def children(node: Node): List[Node] = node.children(loads)
  def isExpandable(node: Node): Boolean = node.isExpandable(loads)
  def needs(node: Node): List[Source[?]] = node.needs(loads)
  def feeds(node: Node): Option[Source[?]] = node.feeds(loads)
  def label(node: Node): String = node.label(loads)
  def title(node: Node): String = node.title(loads)
  def hint(node: Node): Option[String] = node.hint(loads)
  def tone(node: Node): Tone = node.tone(loads)

  /** How the node's loads stand, for the marker beside it in the tree: failed beats loading. */
  def status(node: Node): Option[Loadable[Any]] =
    val states = (needs(node) ++ feeds(node)).distinct.flatMap(loads(_))
    states
      .collectFirst { case failed: Loadable.Failed[?] => failed }
      .orElse(states.collectFirst { case Loadable.Loading => Loadable.Loading })

  /** What the details pane shows for the selected node.
    *
    * Built once for what it is drawn from – the node, and the answers of the loads it needs –
    * not once per state: a key that only scrolls makes a new state, another load answering
    * makes new loads, and neither changes this panel. The last few are kept, so going back to a
    * node does not build its panel again.
    */
  def panel: Panel =
    val drawnFrom = PanelKey(selected, (needs(selected) ++ feeds(selected)).distinct.map(loads(_)))
    built(drawnFrom)(Panel(title(selected), selected.tabs(loads)))

  /** The furthest the current tab scrolls: its last screenful at the top, once the screen has
    * said how much fits; until then, its last line. Prose wraps, so its lines are counted at the
    * panel's width.
    */
  def maxScroll: Int =
    val height =
      panel.tabs.lift(currentTab).fold(0)(tab => if panelWidth > 0 then tab.height(panelWidth) else tab.height)
    if viewport > 0 then (height - viewport).max(0) else (height - 1).max(0)

  /** The tab on screen: the one last chosen, if this panel has it, or else its first. */
  def currentTab: Int = tab.map(name => panel.tabs.indexWhere(_.name == name)).filter(_ >= 0).getOrElse(0)

  def isLoading: Boolean = loads.inFlight.nonEmpty

/** One line of the tree. */
final case class Row(node: Node, depth: Int)

/** The way back to a selection a reload took away: the node read again, and the steps from it
  * down to where the selection was – each a label, and which of the children of that label it
  * was: the deletion vectors of one Puffin file are labelled alike.
  */
final case class Restore(from: Node, steps: List[(String, Int)])

/** A search being typed: the text so far, and where it started from, to go back to. */
final case class Search(text: String, from: Node)

/** The pane the arrows move in. */
enum Focus:
  case Tree, Panel

/** The last panels built, by what each was drawn from.
  *
  * Memoization carried in the state: every state `copy` makes shares it, so one exploration
  * keeps one, and two never mix. Compared by identity, as any object: two states are equal when
  * they share it, which every state of one exploration does.
  */
final class PanelMemo:
  private val last = Last[PanelKey, Panel](16)(_.sameAs(_))
  private[explore] def apply(key: PanelKey)(build: => Panel): Panel = last(key)(build)
  override def toString: String = "PanelMemo"

/** What a panel is drawn from: a node, and how each load it reads stands. Two are the same when
  * the node is, and every answer is the very same object – compared by identity, since an
  * answer can be a table's every partition.
  */
private[explore] final case class PanelKey(node: Node, reads: List[Option[Loadable[Any]]]):
  def sameAs(other: PanelKey): Boolean =
    node == other.node && reads.size == other.reads.size && reads.lazyZip(other.reads).forall {
      case (None, None) => true
      case (Some(a), Some(b)) => a eq b
      case _ => false
    }

object Explorer:

  /** Lines the details panel moves on Page Up / Page Down. */
  val Page = 10

  /** The first state, with the root open and its loads on the way. */
  def start(root: Node): (Explorer, List[Cmd]) =
    val empty = Explorer(root, Loads.empty, Set(root), root, None, 0, running = true)
    ensureLoaded(empty, empty.needs(root))

  /** The next state, and the loads it asks for. After a key or an answer – what can change what
    * is on screen – answers nothing there reads are dropped past their budget: see [[Retained]].
    */
  def update(state: Explorer, msg: Msg): (Explorer, List[Cmd]) =
    val (next, cmds) = step(state, msg)
    msg match
      case Msg.Pressed(_) | Msg.Loaded(_, _, _) => (within(forget(next)), cmds)
      case Msg.Redraw | Msg.Viewport(_, _) => (next, cmds)

  private def step(state: Explorer, msg: Msg): (Explorer, List[Cmd]) = msg match
    case Msg.Pressed(key) =>
      // A key is the user's next move: the way back a reload was finding is given up.
      val idle = state.copy(restoring = None)
      idle.search match
        case Some(search) => searching(idle, search, key)
        case None if idle.focus == Focus.Panel => inPanel(idle, key)
        case None => pressed(idle, key)
    case Msg.Loaded(source, result, tookMs) =>
      // Kept even if the user has moved on and the entry was dropped: a load that finished
      // before its cancellation landed is still a correct answer, and revisiting is free.
      val next = state.copy(
        loads = state.loads.updated(source, Loadable.from(result)),
        retained = state.retained.answered(source, tookMs)
      )
      // An answer can say what else is needed: a table, once opened, names what its panel and
      // its children are read from. Asked for now, as selecting and opening would have.
      // A reload on its way back goes first, so what is asked for is what the selection it
      // arrives at reads.
      val (restored, back) = restore(next)
      val open = restored.rows.map(_.node).filter(restored.expanded)
      val (loaded, cmds) = ensureLoaded(restored, restored.needs(restored.selected) ++ open.flatMap(restored.feeds))
      (loaded, back ::: cmds)
    case Msg.Redraw => (state, Nil)
    case Msg.Viewport(lines, width) =>
      val sized = state.copy(viewport = lines, panelWidth = width)
      (sized.copy(scroll = sized.scroll.min(sized.maxScroll)), Nil)

  private def pressed(state: Explorer, key: Key): (Explorer, List[Cmd]) =
    val rows = state.rows
    val at = rows.indexWhere(_.node == state.selected).max(0)
    def moveTo(index: Int) = select(state, rows(index.max(0).min(rows.size - 1)).node)
    key match
      case Key.Char(typed) =>
        val letter = latin(typed)
        letters.get(letter) match
          case Some(meant) => pressed(state, meant)
          case None if letter == '/' => (state.copy(search = Some(Search("", state.selected))), Nil)
          case None if letter == '[' || letter == ']' => (switchTab(state, if letter == ']' then 1 else -1), Nil)
          case None if letter == 'r' => reload(state)
          case None if letter == 'n' || letter == 'N' =>
            state.query
              .flatMap(found(state, _, at, if letter == 'n' then 1 else -1))
              .fold((state, Nil))(select(state, _))
          case None => (state, Nil)
      case Key.Enter => pressed(state, Key.Right)
      case Key.Escape => (state, Nil) // quitting is `q`: Esc gives the panel back, and must not quit one press later
      case Key.Backspace => (state, Nil)
      case Key.Up => moveTo(at - 1)
      case Key.Down => moveTo(at + 1)
      case Key.Home => moveTo(0)
      case Key.End => moveTo(rows.size - 1)
      case Key.PageUp | Key.PageDown => (scrolled(state, key), Nil)
      case Key.NextTab | Key.PreviousTab => (state.copy(focus = Focus.Panel), Nil)
      case Key.Quit => (state.copy(running = false), Nil)
      case Key.Right =>
        val node = state.selected
        if !state.isExpandable(node) then (state, Nil)
        else if !state.expanded(node) then
          val opening = retrying(state.copy(expanded = state.expanded + node), state.feeds(node).toList)
          ensureLoaded(opening, opening.feeds(node).toList)
        else state.children(node).headOption.fold((state, Nil))(select(state, _))
      case Key.Left =>
        val node = state.selected
        if state.expanded(node) && node != state.root then
          (state.copy(expanded = state.expanded -- openBelow(state, node)), Nil)
        else
          // The parent is the nearest row above that sits one level shallower.
          val depth = rows(at).depth
          rows.take(at).findLast(_.depth == depth - 1).fold((state, Nil))(row => select(state, row.node))

  /** The letters that move, as in vi and less; `/`, `n` and `N` search; `[` and `]` switch tabs;
    * `r` reloads.
    */
  private val letters = Map('q' -> Key.Quit, 'k' -> Key.Up, 'j' -> Key.Down, 'h' -> Key.Left, 'l' -> Key.Right)

  /** A letter typed as the key it is on a Latin keyboard: a Cyrillic layout – Russian,
    * Ukrainian, Belarusian – types `й` where `q` is and `к` where `r` is. A terminal sends the
    * letter, not the key, so without this every letter that acts does nothing until the layout is
    * switched back, while the arrows and Esc, which are no letters, still work. A search is typed
    * as it is.
    */
  private def latin(letter: Char): Char = Latin.getOrElse(letter, letter)

  private val Latin = Map(
    'й' -> 'q',
    'к' -> 'r',
    'р' -> 'h',
    'о' -> 'j',
    'л' -> 'k',
    'д' -> 'l',
    'т' -> 'n',
    'Т' -> 'N',
    'х' -> '[',
    'ъ' -> ']',
    'ї' -> ']'
  )

  /** With the panel in focus the arrows scroll it, and they and `[` `]` switch its tabs; Tab and
    * Esc give the focus back to the tree. The selection stays where it is; a search goes to the
    * tree.
    */
  private def inPanel(state: Explorer, key: Key): (Explorer, List[Cmd]) = key match
    case Key.Up | Key.Down | Key.PageUp | Key.PageDown | Key.Home | Key.End => (scrolled(state, key), Nil)
    case Key.Left => (switchTab(state, -1), Nil)
    case Key.Right => (switchTab(state, +1), Nil)
    case Key.NextTab | Key.PreviousTab | Key.Escape => (state.copy(focus = Focus.Tree), Nil)
    case Key.Quit => (state.copy(running = false), Nil)
    case Key.Char(typed) =>
      val letter = latin(typed)
      letters.get(letter) match
        case Some(meant) => inPanel(state, meant)
        case None if letter == 'r' => reload(state)
        case None if letter == '[' || letter == ']' => (switchTab(state, if letter == ']' then 1 else -1), Nil)
        case None if "/nN".contains(letter) => pressed(state.copy(focus = Focus.Tree), key)
        case None => (state, Nil)
    case Key.Enter | Key.Backspace => (state, Nil)

  /** The panel scrolled by a line, a screenful, or to an end; never past its last screenful,
    * so scrolling back up moves at once.
    */
  private def scrolled(state: Explorer, key: Key): Explorer =
    val page = if state.viewport > 1 then state.viewport - 1 else Page
    val to = key match
      case Key.Up => state.scroll - 1
      case Key.Down => state.scroll + 1
      case Key.PageUp => state.scroll - page
      case Key.PageDown => state.scroll + page
      case Key.Home => 0
      case _ => state.maxScroll
    state.copy(scroll = to.max(0).min(state.maxScroll))

  /** Typing a search: each letter moves the selection to the first row that matches so far,
    * Enter keeps it, Escape goes back to where the search started.
    */
  private def searching(state: Explorer, search: Search, key: Key): (Explorer, List[Cmd]) =
    def typed(text: String) =
      val start = state.rows.indexWhere(_.node == search.from).max(0)
      val next = state.copy(search = Some(search.copy(text = text)))
      if text.isEmpty then select(next, search.from)
      else found(next, text, start, 1, inclusive = true).fold((next, Nil))(select(next, _))
    key match
      case Key.Char(letter) => typed(search.text + letter)
      case Key.Backspace => typed(search.text.dropRight(1))
      case Key.Enter =>
        (state.copy(search = None, query = Some(search.text).filter(_.nonEmpty).orElse(state.query)), Nil)
      case Key.Escape =>
        val (back, cmds) = select(state, search.from)
        (back.copy(search = None), cmds)
      case Key.Quit => (state.copy(running = false), Nil)
      case _ => (state, Nil)

  /** The next row, from `at` in the direction of `step` and round the end, whose label holds
    * `text`, whatever the case. Only rows on screen are searched: what a closed node holds may
    * not have been read.
    */
  private def found(state: Explorer, text: String, at: Int, step: Int, inclusive: Boolean = false): Option[Node] =
    val rows = state.rows
    val wanted = text.toLowerCase(Locale.ROOT)
    val first = if inclusive then 0 else 1
    (first until first + rows.size).iterator
      .map(offset => rows(Math.floorMod(at + step * offset, rows.size)).node)
      .find(node => state.label(node).toLowerCase(Locale.ROOT).contains(wanted))

  private def switchTab(state: Explorer, step: Int): Explorer =
    val tabs = state.panel.tabs
    if tabs.size < 2 then state
    else
      val next = Math.floorMod(state.currentTab + step, tabs.size)
      state.copy(tab = Some(tabs(next).name), scroll = 0)

  /** Moves the selection, starting what the new node needs and cancelling what nothing needs.
    *
    * A load is still needed while the selected node draws from it or an open node lists its
    * children from it. A source that is not cancellable – a listing, which also builds the tree
    * – is left to finish.
    */
  private def select(state: Explorer, node: Node): (Explorer, List[Cmd]) =
    if node == state.selected then (state, Nil)
    else
      val moved = state.copy(selected = node, scroll = 0)
      val wanted = (moved.needs(node) ++ moved.expanded.toList.flatMap(moved.feeds)).toSet
      val abandoned = moved.loads.inFlight.filter(source => source.cancellable && !wanted(source))
      val pruned = retrying(moved.copy(loads = abandoned.foldLeft(moved.loads)(_.removed(_))), moved.needs(node))
      val (loaded, cmds) = ensureLoaded(pruned, pruned.needs(node))
      (loaded, abandoned.toList.sortBy(_.toString).map(Cmd.Cancel(_)) ::: cmds)

  /** Forgets the failures among `sources`, so that asking for them again reads them again.
    *
    * Called when the user goes to a node, not when another load answers: a failure may have
    * been a moment's – a timeout, a 503 – and going back to it is the retry. Asked again on
    * every answer, a source that keeps failing would be read in a loop.
    */
  private def retrying(state: Explorer, sources: List[Source[?]]): Explorer =
    val failed = sources.filter(source => state.loads(source).exists(_.isInstanceOf[Loadable.Failed[?]]))
    if failed.isEmpty then state
    else state.copy(loads = failed.foldLeft(state.loads)(_.removed(_)), retained = state.retained.removed(failed))

  /** Reads again what the selected node reads, answered or failed – on a table, the table itself,
    * as its catalog has it now – and closes what was open below it, which may not be there any
    * more. A load still on its way is left to answer.
    *
    * Below a node whose reads open what it holds – a table – that node is read again instead:
    * everything below was read from the table as it was, so after a commit only the table read
    * anew shows it. The selection then goes back down to where it was, by the labels on the way,
    * as the new tree answers ([[restore]]).
    */
  private def reload(state: Explorer): (Explorer, List[Cmd]) =
    val path = ancestry(state, state.selected)
    path.init.findLast(node => state.needs(node).exists(_.reopens)) match
      case Some(from) =>
        val down = path.dropWhile(_ != from).drop(1)
        val steps = path.dropWhile(_ != from).zip(down).map { (parent, node) =>
          val label = state.label(node)
          label -> state.children(parent).filter(state.label(_) == label).indexOf(node).max(0)
        }
        // What the way down read is read anew too, for a format whose table opened again is equal
        // to the one before; an Iceberg table is not, and its old answers are only let go.
        val stale = down
          .flatMap(node => state.needs(node) ++ state.feeds(node))
          .distinct
          .filter(source => state.loads(source).exists(_ != Loadable.Loading))
        val fresh = state.copy(
          selected = from,
          scroll = 0,
          loads = stale.foldLeft(state.loads)(_.removed(_)),
          retained = state.retained.removed(stale)
        )
        val (reloaded, cmds) = reloadAt(fresh, from)
        val (restored, more) = restore(reloaded.copy(restoring = Some(Restore(from, steps))))
        (restored, cmds ::: more)
      case None => reloadAt(state, state.selected)

  /** The nodes from the root down to `node`, as the tree is drawn: the nearest row above that sits
    * one level shallower, and so on up.
    */
  private def ancestry(state: Explorer, node: Node): List[Node] =
    val rows = state.rows
    val at = rows.indexWhere(_.node == node)
    if at < 0 then List(node)
    else
      val above = rows.take(at)
      (0 until rows(at).depth).toList.flatMap(depth => above.findLast(_.depth == depth).map(_.node)) :+ node

  /** As far down the way back as the tree has answered: from the node read again, each label in
    * turn, opening the node it names. Until a node's children are read, the selection waits on
    * it; where a label is not there any more, it stays on the last node found.
    */
  private def restore(state: Explorer): (Explorer, List[Cmd]) =
    state.restoring.fold((state, Nil)) { case Restore(from, steps) =>
      @annotation.tailrec
      def walk(at: Node, rest: List[(String, Int)], current: Explorer, cmds: List[Cmd]): (Explorer, List[Cmd]) =
        // Selected where it got to: still on the way back while what lists the next label is
        // still being read.
        def stop(state: Explorer, waiting: Boolean, opening: List[Cmd]) =
          val (selected, more) = select(state, at)
          (selected.copy(restoring = Option.when(waiting)(Restore(at, rest))), cmds ::: opening ::: more)
        rest match
          case Nil => stop(current, waiting = false, Nil)
          case _ if !current.isExpandable(at) => stop(current, waiting = false, Nil)
          case (label, nth) :: below =>
            val opened = current.copy(expanded = current.expanded + at)
            val (open, opening) = ensureLoaded(opened, opened.feeds(at).toList)
            open.children(at).filter(child => open.label(child) == label).lift(nth) match
              case Some(child) => walk(child, below, open, cmds ::: opening)
              case None =>
                val listing = open.feeds(at).exists(open.loads(_).contains(Loadable.Loading))
                stop(open, waiting = listing, opening)
      walk(from, steps, state, Nil)
    }

  /** [[reload]] at one node. */
  private def reloadAt(state: Explorer, node: Node): (Explorer, List[Cmd]) =
    val below = openBelow(state, node)
    // What an open node above lists its children from is that node's to reload: dropped here, the
    // selection would leave the tree until it answered.
    val above = (state.expanded -- below).flatMap(state.feeds)
    val answered = (state.needs(node) ++ state.feeds(node)).distinct.filter(source =>
      !above(source) && state.loads(source).exists(_ != Loadable.Loading)
    )
    val next = state.copy(
      loads = answered.foldLeft(state.loads)(_.removed(_)),
      retained = state.retained.removed(answered),
      expanded = state.expanded -- (below - node),
      scroll = 0
    )
    ensureLoaded(next, next.needs(node) ++ Option.when(next.expanded(node))(next.feeds(node)).flatten)

  /** The open nodes at and below `node`: what closing it closes. A node hidden under a closed
    * one is not kept open, so what it reads can be forgotten (see [[Retained]]).
    */
  private def openBelow(state: Explorer, node: Node): Set[Node] =
    if !state.expanded(node) then Set.empty
    else state.children(node).foldLeft(Set(node))((open, child) => open ++ openBelow(state, child))

  /** The scroll kept within the panel: an answer, or a node opened, can shorten the panel under
    * it – a tab that read a hundred lines now says it is loading. Found by a random walk
    * (`ExplorerProperties`): the frame clamped it as it drew, but the next ↑ moved nothing.
    */
  private def within(state: Explorer): Explorer =
    if state.scroll == 0 || state.scroll <= state.maxScroll then state else state.copy(scroll = state.maxScroll)

  /** Drops the answers that no selected or open node reads, past [[Retained]]'s budgets. */
  private def forget(state: Explorer): Explorer =
    val wanted = (state.needs(state.selected) ++ state.expanded.toList.flatMap(state.feeds)).toSet
    val (retained, dropped) = state.retained.read(wanted)
    if retained eq state.retained then state
    else state.copy(loads = dropped.foldLeft(state.loads)(_.removed(_)), retained = retained)

  /** Starts each load that has not started yet and has not already answered. */
  private def ensureLoaded(state: Explorer, sources: List[Source[?]]): (Explorer, List[Cmd]) =
    val missing = sources.distinct.filterNot(state.loads.contains)
    if missing.isEmpty then (state, Nil)
    else (state.copy(loads = missing.foldLeft(state.loads)(_.started(_))), missing.map(Cmd.Load(_)))

/** A key, in the explorer's terms. The screen decides which physical keys produce which.
  *
  * Letters arrive as they are typed, not as what they do: `q` quits, but typed after `/` it is
  * part of a search, and only the explorer knows which it is.
  */
enum Key:
  case Up, Down, Left, Right, Home, End, PageUp, PageDown, NextTab, PreviousTab, Quit, Enter, Escape, Backspace
  case Char(letter: scala.Char)

/** Everything that can change the state. */
enum Msg:
  case Pressed(key: Key)

  /** A load has answered, after `tookMs` of fetching. Typed by its source, so the answer cannot
    * be filed under the wrong one. The time is measured by whoever ran the load: this state reads
    * no clock.
    */
  case Loaded[A](source: Source[A], result: Either[Failure, A], tookMs: Long = 0)

  /** The terminal changed size: nothing in the state changes, but the frame has to be redrawn. */
  case Redraw

  /** How many lines and columns of the panel the screen shows, when that changes: what scrolling
    * stops at, prose wrapped at the width.
    */
  case Viewport(lines: Int, width: Int)

/** A load the state asks for, described rather than run. */
enum Cmd:
  case Load(source: Source[?])
  case Cancel(source: Source[?])
