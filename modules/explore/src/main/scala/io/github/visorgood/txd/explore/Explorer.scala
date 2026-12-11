// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

import io.github.visorgood.txd.*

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
    running: Boolean
):

  /** The tree as it is drawn: every node whose ancestors are all expanded, depth first. */
  def rows: Vector[Row] =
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

  /** What the details pane shows for the selected node. */
  def panel: Panel = Panel(title(selected), selected.tabs(loads))

  /** The tab on screen: the one last chosen, if this panel has it, or else its first. */
  def currentTab: Int = tab.map(name => panel.tabs.indexWhere(_.name == name)).filter(_ >= 0).getOrElse(0)

  def isLoading: Boolean = loads.inFlight.nonEmpty

/** One line of the tree. */
final case class Row(node: Node, depth: Int)

object Explorer:

  /** Lines the details panel moves on Page Up / Page Down. */
  val Page = 10

  /** The first state, with the root open and its loads on the way. */
  def start(root: Node): (Explorer, List[Cmd]) =
    val empty = Explorer(root, Loads.empty, Set(root), root, None, 0, running = true)
    ensureLoaded(empty, empty.needs(root))

  def update(state: Explorer, msg: Msg): (Explorer, List[Cmd]) = msg match
    case Msg.Loaded(source, result) =>
      // Kept even if the user has moved on and the entry was dropped: a load that finished
      // before its cancellation landed is still a correct answer, and revisiting is free.
      val next = state.copy(loads = state.loads.updated(source, Loadable.from(result)))
      // An answer can say what else is needed: a table, once opened, names what its panel and
      // its children are read from. Asked for now, as selecting and opening would have.
      val open = next.rows.map(_.node).filter(next.expanded)
      ensureLoaded(next, next.needs(next.selected) ++ open.flatMap(next.feeds))
    case Msg.Redraw => (state, Nil)
    case Msg.Pressed(key) => pressed(state, key)

  private def pressed(state: Explorer, key: Key): (Explorer, List[Cmd]) =
    val rows = state.rows
    val at = rows.indexWhere(_.node == state.selected).max(0)
    def moveTo(index: Int) = select(state, rows(index.max(0).min(rows.size - 1)).node)
    key match
      case Key.Up => moveTo(at - 1)
      case Key.Down => moveTo(at + 1)
      case Key.Home => moveTo(0)
      case Key.End => moveTo(rows.size - 1)
      case Key.PageUp => (state.copy(scroll = (state.scroll - Page).max(0)), Nil)
      case Key.PageDown =>
        // Bounded by the content, so Page Up always comes straight back. How much of it fits
        // on screen is the frame's business, not the state's.
        val height = state.panel.tabs.lift(state.currentTab).fold(0)(_.height)
        (state.copy(scroll = (state.scroll + Page).min((height - 1).max(0))), Nil)
      case Key.NextTab => (switchTab(state, +1), Nil)
      case Key.PreviousTab => (switchTab(state, -1), Nil)
      case Key.Quit => (state.copy(running = false), Nil)
      case Key.Right =>
        val node = state.selected
        if !state.isExpandable(node) then (state, Nil)
        else if !state.expanded(node) then
          ensureLoaded(state.copy(expanded = state.expanded + node), state.feeds(node).toList)
        else state.children(node).headOption.fold((state, Nil))(select(state, _))
      case Key.Left =>
        val node = state.selected
        if state.expanded(node) && node != state.root then (state.copy(expanded = state.expanded - node), Nil)
        else
          // The parent is the nearest row above that sits one level shallower.
          val depth = rows(at).depth
          rows.take(at).findLast(_.depth == depth - 1).fold((state, Nil))(row => select(state, row.node))

  private def switchTab(state: Explorer, step: Int): Explorer =
    val tabs = state.panel.tabs
    if tabs.size < 2 then state
    else
      val next = Math.floorMod(state.currentTab + step, tabs.size)
      state.copy(tab = Some(tabs(next).name), scroll = 0)

  /** Moves the selection, starting what the new node needs and cancelling what nothing needs.
    *
    * A load is still needed while the selected node draws from it or an open node lists its
    * children from it. A source that is not cancellable — a listing, which also builds the tree
    * — is left to finish.
    */
  private def select(state: Explorer, node: Node): (Explorer, List[Cmd]) =
    if node == state.selected then (state, Nil)
    else
      val moved = state.copy(selected = node, scroll = 0)
      val wanted = (moved.needs(node) ++ moved.expanded.toList.flatMap(moved.feeds)).toSet
      val abandoned = moved.loads.inFlight.filter(source => source.cancellable && !wanted(source))
      val pruned = moved.copy(loads = abandoned.foldLeft(moved.loads)(_.removed(_)))
      val (loaded, cmds) = ensureLoaded(pruned, pruned.needs(node))
      (loaded, abandoned.toList.sortBy(_.toString).map(Cmd.Cancel(_)) ::: cmds)

  /** Starts each load that has not started yet and has not already answered. */
  private def ensureLoaded(state: Explorer, sources: List[Source[?]]): (Explorer, List[Cmd]) =
    sources.foldLeft((state, List.empty[Cmd])) { case ((current, cmds), source) =>
      if current.loads.contains(source) then (current, cmds)
      else (current.copy(loads = current.loads.started(source)), cmds :+ Cmd.Load(source))
    }

/** A key, in the explorer's terms. The screen decides which physical keys produce which. */
enum Key:
  case Up, Down, Left, Right, Home, End, PageUp, PageDown, NextTab, PreviousTab, Quit

/** Everything that can change the state. */
enum Msg:
  case Pressed(key: Key)

  /** A load has answered. Typed by its source, so the answer cannot be filed under the wrong one. */
  case Loaded[A](source: Source[A], result: Either[List[String], A])

  /** The terminal changed size: nothing in the state changes, but the frame has to be redrawn. */
  case Redraw

/** A load the state asks for, described rather than run. */
enum Cmd:
  case Load(source: Source[?])
  case Cancel(source: Source[?])
