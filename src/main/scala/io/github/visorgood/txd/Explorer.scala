// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.Render.lines

/** The state of `explore` and the one function that changes it.
  *
  * Pure on purpose: nothing here reads a catalog, a key or a clock. A key press or a finished
  * load arrives as a [[Msg]]; [[Explorer.update]] answers with the next state and the loads it
  * wants started, as [[Cmd]] values. `Explore` runs those and feeds their results back in, and
  * `Tui` draws whatever state comes out. Everything that decides what the user sees is therefore
  * testable without a terminal and without threads.
  */
final case class Explorer(
    catalog: CatalogRef,
    /** What a namespace (or the warehouse root) contains: both the tree's children and its panel. */
    listings: Map[Node, Loadable[List[CatalogEntry]]],
    /** The rendered panel of every node that is not a listing: a table, its history, its refs. */
    details: Map[Node, Loadable[List[String]]],
    expanded: Set[Node],
    selected: Node,
    /** How far the details panel is scrolled, in lines. Reset whenever the selection moves. */
    scroll: Int,
    running: Boolean
):

  /** The tree as it is drawn: every node whose ancestors are all expanded, depth first. */
  def rows: Vector[Row] =
    def walk(node: Node, depth: Int): Vector[Row] =
      val below = if expanded(node) then children(node).toVector.flatMap(walk(_, depth + 1)) else Vector.empty
      Row(node, depth) +: below
    walk(Node.Warehouse, 0)

  /** What is known below a node. A listing that is still loading or failed has no children yet. */
  def children(node: Node): List[Node] = node match
    case Node.Warehouse | Node.Namespace(_) =>
      listings.get(node).collect { case Loadable.Loaded(entries) => entries.map(Node.of) }.getOrElse(Nil)
    case Node.Table(name) => List(Node.Snapshots(name), Node.Refs(name))
    case Node.Snapshots(_) | Node.Refs(_) => Nil

  /** The state of whatever load feeds this node's panel or children. */
  def loading(node: Node): Option[Loadable[Any]] =
    if node.isListing then listings.get(node) else details.get(node)

  /** What the details panel shows for the selected node. */
  def panel: Panel =
    val body: Loadable[List[String]] =
      if selected.isListing then
        listings.get(selected) match
          case Some(Loadable.Loaded(Nil)) => Loadable.Loaded(List("empty"))
          case Some(Loadable.Loaded(entries)) => Loadable.Loaded(entries.lines)
          case Some(Loadable.Failed(lines)) => Loadable.Failed(lines)
          case Some(Loadable.Loading) | None => Loadable.Loading
      else details.getOrElse(selected, Loadable.Loading)
    Panel(selected.title(catalog), body)

  def isLoading: Boolean =
    listings.values.exists(_ == Loadable.Loading) || details.values.exists(_ == Loadable.Loading)

object Explorer:

  /** Lines the details panel moves on Page Up / Page Down. */
  val Page = 10

  /** The first state, with the warehouse open and its listing on the way. */
  def start(catalog: CatalogRef): (Explorer, List[Cmd]) =
    val empty = Explorer(catalog, Map.empty, Map.empty, Set(Node.Warehouse), Node.Warehouse, 0, running = true)
    ensureLoaded(empty, Node.Warehouse)

  def update(state: Explorer, msg: Msg): (Explorer, List[Cmd]) = msg match
    case Msg.Listed(node, result) =>
      (state.copy(listings = state.listings.updated(node, Loadable.from(result))), Nil)
    case Msg.Loaded(node, result) =>
      // Kept even if the user has moved on and the entry was dropped: a load that finished
      // before its cancellation landed is still a correct answer, and revisiting is free.
      (state.copy(details = state.details.updated(node, Loadable.from(result))), Nil)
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
        val length = state.panel.body match
          case Loadable.Loaded(lines) => lines.size
          case Loadable.Failed(lines) => lines.size
          case Loadable.Loading => 0
        (state.copy(scroll = (state.scroll + Page).min((length - 1).max(0))), Nil)
      case Key.Quit => (state.copy(running = false), Nil)
      case Key.Right =>
        val node = state.selected
        if !node.isExpandable then (state, Nil)
        else if !state.expanded(node) then ensureLoaded(state.copy(expanded = state.expanded + node), node)
        else state.children(node).headOption.fold((state, Nil))(select(state, _))
      case Key.Left =>
        val node = state.selected
        if state.expanded(node) && node != Node.Warehouse then (state.copy(expanded = state.expanded - node), Nil)
        else
          // The parent is the nearest row above that sits one level shallower.
          val depth = rows(at).depth
          rows.take(at).findLast(_.depth == depth - 1).fold((state, Nil))(row => select(state, row.node))

  /** Moves the selection, starting the new node's load and cancelling the old one's.
    *
    * Only detail loads are cancelled. A listing also feeds the tree, so one that is under way is
    * worth finishing even when the user has moved past it.
    */
  private def select(state: Explorer, node: Node): (Explorer, List[Cmd]) =
    if node == state.selected then (state, Nil)
    else
      val previous = state.selected
      val abandoned = !previous.isListing && state.details.get(previous).contains(Loadable.Loading)
      val moved = state.copy(
        selected = node,
        scroll = 0,
        details = if abandoned then state.details - previous else state.details
      )
      val (loaded, cmds) = ensureLoaded(moved, node)
      (loaded, if abandoned then Cmd.Cancel(previous) :: cmds else cmds)

  /** Starts the load a node needs, unless it has started already or has already answered. */
  private def ensureLoaded(state: Explorer, node: Node): (Explorer, List[Cmd]) =
    node match
      case Node.Warehouse | Node.Namespace(_) =>
        if state.listings.contains(node) then (state, Nil)
        else (state.copy(listings = state.listings.updated(node, Loadable.Loading)), List(Cmd.LoadListing(node)))
      case Node.Table(_) | Node.Snapshots(_) | Node.Refs(_) =>
        if state.details.contains(node) then (state, Nil)
        else (state.copy(details = state.details.updated(node, Loadable.Loading)), List(Cmd.LoadDetails(node)))

/** A place in the catalog the explorer can stand on.
  *
  * Its own key: two nodes are the same place when they are equal, which is what lets the state
  * keep what was loaded for each one and find it again however the tree is folded.
  */
enum Node:
  case Warehouse
  case Namespace(name: String)
  case Table(name: String)
  case Snapshots(table: String)
  case Refs(table: String)

  /** Listed rather than loaded: its children and its panel come from the same `ls`. */
  def isListing: Boolean = this match
    case Warehouse | Namespace(_) => true
    case _ => false

  def isExpandable: Boolean = this match
    case Snapshots(_) | Refs(_) => false
    case _ => true

  /** The name a tree row shows: the last segment only, since the indentation carries the rest. */
  def label(catalog: CatalogRef): String = this match
    case Warehouse => catalog.warehouseName
    case Namespace(name) => name.split('.').last
    case Table(name) => name.split('.').last
    case Snapshots(_) => "snapshots"
    case Refs(_) => "refs"

  /** The full name, for the panel heading, where there is room for it. */
  def title(catalog: CatalogRef): String = this match
    case Warehouse => catalog.asArguments
    case Namespace(name) => name
    case Table(name) => name
    case Snapshots(table) => s"$table · snapshots"
    case Refs(table) => s"$table · refs"

object Node:
  def of(entry: CatalogEntry): Node = entry.kind match
    case CatalogEntry.Kind.Namespace => Namespace(entry.name)
    case CatalogEntry.Kind.Table => Table(entry.name)

/** One line of the tree. */
final case class Row(node: Node, depth: Int)

/** The details panel: a heading and what goes under it. */
final case class Panel(title: String, body: Loadable[List[String]])

/** Something that arrives later. Absent from its map means not asked for yet. */
enum Loadable[+A]:
  case Loading
  case Loaded(value: A)

  /** The rendered [[Failure]], so the panel says what the CLI would have said. */
  case Failed(lines: List[String])

object Loadable:
  def from[A](result: Either[List[String], A]): Loadable[A] = result.fold(Failed(_), Loaded(_))

/** A key, in the explorer's terms. `Tui` decides which physical keys produce which. */
enum Key:
  case Up, Down, Left, Right, Home, End, PageUp, PageDown, Quit

/** Everything that can change the state. */
enum Msg:
  case Pressed(key: Key)
  case Listed(node: Node, result: Either[List[String], List[CatalogEntry]])
  case Loaded(node: Node, result: Either[List[String], List[String]])

  /** The terminal changed size: nothing in the state changes, but the frame has to be redrawn. */
  case Redraw

/** A load the state asks for, described rather than run. */
enum Cmd:
  case LoadListing(node: Node)
  case LoadDetails(node: Node)
  case Cancel(node: Node)
