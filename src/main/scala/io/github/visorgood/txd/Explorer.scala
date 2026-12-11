// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

/** The state of `explore` and the one function that changes it.
  *
  * Pure on purpose: nothing here reads a catalog, a file, a key or a clock. A key press or a
  * finished load arrives as a [[Msg]]; [[Explorer.update]] answers with the next state and the
  * loads it wants started, as [[Cmd]] values. `Explore` runs those and feeds their results back
  * in, and `Tui` draws whatever state comes out. Everything that decides what the user sees is
  * therefore testable without a terminal and without threads.
  */
final case class Explorer(
    catalog: CatalogRef,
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
    walk(Node.Warehouse, 0)

  /** What is known below a node. Children that come from a load appear when it has answered. */
  def children(node: Node): List[Node] = node match
    case Node.Warehouse | Node.Namespace(_) =>
      loaded(Source.Listing(Node.namespaceOf(node))).fold(Nil)(_.map(Node.of))
    case Node.Table(name) => List(Node.Partitions(name), Node.Snapshots(name), Node.Refs(name))
    case Node.Partitions(table) =>
      loaded(Source.Files(table)).fold(Nil)(_.partitions.map(partition => Node.Partition(table, partition.key)))
    case Node.Partition(table, key) =>
      loaded(Source.Files(table))
        .fold(Nil)(_.byPartition.getOrElse(key, Vector.empty).toList.map(file => Node.File(table, file.path)))
    case Node.File(table, path) =>
      loaded(Source.Footer(table, path))
        .fold(Nil)(_.rowGroups.toList.map(group => Node.RowGroup(table, path, group.ordinal)))
    case Node.RowGroup(table, path, ordinal) =>
      loaded(Source.Footer(table, path))
        .flatMap(_.rowGroups.lift(ordinal))
        .fold(Nil)(_.columns.toList.map(chunk => Node.ColumnChunk(table, path, ordinal, chunk.path)))
    case Node.ColumnChunk(_, _, _, _) | Node.Snapshots(_) | Node.Refs(_) => Nil

  /** Whether → can open the node. A file can when it is Parquet: its row groups are below it. */
  def isExpandable(node: Node): Boolean = node match
    case Node.File(table, path) => fileRow(table, path).exists(_.format == "parquet")
    case Node.ColumnChunk(_, _, _, _) | Node.Snapshots(_) | Node.Refs(_) => false
    case _ => true

  /** The loads the node's panel is drawn from. */
  def needs(node: Node): List[Source[?]] = node match
    case Node.Warehouse | Node.Namespace(_) => List(Source.Listing(Node.namespaceOf(node)))
    case Node.Table(name) => List(Source.Description(name))
    case Node.Snapshots(table) => List(Source.History(table))
    case Node.Refs(table) => List(Source.Refs(table))
    case Node.Partitions(table) => List(Source.Files(table))
    case Node.Partition(table, _) => List(Source.Files(table))
    case Node.File(table, path) =>
      // The footer is fetched as soon as a Parquet file is selected, not when it is opened: its
      // panel has a row-group tab, and selecting is the moment the user asks to see it.
      Source.Files(table) :: (if isExpandable(node) then List(Source.Footer(table, path)) else Nil)
    case Node.RowGroup(table, path, _) => List(Source.Files(table), Source.Footer(table, path))
    case Node.ColumnChunk(table, path, _, _) => List(Source.Files(table), Source.Footer(table, path))

  /** The load the node's children come from, if they come from one. */
  def feeds(node: Node): Option[Source[?]] = node match
    case Node.Warehouse | Node.Namespace(_) => Some(Source.Listing(Node.namespaceOf(node)))
    case Node.Partitions(table) => Some(Source.Files(table))
    case Node.Partition(table, _) => Some(Source.Files(table))
    case Node.File(table, path) => Option.when(isExpandable(node))(Source.Footer(table, path))
    case Node.RowGroup(table, path, _) => Some(Source.Footer(table, path))
    case _ => None

  /** How the node's loads stand, for the marker beside it in the tree: failed beats loading. */
  def status(node: Node): Option[Loadable[Any]] =
    val states = (needs(node) ++ feeds(node)).distinct.flatMap(loads(_))
    states
      .collectFirst { case failed: Loadable.Failed[?] => failed }
      .orElse(states.collectFirst { case Loadable.Loading => Loadable.Loading })

  /** The name a tree row shows: short, since the indentation carries the rest. */
  def label(node: Node): String = node match
    case Node.Warehouse => catalog.warehouseName
    case Node.Namespace(name) => name.split('.').last
    case Node.Table(name) => name.split('.').last
    case Node.Partitions(_) => "partitions"
    case Node.Partition(table, key) => partitionLabel(table, key)
    case Node.File(_, path) => path.substring(path.lastIndexOf('/') + 1)
    case Node.RowGroup(_, _, ordinal) => s"row group $ordinal"
    case Node.ColumnChunk(_, _, _, column) => column
    case Node.Snapshots(_) => "snapshots"
    case Node.Refs(_) => "refs"

  /** A dim word after the label, where the label alone is ambiguous or hides something. */
  def hint(node: Node): Option[String] = node match
    case Node.Partition(table, key) =>
      loaded(Source.Files(table)).filter(_.isEvolved).map(_ => s"spec ${key.specId}")
    case Node.File(table, path) => fileRow(table, path).filter(_.content.isDelete).map(_.content.tag)
    case _ => None

  /** The full name, for the panel heading, where there is room for it. */
  def title(node: Node): String = node match
    case Node.Warehouse => catalog.asArguments
    case Node.Namespace(name) => name
    case Node.Table(name) => name
    case Node.Partitions(table) => s"$table · partitions"
    case Node.Partition(table, key) => s"$table · ${partitionLabel(table, key)}"
    case Node.File(table, _) => s"$table · ${label(node)}"
    case Node.RowGroup(table, path, ordinal) => s"${label(Node.File(table, path))} · row group $ordinal"
    case Node.ColumnChunk(table, path, ordinal, column) =>
      s"${label(Node.File(table, path))} · row group $ordinal · $column"
    case Node.Snapshots(table) => s"$table · snapshots"
    case Node.Refs(table) => s"$table · refs"

  def loaded[A](source: Source[A]): Option[A] =
    loads(source).collect { case Loadable.Loaded(value) => value }

  def fileRow(table: String, path: String): Option[FileRow] =
    loaded(Source.Files(table)).flatMap(_.byPath.get(path))

  /** `country=US/event_ts_day=2026-09-07`, unescaped: Iceberg's path is the key, this is for reading. */
  private def partitionLabel(table: String, key: PartitionKey): String =
    if key.isUnpartitioned then "unpartitioned"
    else
      loaded(Source.Files(table))
        .flatMap(_.byPartition.get(key))
        .flatMap(_.headOption)
        .fold(key.path)(_.partitionValues.map(value => s"${value.field}=${value.value}").mkString("/"))

  /** What the details pane shows for the selected node. */
  def panel: Panel = Panels.of(this)

  /** The tab on screen: the one last chosen, if this panel has it, or else its first. */
  def currentTab: Int = tab.map(name => panel.tabs.indexWhere(_.name == name)).filter(_ >= 0).getOrElse(0)

  def isLoading: Boolean = loads.inFlight.nonEmpty

object Explorer:

  /** Lines the details panel moves on Page Up / Page Down. */
  val Page = 10

  /** The first state, with the warehouse open and its listing on the way. */
  def start(catalog: CatalogRef): (Explorer, List[Cmd]) =
    val empty = Explorer(catalog, Loads.empty, Set(Node.Warehouse), Node.Warehouse, None, 0, running = true)
    ensureLoaded(empty, empty.needs(Node.Warehouse))

  def update(state: Explorer, msg: Msg): (Explorer, List[Cmd]) = msg match
    case Msg.Loaded(source, result) =>
      // Kept even if the user has moved on and the entry was dropped: a load that finished
      // before its cancellation landed is still a correct answer, and revisiting is free.
      (state.copy(loads = state.loads.updated(source, Loadable.from(result))), Nil)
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
        if state.expanded(node) && node != Node.Warehouse then (state.copy(expanded = state.expanded - node), Nil)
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
    * children from it. Listings are never cancelled: they are one cheap call each, and a
    * half-finished one is still worth finishing for the tree.
    */
  private def select(state: Explorer, node: Node): (Explorer, List[Cmd]) =
    if node == state.selected then (state, Nil)
    else
      val moved = state.copy(selected = node, scroll = 0)
      val wanted = (moved.needs(node) ++ moved.expanded.toList.flatMap(moved.feeds)).toSet
      val abandoned = moved.loads.inFlight.filterNot(source => wanted(source) || source.isInstanceOf[Source.Listing])
      val pruned = moved.copy(loads = abandoned.foldLeft(moved.loads)(_.removed(_)))
      val (loaded, cmds) = ensureLoaded(pruned, pruned.needs(node))
      (loaded, abandoned.toList.sortBy(_.toString).map(Cmd.Cancel(_)) ::: cmds)

  /** Starts each load that has not started yet and has not already answered. */
  private def ensureLoaded(state: Explorer, sources: List[Source[?]]): (Explorer, List[Cmd]) =
    sources.foldLeft((state, List.empty[Cmd])) { case ((current, cmds), source) =>
      if current.loads.contains(source) then (current, cmds)
      else (current.copy(loads = current.loads.started(source)), cmds :+ Cmd.Load(source))
    }

/** Where a load comes from, and — in its type parameter — what it yields.
  *
  * A GADT: each case fixes `A`, so `Source.Files(t)` is a `Source[TableFiles]`. Matching on a
  * `Source[A]` then tells the compiler what `A` is in each branch, which is how `Explore` turns
  * a source into a value of exactly the right type without a cast, and how [[Loads]] hands back
  * a `TableFiles` for a `Source.Files` without the caller matching on a wrapper.
  */
enum Source[A]:
  case Listing(namespace: Option[String]) extends Source[List[CatalogEntry]]
  case Description(table: String) extends Source[TableDescription]
  case History(table: String) extends Source[List[SnapshotRow]]
  case Refs(table: String) extends Source[List[RefRow]]

  /** Every live file of the current snapshot: one scan per table, shared by every node below it. */
  case Files(table: String) extends Source[TableFiles]

  /** One Parquet file's footer: shared by the file, its row groups and their column chunks. */
  case Footer(table: String, path: String) extends Source[ParquetFooter]

/** Everything asked for, by source: on its way, answered or failed. Absent means not asked for.
  *
  * A map whose value type depends on its key: a `Source[A]` maps to a `Loadable[A]`. Scala's
  * `Map` cannot say that, so the entries are stored as `Loadable[Any]` and the one cast is here,
  * in [[apply]]. It is sound because [[updated]] is the only way in, and it takes a source and a
  * value with the same `A`.
  */
final case class Loads private (private val entries: Map[Source[?], Loadable[Any]]):

  def apply[A](source: Source[A]): Option[Loadable[A]] =
    entries.get(source).map(_.asInstanceOf[Loadable[A]])

  def updated[A](source: Source[A], value: Loadable[A]): Loads = Loads(entries.updated(source, value))

  def started(source: Source[?]): Loads = Loads(entries.updated(source, Loadable.Loading))

  def removed(source: Source[?]): Loads = Loads(entries - source)

  def contains(source: Source[?]): Boolean = entries.contains(source)

  def inFlight: Set[Source[?]] = entries.collect { case (source, Loadable.Loading) => source }.toSet

object Loads:
  val empty: Loads = Loads(Map.empty)

/** A place in the catalog the explorer can stand on.
  *
  * Its own key: two nodes are the same place when they are equal, which is what lets the state
  * keep what was loaded for each one and find it again however the tree is folded.
  */
enum Node:
  case Warehouse
  case Namespace(name: String)
  case Table(name: String)

  /** The live files of the current snapshot, grouped as Iceberg's `partitions` table groups them. */
  case Partitions(table: String)
  case Partition(table: String, key: PartitionKey)
  case File(table: String, path: String)

  /** `group` and not `ordinal`: every enum case already has an `ordinal`, its position in the enum. */
  case RowGroup(table: String, path: String, group: Int)
  case ColumnChunk(table: String, path: String, group: Int, column: String)
  case Snapshots(table: String)
  case Refs(table: String)

object Node:
  def of(entry: CatalogEntry): Node = entry.kind match
    case CatalogEntry.Kind.Namespace => Namespace(entry.name)
    case CatalogEntry.Kind.Table => Table(entry.name)

  /** The namespace a listing node lists: none for the warehouse root. */
  def namespaceOf(node: Node): Option[String] = node match
    case Namespace(name) => Some(name)
    case _ => None

/** One line of the tree. */
final case class Row(node: Node, depth: Int)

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
