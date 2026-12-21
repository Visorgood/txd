// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import scala.annotation.unused

/** A place in the tree, and everything the explorer needs to know about it.
  *
  * The navigation protocol (docs/architecture.md, decision 5). Every format contributes nodes of
  * its own, and the explorer knows nothing else about them: it asks a node for its children, the
  * loads it needs and its panel, and draws what comes back. Each kind of node answers for itself
  * – a sealed family of case classes per format, not an enum matched on – so a new kind is a new
  * class, and nothing that walks the tree changes.
  *
  * A node is also a key. Two nodes are the same place when they are equal, which is what lets the
  * state keep what was loaded for each one, and find the selection again however the tree is
  * folded. So nodes are values – case classes and enum cases – and hold nothing that changes.
  *
  * Every question takes the loads so far: what a node shows depends on what has arrived.
  */
trait Node:
  /** The name a tree row shows: short, since the indentation carries the rest. */
  def label(loads: Loads): String

  /** The full name, for the panel heading. */
  def title(loads: Loads): String

  /** A dim word after the label, where the label alone is ambiguous or hides something. */
  def hint(loads: Loads): Option[String] = None

  /** What kind of thing it is, for the colour of its row. */
  def tone(@unused loads: Loads): Tone = Tone.Plain

  /** The loads the node's panel is drawn from: its title and tabs read no other, which is what
    * lets the explorer keep a panel until one of them changes.
    */
  def needs(loads: Loads): List[Source[?]]

  /** The load the node's children come from, if they come from one. */
  def feeds(loads: Loads): Option[Source[?]] = None

  /** Whether → can open the node. */
  def isExpandable(loads: Loads): Boolean = false

  /** What is known below the node. Children that come from a load appear when it has answered. */
  def children(loads: Loads): List[Node] = Nil

  /** What the details pane shows for the node. */
  def tabs(loads: Loads): List[Tab]

/** A read, described: a key in the loads, and the way to perform it.
  *
  * The Command pattern: a source knows how to fetch itself, so the loop runs any source without
  * knowing which axis it belongs to. Its type parameter is what it yields – `Source[ParquetFooter]`
  * – and that ties a load's answer to its key: [[Loads]] hands back a `ParquetFooter` for it, and a
  * `Msg.Loaded` cannot file an answer of another type under it.
  *
  * Sources are values too, compared as keys: case classes over names and over objects whose
  * identity is stable for a session.
  *
  * `A` is fixed by the source's class – `Partitions extends Source[PartitionIndex]` – never left
  * free. [[Loads]] relies on it: two equal sources must yield the same type, and a
  * `Generic[A](id)` would make `Generic[Int](1)` and `Generic[String](1)` one key.
  */
trait Source[A]:
  /** Performs the read. Blocking; runs on a thread that may be interrupted to cancel it. */
  def fetch(): A

  /** What went wrong, in the user's terms: what it threw, translated against what this read was
    * of. A value, rendered only by the panel that shows it – as the CLI would print it.
    */
  def failure(error: Throwable): Failure

  /** Whether moving away may cancel it. A load that builds the tree is worth finishing. */
  def cancellable: Boolean = true

  /** Whether reading it again opens anew what everything below was read from: a table, from its
    * catalog as it is now. `r` anywhere below reads this again, not only what the selection reads.
    */
  def reopens: Boolean = false

/** Everything asked for, by source: on its way, answered or failed. Absent means not asked for.
  *
  * A map whose value type depends on its key: a `Source[A]` maps to a `Loadable[A]`. Scala's
  * `Map` cannot say that, so the entries are stored as `Loadable[Any]` and the one cast is here,
  * in [[apply]]. It is sound because [[updated]] is the only way in, it takes a source and a
  * value with the same `A`, and equal sources have the same `A` (see [[Source]]).
  */
final case class Loads private (private val entries: Map[Source[?], Loadable[Any]]):

  def apply[A](source: Source[A]): Option[Loadable[A]] =
    entries.get(source).map(_.asInstanceOf[Loadable[A]])

  def loaded[A](source: Source[A]): Option[A] =
    apply(source).collect { case Loadable.Loaded(value) => value }

  def updated[A](source: Source[A], value: Loadable[A]): Loads = Loads(entries.updated(source, value))

  def started(source: Source[?]): Loads = Loads(entries.updated(source, Loadable.Loading))

  def removed(source: Source[?]): Loads = Loads(entries - source)

  def contains(source: Source[?]): Boolean = entries.contains(source)

  def inFlight: Set[Source[?]] = entries.collect { case (source, Loadable.Loading) => source }.toSet

object Loads:
  val empty: Loads = Loads(Map.empty)

/** Something that arrives later. Absent from its map means not asked for yet. */
enum Loadable[+A]:
  case Loading
  case Loaded(value: A)

  /** Why it never came. Kept as the value, so a retry, a colour or `--json` can tell one kind from
    * another; [[Panels.failed]] renders it as the CLI would.
    */
  case Failed(failure: Failure)

object Loadable:
  def from[A](result: Either[Failure, A]): Loadable[A] = result.fold(Failed(_), Loaded(_))

// ---------------------------------------------------------------- the catalog's own nodes

/** What a namespace, or the warehouse root, contains. Never cancelled: it also builds the tree. */
final case class Listing(session: Session, namespace: Namespace) extends Source[List[CatalogEntry]]:
  def fetch(): List[CatalogEntry] = session.catalog.list(namespace)
  def failure(error: Throwable): Failure = session.failure(error, namespace.toString)
  override def cancellable: Boolean = false

/** A table, resolved by its catalog and opened by its format: the root of everything below it. */
final case class Opened(session: Session, table: TableName) extends Source[TableReader]:
  def fetch(): TableReader = session.open(table)
  def failure(error: Throwable): Failure = session.failure(error, table.toString)
  override def reopens: Boolean = true

/** The warehouse, or a namespace in it: a listing, shown as its children and as its panel. */
sealed trait Listed extends Node:
  def session: Session
  def namespace: Namespace

  private def listing = Listing(session, namespace)

  def needs(loads: Loads): List[Source[?]] = List(listing)
  override def feeds(loads: Loads): Option[Source[?]] = Some(listing)
  override def isExpandable(loads: Loads): Boolean = true

  override def children(loads: Loads): List[Node] =
    loads
      .loaded(listing)
      .fold(Nil)(_.map {
        case CatalogEntry.NamespaceEntry(child) => NamespaceNode(session, child)
        case CatalogEntry.TableEntry(table) => TableNode(session, table)
      })

  def tabs(loads: Loads): List[Tab] = Panels.from(loads, listing)(Panels.listing)

final case class CatalogRoot(session: Session) extends Listed:
  def namespace: Namespace = Namespace.root
  def label(loads: Loads): String = session.ref.label
  def title(loads: Loads): String =
    session.ref.name.fold(session.ref.located)(named => s"$named · ${session.ref.located}")
  override def tone(loads: Loads): Tone = Tone.Name

final case class NamespaceNode(session: Session, namespace: Namespace) extends Listed:
  def label(loads: Loads): String = namespace.name
  def title(loads: Loads): String = namespace.toString
  override def tone(loads: Loads): Tone = Tone.Path

/** A table as the catalog lists it. Once opened, its format's root node answers for it.
  *
  * The one place the catalog axis hands over to the table format axis: everything below a table
  * – and its panel – comes from whatever `TableFormat` opened it.
  */
final case class TableNode(session: Session, table: TableName) extends Node:

  private def opened = Opened(session, table)
  private def reader(loads: Loads): Option[TableReader] = loads.loaded(opened)
  private def root(loads: Loads): Option[Node] = reader(loads).map(_.root)

  def label(loads: Loads): String = table.name
  def title(loads: Loads): String = table.toString
  override def hint(loads: Loads): Option[String] = root(loads).flatMap(_.hint(loads))

  def needs(loads: Loads): List[Source[?]] = opened :: root(loads).fold(Nil)(_.needs(loads))
  override def feeds(loads: Loads): Option[Source[?]] = root(loads).flatMap(_.feeds(loads)).orElse(Some(opened))
  override def isExpandable(loads: Loads): Boolean = true

  /** The format's health first, whatever the format (decision 14), then its own way down. */
  override def children(loads: Loads): List[Node] =
    reader(loads).fold(Nil)(opened => opened.health.toList ::: opened.root.children(loads))
  def tabs(loads: Loads): List[Tab] = Panels.from(loads, opened)(_.root.tabs(loads))
