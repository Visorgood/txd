// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.CatalogEntry.Kind

/** `Explorer.update`, with no terminal, no catalog and no threads: messages in, state and loads out. */
class ExplorerSuite extends munit.FunSuite:

  private val catalog = CatalogRef("http://localhost:8181/catalog", Some("demo"))

  private val prod = Node.Namespace("prod")
  private val events = Node.Namespace("prod.events")
  // A plain name too: an enum case constructor is typed as the enum, so `.name` is not on it.
  private val clicksName = "prod.events.clicks"
  private val clicks = Node.Table(clicksName)
  private val impressions = Node.Table("prod.events.impressions")

  private def entries(names: (String, Kind)*) = Right(names.toList.map(CatalogEntry(_, _)))

  /** Applies messages in order, keeping every load asked for along the way. */
  private def run(state: Explorer, msgs: Msg*): (Explorer, List[Cmd]) =
    msgs.foldLeft((state, List.empty[Cmd])) { case ((current, asked), msg) =>
      val (next, cmds) = Explorer.update(current, msg)
      (next, asked ::: cmds)
    }

  private def press(keys: Key*): Seq[Msg] = keys.map(Msg.Pressed(_))

  /** The warehouse with `prod.events` listed and expanded, and the selection on `events`. */
  private val atEvents: Explorer =
    val (start, _) = Explorer.start(catalog)
    run(
      start,
      Seq(Msg.Listed(Node.Warehouse, entries("prod" -> Kind.Namespace, "staging" -> Kind.Namespace))) ++
        press(Key.Down, Key.Right) ++
        Seq(Msg.Listed(prod, entries("prod.events" -> Kind.Namespace))) ++
        press(Key.Down, Key.Right) ++
        Seq(Msg.Listed(events, entries("prod.events.clicks" -> Kind.Table, "prod.events.impressions" -> Kind.Table)))*
    )._1

  // -- starting and listing --------------------------------------------------

  test("it starts on the warehouse, open, with its listing on the way") {
    val (state, cmds) = Explorer.start(catalog)
    assertEquals(state.selected, Node.Warehouse)
    assertEquals(state.rows, Vector(Row(Node.Warehouse, 0)))
    assertEquals(cmds, List(Cmd.LoadListing(Node.Warehouse)))
    assertEquals(state.panel, Panel("http://localhost:8181/catalog --warehouse demo", Loadable.Loading))
  }

  test("a listing that arrives becomes children in the tree and the panel's contents") {
    val (start, _) = Explorer.start(catalog)
    val (state, _) = run(start, Msg.Listed(Node.Warehouse, entries("prod" -> Kind.Namespace)))
    assertEquals(state.rows, Vector(Row(Node.Warehouse, 0), Row(prod, 1)))
    assertEquals(state.panel.body, Loadable.Loaded(List("prod  namespace")))
  }

  test("selecting a namespace lists it, so its panel has something to show before it is opened") {
    val (start, _) = Explorer.start(catalog)
    val (state, cmds) = run(start, Msg.Listed(Node.Warehouse, entries("prod" -> Kind.Namespace)), Msg.Pressed(Key.Down))
    assertEquals(state.selected, prod)
    assertEquals(state.expanded(prod), false)
    assertEquals(cmds, List(Cmd.LoadListing(prod)))
  }

  test("opening a namespace already being listed does not list it twice") {
    val (start, _) = Explorer.start(catalog)
    val (_, cmds) =
      run(start, Seq(Msg.Listed(Node.Warehouse, entries("prod" -> Kind.Namespace))) ++ press(Key.Down, Key.Right)*)
    assertEquals(cmds, List(Cmd.LoadListing(prod)))
  }

  test("nested namespaces and tables are indented under what contains them") {
    assertEquals(
      atEvents.rows.map(row => (row.node, row.depth)),
      Vector(
        Node.Warehouse -> 0,
        prod -> 1,
        events -> 2,
        clicks -> 3,
        impressions -> 3,
        Node.Namespace("staging") -> 1
      )
    )
  }

  test("a failed listing shows the failure in the panel") {
    val failed = Explorer.update(atEvents, Msg.Listed(events, Left(List("error: namespace not found: prod.events"))))._1
    assertEquals(failed.panel.body, Loadable.Failed(List("error: namespace not found: prod.events")))
    assertEquals(failed.children(events), Nil)
  }

  // -- tables and their loads ------------------------------------------------

  test("selecting a table loads its description") {
    val (state, cmds) = run(atEvents, Msg.Pressed(Key.Down))
    assertEquals(state.selected, clicks)
    assertEquals(cmds, List(Cmd.LoadDetails(clicks)))
    assertEquals(state.panel, Panel("prod.events.clicks", Loadable.Loading))
  }

  test("moving off a table still loading cancels that load and forgets it") {
    val (state, cmds) = run(atEvents, press(Key.Down, Key.Down)*)
    assertEquals(cmds, List(Cmd.LoadDetails(clicks), Cmd.Cancel(clicks), Cmd.LoadDetails(impressions)))
    assertEquals(state.details.get(clicks), None)
  }

  test("coming back to a cancelled table loads it again") {
    val (_, cmds) = run(atEvents, press(Key.Down, Key.Down, Key.Up)*)
    assertEquals(cmds.count(_ == Cmd.LoadDetails(clicks)), 2)
  }

  test("moving off a table that has loaded cancels nothing and keeps the answer") {
    val (state, cmds) =
      run(atEvents, Msg.Pressed(Key.Down), Msg.Loaded(clicks, Right(List("described"))), Msg.Pressed(Key.Down))
    assertEquals(cmds.collect { case cancel: Cmd.Cancel => cancel }, Nil)
    assertEquals(state.details.get(clicks), Some(Loadable.Loaded(List("described"))))
  }

  test("an answer that lands after its cancellation is kept, not thrown away") {
    val (state, _) =
      run(atEvents, Msg.Pressed(Key.Down), Msg.Pressed(Key.Down), Msg.Loaded(clicks, Right(List("late"))))
    assertEquals(state.details.get(clicks), Some(Loadable.Loaded(List("late"))))
  }

  test("a table opens onto its history and refs, which need no listing") {
    val (state, cmds) = run(atEvents, press(Key.Down, Key.Right)*)
    assertEquals(state.children(clicks), List(Node.Snapshots(clicksName), Node.Refs(clicksName)))
    assertEquals(cmds, List(Cmd.LoadDetails(clicks)))
  }

  test("→ on an open node steps into its first child") {
    val (state, cmds) = run(atEvents, press(Key.Down, Key.Right, Key.Right)*)
    assertEquals(state.selected, Node.Snapshots(clicksName))
    assertEquals(cmds.last, Cmd.LoadDetails(Node.Snapshots(clicksName)))
  }

  test("a history or a refs node is a leaf: → does nothing there") {
    val (onHistory, _) = run(atEvents, press(Key.Down, Key.Right, Key.Right)*)
    assertEquals(Explorer.update(onHistory, Msg.Pressed(Key.Right)), (onHistory, Nil))
  }

  // -- moving back -----------------------------------------------------------

  test("← on a closed node goes to its parent") {
    val (state, _) = run(atEvents, press(Key.Down, Key.Left)*)
    assertEquals(state.selected, events)
  }

  test("← on an open node closes it and stays") {
    val (state, _) = run(atEvents, Msg.Pressed(Key.Left))
    assertEquals(state.selected, events)
    assertEquals(state.expanded(events), false)
    assert(!state.rows.exists(_.node == clicks))
  }

  test("the warehouse cannot be closed, and has no parent to go to") {
    val (state, _) = run(atEvents, press(Key.Home, Key.Left)*)
    assertEquals(state.selected, Node.Warehouse)
    assert(state.expanded(Node.Warehouse))
  }

  test("the selection stops at the first and the last row") {
    assertEquals(run(atEvents, press(Key.Home, Key.Up)*)._1.selected, Node.Warehouse)
    assertEquals(run(atEvents, press(Key.End, Key.Down)*)._1.selected, Node.Namespace("staging"))
  }

  // -- scrolling and quitting ------------------------------------------------

  test("Page Down stops at the last line of the panel, Page Up at the first") {
    val loaded = run(atEvents, Msg.Pressed(Key.Down), Msg.Loaded(clicks, Right(List.tabulate(25)(_.toString))))._1
    assertEquals(run(loaded, press(Key.PageDown, Key.PageDown, Key.PageDown, Key.PageDown)*)._1.scroll, 24)
    assertEquals(run(loaded, press(Key.PageDown, Key.PageUp, Key.PageUp)*)._1.scroll, 0)
  }

  test("moving the selection resets the scroll") {
    val loaded = run(atEvents, Msg.Pressed(Key.Down), Msg.Loaded(clicks, Right(List.tabulate(25)(_.toString))))._1
    assertEquals(run(loaded, press(Key.PageDown, Key.Down)*)._1.scroll, 0)
  }

  test("q stops the loop") {
    assertEquals(run(atEvents, Msg.Pressed(Key.Quit))._1.running, false)
  }
