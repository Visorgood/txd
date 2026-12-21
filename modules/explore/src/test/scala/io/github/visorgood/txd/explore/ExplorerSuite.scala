// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

import io.github.visorgood.txd.*

/** `Explorer.update`, with no terminal, no catalog and no threads: messages in, state and loads out.
  *
  * Over the toy catalog and formats in [[Toy]]: what is tested here is the walk, which knows no
  * format. What Iceberg's and Parquet's nodes say is tested in their own modules.
  */
class ExplorerSuite extends munit.FunSuite:

  private val session = Toy.session()
  private val root = CatalogRoot(session)

  private val prod = NamespaceNode(session, Namespace.parse("prod"))
  private val events = NamespaceNode(session, Namespace.parse("prod.events"))
  private val clicksName = "prod.events.clicks"
  private val clicks = TableNode(session, TableName.parse(clicksName))
  private val impressions = TableNode(session, TableName.parse("prod.events.impressions"))

  private def opened(name: String) = Opened(session, TableName.parse(name))
  private val clicksTable = Toy.Table(TableName.parse(clicksName), session)

  private enum Kind:
    case Namespace, Table

  private def listed(namespace: Option[String], names: (String, Kind)*): Msg =
    val entries = names.toList.map {
      case (name, Kind.Namespace) => CatalogEntry.NamespaceEntry(Namespace.parse(name))
      case (name, Kind.Table) => CatalogEntry.TableEntry(TableName.parse(name))
    }
    Msg.Loaded(Listing(session, namespace.fold(Namespace.root)(Namespace.parse)), Right(entries))

  /** Applies messages in order, keeping every load asked for along the way. */
  private def run(state: Explorer, msgs: Msg*): (Explorer, List[Cmd]) =
    msgs.foldLeft((state, List.empty[Cmd])) { case ((current, asked), msg) =>
      val (next, cmds) = Explorer.update(current, msg)
      (next, asked ::: cmds)
    }

  private def press(keys: Key*): Seq[Msg] = keys.map(Msg.Pressed(_))

  private def lines(panel: Panel, tab: Int = 0): List[String] =
    View.lines(panel.tabs(tab), 200).toList.map(View.plain)

  /** The warehouse with `prod.events` listed and expanded, and the selection on `events`. */
  private val atEvents: Explorer =
    val (start, _) = Explorer.start(root)
    run(
      start,
      Seq(listed(None, "prod" -> Kind.Namespace, "staging" -> Kind.Namespace)) ++
        press(Key.Down, Key.Right) ++
        Seq(listed(Some("prod"), "prod.events" -> Kind.Namespace)) ++
        press(Key.Down, Key.Right) ++
        Seq(listed(Some("prod.events"), "prod.events.clicks" -> Kind.Table, "prod.events.impressions" -> Kind.Table))*
    )._1

  /** On `clicks`, opened by its format and expanded. */
  private val atClicks: Explorer =
    run(atEvents, Msg.Pressed(Key.Down), Msg.Loaded(opened(clicksName), Right(clicksTable)), Msg.Pressed(Key.Right))._1

  // -- below a table: made-up files, so nothing is read ----------------------

  private val files = Toy.FilesNode(clicksTable)
  private val log = Toy.LogNode(clicksTable)
  private def file(path: String) = Toy.FileNode(clicksTable, path)
  private val blocks = Toy.BlockFile("a.blk", session)

  private val health = Toy.HealthNode(clicksTable)

  /** The table's files listed and opened, the selection on them: below the table's health. */
  private val atFiles: Explorer =
    val listing = List("a.blk" -> "blocks", "b.blk" -> "blocks", "c.puffin" -> "puffin")
    run(
      atClicks,
      Msg.Pressed(Key.Right),
      Msg.Pressed(Key.Down),
      Msg.Loaded(Toy.Files(clicksTable), Right(listing)),
      Msg.Pressed(Key.Right)
    )._1

  private def select(node: Node, from: Explorer): (Explorer, List[Cmd]) =
    val rows = from.rows.map(_.node)
    val steps = rows.indexOf(node) - rows.indexOf(from.selected)
    assert(rows.contains(node), s"${node.toString} is not in the tree:\n${rows.mkString("\n")}")
    run(from, Seq.fill(steps.abs)(Msg.Pressed(if steps > 0 then Key.Down else Key.Up))*)

  /** On `a.blk`, with its index read: three blocks. */
  private val onFile: Explorer =
    val (state, _) = select(file("a.blk"), atFiles)
    Explorer.update(state, Msg.Loaded(blocks.index, Right(List(10L, 20L, 30L))))._1

  private val long: Explorer =
    val (start, _) = Explorer.start(root)
    run(start, listed(None, (1 to 25).map(i => s"ns$i" -> Kind.Namespace)*))._1

  // -- starting and listing --------------------------------------------------

  test("it starts on the warehouse, open, with its listing on the way") {
    val (state, cmds) = Explorer.start(root)
    assertEquals(state.selected, root)
    assertEquals(state.rows, Vector(Row(root, 0)))
    assertEquals(cmds, List(Cmd.Load(Listing(session, Namespace.root))))
    assertEquals(state.panel.title, "http://localhost:8181/catalog --warehouse demo")
    assertEquals(state.label(root), "demo")
    assertEquals(lines(state.panel), List("loading…"))
  }

  test("a listing that arrives becomes children in the tree and the panel's contents") {
    val (start, _) = Explorer.start(root)
    val (state, cmds) = run(start, listed(None, "prod" -> Kind.Namespace))
    assertEquals(state.rows, Vector(Row(root, 0), Row(prod, 1)))
    assertEquals(lines(state.panel), List("CONTENTS", "1 namespace, 0 tables", "  NAME  KIND", "  prod  namespace"))
    assertEquals(cmds, Nil)
  }

  test("selecting a namespace lists it, so its panel has something to show before it is opened") {
    val (start, _) = Explorer.start(root)
    val (state, cmds) = run(start, listed(None, "prod" -> Kind.Namespace), Msg.Pressed(Key.Down))
    assertEquals(state.selected, prod)
    assertEquals(state.expanded(prod), false)
    assertEquals(cmds, List(Cmd.Load(Listing(session, Namespace.parse("prod")))))
  }

  test("opening a namespace already being listed does not list it twice") {
    val (start, _) = Explorer.start(root)
    val (_, cmds) = run(start, Seq(listed(None, "prod" -> Kind.Namespace)) ++ press(Key.Down, Key.Right)*)
    assertEquals(cmds, List(Cmd.Load(Listing(session, Namespace.parse("prod")))))
  }

  test("nested namespaces and tables are indented under what contains them") {
    assertEquals(
      atEvents.rows.map(row => (row.node, row.depth)),
      Vector(
        root -> 0,
        prod -> 1,
        events -> 2,
        clicks -> 3,
        impressions -> 3,
        NamespaceNode(session, Namespace.parse("staging")) -> 1
      )
    )
    assertEquals(atEvents.rows.map(row => atEvents.label(row.node)).drop(3).take(2), Vector("clicks", "impressions"))
  }

  test("a failed listing shows the failure in the panel, and marks the node") {
    val failure = Failure.NamespaceNotFound("prod.events", Toy.ref)
    val failed =
      Explorer.update(atEvents, Msg.Loaded(Listing(session, Namespace.parse("prod.events")), Left(failure)))._1
    assertEquals(lines(failed.panel), Render.failure.lines(failure))
    assertEquals(
      failed.panel.tabs.head.sections,
      List(Section.Text(Render.failure.lines(failure).map(line => List(Cell(line, Tone.Bad)))))
    )
    assertEquals(failed.children(events), Nil)
    assertEquals(failed.status(events), Some(Loadable.Failed(failure)))
  }

  test("a listing is never cancelled: it also builds the tree") {
    val (start, _) = Explorer.start(root)
    val (state, cmds) = run(start, Seq(listed(None, "prod" -> Kind.Namespace)) ++ press(Key.Down, Key.Up)*)
    assertEquals(cmds, List(Cmd.Load(Listing(session, Namespace.parse("prod")))))
    assertEquals(state.loads(Listing(session, Namespace.parse("prod"))), Some(Loadable.Loading))
  }

  // -- tables: opened by their format ----------------------------------------

  test("selecting a table opens it, and once open, loads what its format's panel shows") {
    val (state, cmds) = run(atEvents, Msg.Pressed(Key.Down))
    assertEquals(state.selected, clicks)
    assertEquals(cmds, List(Cmd.Load(opened(clicksName))))
    assertEquals(state.panel.title, "prod.events.clicks")
    assertEquals(state.status(clicks), Some(Loadable.Loading))
    val (open, more) = run(state, Msg.Loaded(opened(clicksName), Right(clicksTable)))
    assertEquals(more, List(Cmd.Load(Toy.Summary(clicksTable))))
    assertEquals(open.status(clicks), Some(Loadable.Loading))
    val described = run(open, Msg.Loaded(Toy.Summary(clicksTable), Right("a toy")))._1
    assertEquals(lines(described.panel), List("a toy"))
    assertEquals(described.status(clicks), None)
  }

  test("a table that cannot be opened says why, in its panel and in the tree") {
    val failure = Failure.TableNotFound("prod.events.clicks", Toy.ref)
    val (state, _) = run(atEvents, Msg.Pressed(Key.Down), Msg.Loaded(opened(clicksName), Left(failure)))
    assertEquals(lines(state.panel), Render.failure.lines(failure))
    assertEquals(state.status(clicks), Some(Loadable.Failed(failure)))
  }

  test("a table that could not be opened is opened again when the selection comes back to it") {
    val failure = Failure.CatalogUnreachable(Toy.ref.location, "connection refused")
    val (failed, _) = run(atEvents, Msg.Pressed(Key.Down), Msg.Loaded(opened(clicksName), Left(failure)))
    val (away, _) = run(failed, Msg.Pressed(Key.Down))
    assertEquals(away.loads(opened(clicksName)), Some(Loadable.Failed(failure)), "kept while away: the tree marks it")
    val (back, cmds) = run(away, Msg.Pressed(Key.Up))
    assertEquals(cmds, List(Cmd.Cancel(opened("prod.events.impressions")), Cmd.Load(opened(clicksName))))
    assertEquals(back.loads(opened(clicksName)), Some(Loadable.Loading))
  }

  test("another load answering does not retry a failure: one that keeps failing would be read in a loop") {
    val failure = Failure.CatalogUnreachable(Toy.ref.location, "connection refused")
    val (failed, _) = run(atEvents, Msg.Pressed(Key.Down), Msg.Loaded(opened(clicksName), Left(failure)))
    val (_, cmds) = run(failed, Msg.Loaded(Listing(session, Namespace.parse("staging")), Right(Nil)))
    assertEquals(cmds, Nil)
  }

  test("moving off a table still opening cancels that load and forgets it") {
    val (state, cmds) = run(atEvents, press(Key.Down, Key.Down)*)
    assertEquals(
      cmds,
      List(
        Cmd.Load(opened(clicksName)),
        Cmd.Cancel(opened(clicksName)),
        Cmd.Load(opened("prod.events.impressions"))
      )
    )
    assertEquals(state.loads(opened(clicksName)), None)
  }

  test("coming back to a cancelled table opens it again") {
    val (_, cmds) = run(atEvents, press(Key.Down, Key.Down, Key.Up)*)
    assertEquals(cmds.count(_ == Cmd.Load(opened(clicksName))), 2)
  }

  test("an answer that lands after its cancellation is kept, and asks for nothing more") {
    val (moved, _) = run(atEvents, press(Key.Down, Key.Down)*)
    val (state, cmds) = run(moved, Msg.Loaded(opened(clicksName), Right(clicksTable)))
    assertEquals(state.loads(opened(clicksName)), Some(Loadable.Loaded(clicksTable)))
    assertEquals(cmds, Nil, "nobody is looking at clicks")
  }

  test("a table opens onto its health, then what its format puts below it, without loading any of it yet") {
    assertEquals(atClicks.children(clicks), List(health, files, log))
    assertEquals(
      atClicks.rows.map(_.node).filter(node => node == health || node == files || node == log),
      Vector(health, files, log)
    )
    assertEquals(atClicks.loads(Toy.Files(clicksTable)), None)
    assertEquals(atClicks.loads(Toy.Checks(clicksTable)), None)
  }

  test("a table's health shows its format's own tabs, the findings first") {
    val (onHealth, _) = run(atClicks, Msg.Pressed(Key.Right))
    val (state, _) = run(
      onHealth,
      Msg.Loaded(Toy.Checks(clicksTable), Right(List(Toy.longLog(5)))),
      Msg.Loaded(Toy.Log(clicksTable), Right(List("a", "b", "c", "d", "e")))
    )
    assertEquals(state.panel.title, "prod.events.clicks · health")
    assertEquals(state.panel.tabs.map(_.name), List("Checks", "Log"))
    assertEquals(
      lines(state.panel),
      List(
        "CHECKS",
        "against what the table declares, findings first, largest first",
        "! toy.log.max-entries",
        "  against  3 · toy-default",
        "  what     5 entries, 3 kept",
        "  fix      toy trim"
      )
    )
    assertEquals(lines(state.panel, 1), List("5 entries"))
  }

  test("a table expanded before it has opened shows its children once it has") {
    val (early, _) = run(atEvents, press(Key.Down, Key.Right)*)
    assertEquals(early.children(clicks), Nil)
    assert(early.expanded(clicks))
    val (open, _) = run(early, Msg.Loaded(opened(clicksName), Right(clicksTable)))
    assertEquals(open.children(clicks), List(health, files, log))
  }

  test("→ on an open node steps into its first child, which loads what it shows") {
    val (state, cmds) = run(atClicks, Msg.Pressed(Key.Right))
    assertEquals(state.selected, health)
    // The table's own summary had not answered, and nothing on screen needs it any more.
    assertEquals(
      cmds,
      List(Cmd.Cancel(Toy.Summary(clicksTable)), Cmd.Load(Toy.Checks(clicksTable)), Cmd.Load(Toy.Log(clicksTable)))
    )
  }

  test("a leaf ignores →") {
    val (onLog, _) = run(atClicks, press(Key.Right, Key.Down, Key.Down)*)
    assertEquals(onLog.selected, log)
    assertEquals(Explorer.update(onLog, Msg.Pressed(Key.Right)), (onLog, Nil))
  }

  // -- moving back -----------------------------------------------------------

  test("← on a closed node goes to its parent") {
    assertEquals(run(atEvents, press(Key.Down, Key.Left)*)._1.selected, events)
  }

  test("← on an open node closes it and stays") {
    val (state, _) = run(atEvents, Msg.Pressed(Key.Left))
    assertEquals(state.selected, events)
    assertEquals(state.expanded(events), false)
    assert(!state.rows.exists(_.node == clicks))
  }

  test("the warehouse cannot be closed, and has no parent to go to") {
    val (state, _) = run(atEvents, press(Key.Home, Key.Left)*)
    assertEquals(state.selected, root)
    assert(state.expanded(root))
  }

  test("the selection stops at the first and the last row") {
    assertEquals(run(atEvents, press(Key.Home, Key.Up)*)._1.selected, root)
    assertEquals(
      run(atEvents, press(Key.End, Key.Down)*)._1.selected,
      NamespaceNode(session, Namespace.parse("staging"))
    )
  }

  // -- files: handed to their format ------------------------------------------

  test(
    "a file in a format this build reads asks for what the format needs when selected; one it cannot read is a leaf"
  ) {
    val (onBlocks, cmds) = select(file("a.blk"), atFiles)
    assertEquals(cmds, List(Cmd.Load(blocks.index)))
    assert(onBlocks.isExpandable(file("a.blk")))
    val (onPuffin, more) = select(file("c.puffin"), onBlocks)
    val passing = Toy.BlockFile("b.blk", session).index
    assertEquals(more, List(Cmd.Cancel(blocks.index), Cmd.Load(passing), Cmd.Cancel(passing)))
    assert(!onPuffin.isExpandable(file("c.puffin")))
    assertEquals(onPuffin.panel.tabs.map(_.name), List("File"))
  }

  test("an opened file keeps its format's load when the selection moves on") {
    val (onBlocks, _) = select(file("a.blk"), atFiles)
    val (expanded, _) = run(onBlocks, Msg.Pressed(Key.Right))
    val (moved, cmds) = run(expanded, Msg.Pressed(Key.Down))
    assertEquals(moved.selected, file("b.blk"))
    assertEquals(cmds, List(Cmd.Load(Toy.BlockFile("b.blk", session).index)))
    assertEquals(moved.loads(blocks.index), Some(Loadable.Loading))
  }

  test("an open node keeps the load its children come from after the selection leaves it") {
    val loading = atFiles.copy(loads = atFiles.loads.removed(Toy.Files(clicksTable)).started(Toy.Files(clicksTable)))
    val (moved, cmds) = run(loading, Msg.Pressed(Key.Down))
    assertEquals(moved.selected, log)
    assertEquals(cmds, List(Cmd.Load(Toy.Log(clicksTable))))
    val closed = loading.copy(expanded = loading.expanded - files)
    assertEquals(run(closed, Msg.Pressed(Key.Down))._2.head, Cmd.Cancel(Toy.Files(clicksTable)))
  }

  test("a file opens onto the parts its format finds in it, which here are leaves") {
    val (open, _) = run(onFile, press(Key.Right, Key.Right)*)
    assertEquals(open.children(file("a.blk")), List(0, 1, 2).map(Toy.Block(blocks, _)))
    assertEquals(open.selected, Toy.Block(blocks, 0))
    assert(!open.isExpandable(Toy.Block(blocks, 0)))
    assertEquals(open.title(Toy.Block(blocks, 2)), "a.blk · block 2")
    assertEquals(lines(run(open, press(Key.Down, Key.Down)*)._1.panel), List("30 bytes"))
  }

  test("a file its format cannot read is marked, and only the format's tabs say why") {
    val failure = Failure.StorageUnreadable("disk on fire")
    val (onBlocks, _) = select(file("a.blk"), atFiles)
    val (broken, _) = run(onBlocks, Msg.Loaded(blocks.index, Left(failure)))
    assertEquals(broken.status(file("a.blk")), Some(Loadable.Failed(failure)))
    assertEquals(broken.panel.tabs.map(_.name), List("File", "Blocks", "Index"))
    assertEquals(lines(broken.panel, 1), Render.failure.lines(failure))
    assertEquals(lines(broken.panel, 0), List("a.blk"))
  }

  test("a format's tabs are there before its load answers, so the tab bar does not jump") {
    val (onBlocks, _) = select(file("a.blk"), atFiles)
    assertEquals(onBlocks.panel.tabs.map(_.name), List("File", "Blocks", "Index"))
    assertEquals(lines(onBlocks.panel, 2), List("loading…"))
  }

  // -- tabs --------------------------------------------------------------------

  test("[ and ] cycle through a panel's tabs from the tree; ← and → do, once the panel has the focus") {
    assertEquals(onFile.panel.tabs.map(_.name), List("File", "Blocks", "Index"))
    assertEquals(run(onFile, press(Key.Char(']'), Key.Char(']'))*)._1.currentTab, 2)
    assertEquals(run(onFile, press(Key.Char('['))*)._1.currentTab, 2)
    assertEquals(run(onFile, press(Key.Char(']'), Key.Char(']'), Key.Char(']'))*)._1.currentTab, 0)
    val inPanel = run(onFile, press(Key.NextTab)*)._1
    assertEquals(inPanel.focus, Focus.Panel)
    assertEquals(run(inPanel, press(Key.Right, Key.Right)*)._1.currentTab, 2)
    assertEquals(run(inPanel, press(Key.Left)*)._1.currentTab, 2)
  }

  test("the chosen tab stays chosen on the next file, and falls back to the first where it is missing") {
    val onIndex = run(onFile, press(Key.Char('['))*)._1
    val (next, _) = run(onIndex, Msg.Pressed(Key.Down))
    assertEquals(next.selected, file("b.blk"))
    assertEquals(next.panel.tabs(next.currentTab).name, "Index")
    val (onPuffin, _) = run(next, Msg.Pressed(Key.Down))
    assertEquals(onPuffin.currentTab, 0)
    assertEquals(onPuffin.tab, Some("Index"), "still the choice for the next file that has it")
  }

  test("switching tabs resets the scroll; a panel with one tab ignores it") {
    val scrolled = onFile.copy(scroll = 3)
    assertEquals(run(scrolled, press(Key.Char(']'))*)._1.scroll, 0)
    assertEquals(run(atFiles, press(Key.Char(']'))*)._1, atFiles)
  }

  // -- scrolling and quitting ------------------------------------------------

  test("Page Down stops at the last line of the tab, Page Up at the first") {
    // A heading, what it shows, a header row and 25 rows.
    assertEquals(long.panel.tabs.head.height, 28)
    assertEquals(run(long, press(Key.PageDown, Key.PageDown, Key.PageDown, Key.PageDown)*)._1.scroll, 27)
    assertEquals(run(long, press(Key.PageDown, Key.PageUp, Key.PageUp)*)._1.scroll, 0)
  }

  test("Tab gives the panel the focus: the arrows scroll it a line at a time, and the selection stays") {
    val (inPanel, _) = run(long, press(Key.NextTab, Key.Down, Key.Down, Key.Char('j'))*)
    assertEquals((inPanel.focus, inPanel.scroll, inPanel.selected), (Focus.Panel, 3, long.selected))
    assertEquals(run(inPanel, press(Key.Up, Key.Char('k'))*)._1.scroll, 1)
    assertEquals(run(inPanel, press(Key.End)*)._1.scroll, 27)
    assertEquals(run(inPanel, press(Key.Home)*)._1.scroll, 0)
    val (back, _) = run(inPanel, press(Key.Escape)*)
    assertEquals((back.focus, back.running, back.scroll), (Focus.Tree, true, 3))
    assertEquals(run(inPanel, press(Key.NextTab)*)._1.focus, Focus.Tree)
  }

  test("once the screen says how much fits, scrolling stops at the last screenful, and a page is a screenful") {
    val (sized, _) = run(long, Msg.Viewport(10, 80), Msg.Pressed(Key.NextTab))
    assertEquals(sized.maxScroll, 18)
    assertEquals(run(sized, press(Key.End, Key.Up)*)._1.scroll, 17)
    assertEquals(run(sized, press(Key.PageDown)*)._1.scroll, 9)
    // A screen that grows pulls the scroll back with it.
    val (bottom, _) = run(sized, press(Key.End)*)
    assertEquals(run(bottom, Msg.Viewport(20, 80))._1.scroll, 8)
  }

  test("in the panel, / n N search the tree and give the focus back to it") {
    val (inPanel, _) = run(atEvents, press(Key.NextTab)*)
    val (searching, _) = run(inPanel, press(Key.Char('/'), Key.Char('c'))*)
    assertEquals((searching.focus, searching.selected), (Focus.Tree, clicks))
  }

  test("the README's keys: Tab, ] and ↓ scroll the next tab, Esc goes back to the tree and quits nothing") {
    assert(onFile.panel.tabs.size > 1)
    val (inPanel, _) = run(onFile, press(Key.NextTab, Key.Char(']'), Key.Down)*)
    assertEquals((inPanel.focus, inPanel.selected, inPanel.currentTab), (Focus.Panel, onFile.selected, 1))
    val (back, _) = run(inPanel, press(Key.Escape, Key.Escape)*)
    assertEquals((back.focus, back.running, back.selected), (Focus.Tree, true, onFile.selected))
  }

  test("a panel is built once for what it reads: another load answering, or a scroll, keeps it") {
    val panel = onFile.panel
    assert(onFile.copy(scroll = 2).panel eq panel)
    val (other, _) = run(onFile, Msg.Loaded(Listing(session, Namespace.parse("staging")), Right(Nil)))
    assert(other.panel eq panel)
  }

  test("moving the selection resets the scroll") {
    assertEquals(run(long, press(Key.PageDown, Key.Down)*)._1.scroll, 0)
  }

  test("q stops the loop") {
    assertEquals(run(atEvents, Msg.Pressed(Key.Quit))._1.running, false)
  }

  // -- keys as typed -----------------------------------------------------------

  test("letters do what vi and less have them do: j k h l move, q quits, Enter opens like →") {
    assertEquals(run(atEvents, press(Key.Char('j'))*)._1.selected, clicks)
    assertEquals(run(atEvents, press(Key.Char('j'), Key.Char('k'))*)._1.selected, events)
    assertEquals(run(atEvents, press(Key.Char('h'))*)._1.expanded(events), false)
    assertEquals(run(atEvents, press(Key.Char('q'))*)._1.running, false)
    assertEquals(run(atEvents, press(Key.Escape)*)._1, atEvents)
    assertEquals(run(atEvents, press(Key.Down, Key.Enter)*), run(atEvents, press(Key.Down, Key.Right)*))
    assertEquals(run(atEvents, press(Key.Char('x'))*)._1, atEvents)
  }

  test("a Cyrillic layout's letters act as the Latin ones on the same keys: й quits, к reloads, о л move") {
    assertEquals(run(atEvents, press(Key.Char('о'))*)._1.selected, clicks)
    assertEquals(run(atEvents, press(Key.Char('о'), Key.Char('л'))*)._1.selected, events)
    assertEquals(run(atEvents, press(Key.Char('й'))*)._1.running, false)
    assertEquals(run(atEvents, press(Key.NextTab, Key.Char('й'))*)._1.running, false)
    assertEquals(run(onFile, Msg.Pressed(Key.Char('к'))), run(onFile, Msg.Pressed(Key.Char('r'))))
    assertEquals(run(atEvents, press(Key.Char('ъ'))*), run(atEvents, press(Key.Char(']'))*))
    // A search is typed as it is.
    assertEquals(run(atEvents, press(Key.Char('/'), Key.Char('й'))*)._1.search.map(_.text), Some("й"))
  }

  // -- search ------------------------------------------------------------------

  test("/ and a few letters move the selection to the first row whose name holds them, whatever the case") {
    val (state, cmds) = run(atEvents, press(Key.Char('/'), Key.Char('I'), Key.Char('m'))*)
    assertEquals(state.search.map(_.text), Some("Im"))
    assertEquals(state.selected, impressions)
    // `i` stopped on clicks first, and opening it was given up when `m` moved on.
    assertEquals(
      cmds,
      List(Cmd.Load(opened(clicksName)), Cmd.Cancel(opened(clicksName)), Cmd.Load(opened("prod.events.impressions")))
    )
  }

  test("each letter searches again from where the search started, the starting row included") {
    val (state, _) = run(atEvents, press(Key.Char('/'), Key.Char('s'))*)
    assertEquals(state.selected, events)
    assertEquals(
      run(state, press(Key.Char('t'), Key.Char('a'))*)._1.selected,
      NamespaceNode(session, Namespace.parse("staging"))
    )
    assertEquals(run(state, press(Key.Char('t'), Key.Char('a'), Key.Backspace, Key.Backspace)*)._1.selected, events)
  }

  test("Enter keeps the match and remembers the search; n and N find the next and the previous, round the end") {
    val (kept, _) = run(atEvents, press(Key.Char('/'), Key.Char('p'), Key.Enter)*)
    assertEquals((kept.selected, kept.search, kept.query), (impressions, None, Some("p")))
    val (next, _) = run(kept, press(Key.Char('n'))*)
    assertEquals(next.selected, prod) // past staging and demo, round to the top
    assertEquals(run(next, press(Key.Char('N'))*)._1.selected, impressions)
    // The only match is found again from itself.
    val (only, _) = run(atEvents, press(Key.Char('/'), Key.Char('c'), Key.Enter, Key.Char('n'))*)
    assertEquals(only.selected, clicks)
  }

  test("Esc gives the search up and goes back to where it started; q while searching is a letter") {
    val (typed, _) = run(atEvents, press(Key.Char('/'), Key.Char('q'))*)
    assert(typed.running)
    assertEquals(typed.search.map(_.text), Some("q"))
    val (back, _) = run(typed, press(Key.Escape)*)
    assertEquals((back.selected, back.search, back.running), (events, None, true))
  }

  test("a search finds nothing on a row that is not on screen: what a closed node holds may not be read") {
    val closed = run(atEvents, press(Key.Left)*)._1
    assertEquals(run(closed, press(Key.Char('/'), Key.Char('c'), Key.Char('l'))*)._1.selected, events)
  }

  // -- what is kept of answers nothing reads ----------------------------------

  private def blockFile(i: Int) = f"f$i%03d.blk"
  private def indexOf(i: Int) = Toy.BlockFile(blockFile(i), session).index

  /** The table's files listed as `count` block files and opened, the selection on them. */
  private def manyFiles(count: Int): Explorer =
    val listing = List.tabulate(count)(i => blockFile(i) -> "blocks")
    run(
      atClicks,
      Msg.Pressed(Key.Right),
      Msg.Pressed(Key.Down),
      Msg.Loaded(Toy.Files(clicksTable), Right(listing)),
      Msg.Pressed(Key.Right)
    )._1

  /** Steps down onto each of the next `count` files, answering each one's index in `tookMs`. */
  private def walk(from: Explorer, count: Int, tookMs: Long = 0): Explorer =
    (0 until count).foldLeft(from) { (state, _) =>
      val (moved, cmds) = run(state, Msg.Pressed(Key.Down))
      val asked = cmds.collect { case Cmd.Load(index: Toy.Index) => index }
      run(moved, asked.map(Msg.Loaded(_, Right(List(1L)), tookMs))*)._1
    }

  private def kept(state: Explorer, count: Int): List[Int] =
    (0 until count).filter(i => state.loads.contains(indexOf(i))).toList

  test("answers nothing on screen reads are kept up to a budget, and past it the oldest are dropped") {
    val count = Retained.CheapBudget + 5
    val walked = walk(manyFiles(count), count)
    assertEquals(walked.selected, file(blockFile(count - 1)))
    assertEquals(kept(walked, count), (count - 1 - Retained.CheapBudget until count).toList)
    // What the open nodes list their children from stays, however old.
    assert(walked.loads.contains(Toy.Files(clicksTable)))
    assert(walked.loads.contains(opened(clicksName)))
    // Going back to a dropped one reads it again.
    val (back, cmds) = select(file(blockFile(0)), walked)
    assert(cmds.contains(Cmd.Load(indexOf(0))), cmds)
    assertEquals(back.loads(indexOf(0)), Some(Loadable.Loading))
  }

  test("a slow answer is not pushed out by cheap ones, only by more slow ones than its budget") {
    val count = 1 + Retained.CheapBudget + 5 + Retained.SlowBudget + 1
    val slow = walk(manyFiles(count), 1, tookMs = Retained.SlowMs)
    val cheap = walk(slow, Retained.CheapBudget + 5)
    assert(kept(cheap, count).contains(0), kept(cheap, count))
    // The last of them is selected, so read: the others fill the budget, and push the first out.
    val slower = walk(cheap, Retained.SlowBudget + 1, tookMs = Retained.SlowMs)
    assert(!kept(slower, count).contains(0), kept(slower, count))
  }

  test("an answer read again is the newest: the one dropped is the least recently read, not the first answered") {
    val sources = (0 to Retained.CheapBudget).map(indexOf)
    val answered = sources.foldLeft(Retained())(_.answered(_, tookMs = 0))
    val (readAgain, dropped) = answered.read(Set(sources.head))
    assertEquals(dropped, Set.empty)
    assertEquals(readAgain.read(Set.empty)._2, Set[Source[?]](sources(1)))
  }

  // -- reloading ----------------------------------------------------------------

  test("r below a table opens the table again, then goes back down to where it was as the tree answers") {
    val (onIndex, _) = run(onFile, Msg.Pressed(Key.Char(']')))
    val (reloaded, cmds) = run(onIndex, Msg.Pressed(Key.Char('r')))
    assertEquals(cmds, List(Cmd.Load(opened(clicksName))))
    assertEquals(reloaded.selected, clicks)
    val listing = List("a.blk" -> "blocks", "b.blk" -> "blocks")
    val (reopened, more) = run(reloaded, Msg.Loaded(opened(clicksName), Right(clicksTable)))
    assertEquals((reopened.selected, more), (files, List(Cmd.Load(Toy.Files(clicksTable)))))
    val (back, last) = run(reopened, Msg.Loaded(Toy.Files(clicksTable), Right(listing)))
    assertEquals((back.selected, last), (file("a.blk"), List(Cmd.Load(blocks.index))))
    assertEquals((back.tab, back.restoring), (onIndex.tab, None))
  }

  test("going back after r stops where a label is no longer there, and a key gives it up") {
    val (reloaded, _) = run(onFile, Msg.Pressed(Key.Char('r')), Msg.Loaded(opened(clicksName), Right(clicksTable)))
    val (gone, _) = run(reloaded, Msg.Loaded(Toy.Files(clicksTable), Right(List("b.blk" -> "blocks"))))
    assertEquals((gone.selected, gone.restoring), (files, None))
    val (moved, _) =
      run(reloaded, Msg.Pressed(Key.Up), Msg.Loaded(Toy.Files(clicksTable), Right(List("a.blk" -> "blocks"))))
    assertEquals(moved.restoring, None)
    assertNotEquals(moved.selected, file("a.blk"))
  }

  test("r on a table opens it again, and closes what was open below it") {
    val (onTable, _) = select(clicks, atFiles)
    assert(onTable.expanded(files))
    val (reloaded, cmds) = run(onTable, Msg.Pressed(Key.Char('r')))
    assert(cmds.contains(Cmd.Load(opened(clicksName))), cmds)
    assert(reloaded.expanded(clicks) && !reloaded.expanded(files), reloaded.expanded)
  }

  test("r retries a failure, with the panel in focus too; a load on its way is left to answer") {
    val failure = Failure.StorageUnreadable("disk on fire")
    val (onBlocks, _) = select(file("a.blk"), atFiles)
    val (broken, _) = run(onBlocks, Msg.Loaded(blocks.index, Left(failure)), Msg.Pressed(Key.NextTab))
    val (retried, cmds) = run(broken, Msg.Pressed(Key.Char('r')))
    assertEquals(cmds, List(Cmd.Load(opened(clicksName))))
    assertEquals((retried.focus, retried.loads(blocks.index)), (Focus.Panel, None))
    assertEquals(run(retried, Msg.Pressed(Key.Char('r')))._2, Nil)
  }

  test("closing a node closes what is open below it, so what those read can be forgotten") {
    val (onTable, _) = select(clicks, atFiles)
    val (closed, _) = run(onTable, Msg.Pressed(Key.Left))
    assert(!closed.expanded(clicks) && !closed.expanded(files), closed.expanded)
  }
