// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import dev.tamboui.tui.event.{KeyCode, KeyEvent, KeyModifiers}
import io.github.visorgood.txd.CatalogEntry.Kind

/** `Tui`: which keys mean what, and what a frame looks like, drawn into a buffer instead of a terminal. */
class TuiSuite extends munit.FunSuite:

  private val catalog = CatalogRef("http://localhost:8181/catalog", Some("demo"))

  private def listed(state: Explorer, node: Node, names: (String, Kind)*): Explorer =
    Explorer.update(state, Msg.Listed(node, Right(names.toList.map(CatalogEntry(_, _)))))._1

  private val opened: Explorer =
    val (start, _) = Explorer.start(catalog)
    listed(start, Node.Warehouse, "prod" -> Kind.Namespace, "orders" -> Kind.Table)

  // -- keys ------------------------------------------------------------------

  test("arrows move, Enter opens like →, and q, Esc and Ctrl-C all quit") {
    assertEquals(Tui.keyOf(KeyEvent.ofKey(KeyCode.UP)), Some(Key.Up))
    assertEquals(Tui.keyOf(KeyEvent.ofKey(KeyCode.ENTER)), Some(Key.Right))
    assertEquals(Tui.keyOf(KeyEvent.ofChar('q')), Some(Key.Quit))
    assertEquals(Tui.keyOf(KeyEvent.ofKey(KeyCode.ESCAPE)), Some(Key.Quit))
    assertEquals(Tui.keyOf(KeyEvent.ofChar('c', KeyModifiers.CTRL)), Some(Key.Quit))
  }

  test("the vi keys move too; any other letter means nothing") {
    assertEquals(
      List('h', 'j', 'k', 'l').map(c => Tui.keyOf(KeyEvent.ofChar(c))),
      List(Key.Left, Key.Down, Key.Up, Key.Right).map(Some(_))
    )
    assertEquals(Tui.keyOf(KeyEvent.ofChar('x')), None)
  }

  // -- frames ----------------------------------------------------------------

  test("the tree on the left, the selected node's panel on the right, the keys at the bottom") {
    // A table is foldable too — it opens onto its history and refs — so it gets ▸ like a namespace.
    assertEquals(
      Tui.snapshot(opened, width = 60, height = 6),
      List(
        "╭ catalog ───────╮╭ http://localhost:8181/catalog --warehou╮",
        "│▾ demo          ││prod    namespace                       │",
        "│  ▸ prod        ││orders  table                           │",
        "│  ▸ orders      ││                                        │",
        "╰────────────────╯╰────────────────────────────────────────╯",
        " ↑↓ move  → open  ← back  PgUp PgDn scroll  q quit"
      )
    )
  }

  test("a node waiting for its load is marked, and the status line says something is loading") {
    val waiting = Explorer.update(opened, Msg.Pressed(Key.Down))._1 // prod: now being listed
    val frame = Tui.snapshot(waiting, width = 70, height = 6)
    assert(frame(2).contains("▸ prod …"), frame.mkString("\n"))
    assert(frame.last.endsWith("loading…"), frame.mkString("\n"))
  }

  test("a failed load is marked in the tree and its failure fills the panel") {
    val waiting = Explorer.update(opened, Msg.Pressed(Key.Down))._1
    val broken =
      Explorer.update(waiting, Msg.Listed(Node.Namespace("prod"), Left(List("error: cannot reach the catalog"))))._1
    val frame = Tui.snapshot(broken, width = 70, height = 6)
    assert(frame.exists(_.contains("▸ prod ✗")), frame.mkString("\n"))
    assert(frame.exists(_.contains("error: cannot reach the catalog")), frame.mkString("\n"))
  }

  test("a panel wider than its pane is clipped, not wrapped") {
    val wide = Explorer
      .update(
        Explorer.update(opened, Msg.Pressed(Key.End))._1,
        Msg.Loaded(Node.Table("orders"), Right(List("x" * 200, "second line")))
      )
      ._1
    val frame = Tui.snapshot(wide, width = 60, height = 6)
    assert(frame(2).contains("second line"), frame.mkString("\n"))
  }
