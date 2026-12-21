// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*
import dev.tamboui.tui.event.{KeyCode, KeyEvent, KeyModifiers}
import io.github.visorgood.txd.iceberg.*
import io.github.visorgood.txd.parquet.{Encryption, FooterSource, ParquetFile, ParquetFooter}
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.inmemory.InMemoryCatalog
import org.apache.iceberg.types.Types
import org.apache.iceberg.{PartitionSpec, Schema}

import scala.jdk.CollectionConverters.*

/** `Tui`: which keys mean what, and what a frame looks like, drawn into a buffer instead of a terminal. */
class TuiSuite extends munit.FunSuite:

  private val session = Toy.session()

  private enum Kind:
    case Namespace, Table

  private def listed(state: Explorer, namespace: Option[String], names: (String, Kind)*): Explorer =
    val entries = names.toList.map {
      case (name, Kind.Namespace) => CatalogEntry.NamespaceEntry(Namespace.parse(name))
      case (name, Kind.Table) => CatalogEntry.TableEntry(TableName.parse(name))
    }
    val listing = Listing(session, namespace.fold(Namespace.root)(Namespace.parse))
    Explorer.update(state, Msg.Loaded(listing, Right(entries)))._1

  private val opened: Explorer =
    val (start, _) = Explorer.start(CatalogRoot(session))
    listed(start, None, "prod" -> Kind.Namespace, "orders" -> Kind.Table)

  // -- keys ------------------------------------------------------------------

  test("keys arrive as they are: arrows, Enter, Esc, Backspace; only Ctrl-C means quit whatever is going on") {
    assertEquals(Tui.keyOf(KeyEvent.ofKey(KeyCode.UP)), Some(Key.Up))
    assertEquals(Tui.keyOf(KeyEvent.ofKey(KeyCode.ENTER)), Some(Key.Enter))
    assertEquals(Tui.keyOf(KeyEvent.ofKey(KeyCode.ESCAPE)), Some(Key.Escape))
    assertEquals(Tui.keyOf(KeyEvent.ofKey(KeyCode.BACKSPACE)), Some(Key.Backspace))
    assertEquals(Tui.keyOf(KeyEvent.ofChar('c', KeyModifiers.CTRL)), Some(Key.Quit))
  }

  test("letters arrive as letters: what q or j does is the explorer's to decide, since a search types them") {
    assertEquals(
      List('q', 'j', '/', 'N').map(c => Tui.keyOf(KeyEvent.ofChar(c))),
      List('q', 'j', '/', 'N').map(c => Some(Key.Char(c)))
    )
  }

  test("Tab moves to the next tab and Shift-Tab to the previous one") {
    assertEquals(Tui.keyOf(KeyEvent.ofKey(KeyCode.TAB)), Some(Key.NextTab))
    assertEquals(Tui.keyOf(KeyEvent.ofKey(KeyCode.TAB, KeyModifiers.SHIFT)), Some(Key.PreviousTab))
    assertEquals(List('[', ']').map(c => Tui.keyOf(KeyEvent.ofChar(c))), List(Some(Key.Char('[')), Some(Key.Char(']'))))
  }

  // -- frames ----------------------------------------------------------------

  test("the tree on the left, the selected node's panel on the right, the keys at the bottom") {
    // A table is foldable too – it opens onto its metadata, snapshots, manifests, files, storage and refs.
    assertEquals(
      Tui.snapshot(opened, width = 60, height = 8),
      List(
        "╭ catalog ──────────╮╭ http://localhost:8181/catalog --ware╮",
        "│▾ demo             ││CONTENTS                             │",
        "│  ▸ prod           ││1 namespace, 1 table                 │",
        "│  ▸ orders         ││  NAME    KIND                       │",
        "│                   ││  prod    namespace                  │",
        "│                   ││  orders  table                      │",
        "╰───────────────────╯╰─────────────────────────────────────╯",
        " ↑↓ move  → open  ← back  Tab panel  [ ] view  / fi"
      )
    )
  }

  test("a node waiting for its load is marked, and the status line says something is loading") {
    val waiting = Explorer.update(opened, Msg.Pressed(Key.Down))._1 // prod: now being listed
    val frame = Tui.snapshot(waiting, width = 80, height = 6)
    assert(frame(2).contains("▸ prod …"), frame.mkString("\n"))
    assert(frame.last.endsWith("loading…"), frame.mkString("\n"))
  }

  test("a failed load is marked in the tree and its failure fills the panel") {
    val waiting = Explorer.update(opened, Msg.Pressed(Key.Down))._1
    val broken = Explorer
      .update(
        waiting,
        Msg.Loaded(
          Listing(session, Namespace.parse("prod")),
          Left(Failure.CatalogUnreachable("http://localhost:8181/catalog", "connection refused"))
        )
      )
      ._1
    val frame = Tui.snapshot(broken, width = 80, height = 6)
    assert(frame.exists(_.contains("▸ prod ✗")), frame.mkString("\n"))
    assert(frame.exists(_.contains("error: cannot reach the catalog")), frame.mkString("\n"))
  }

  test("a panel with several tabs shows them in a bar above the current one") {
    val table = Explorer.update(opened, Msg.Pressed(Key.End))._1
    val described = Explorer
      .update(
        table,
        Msg.Loaded(Opened(session, TableName.parse("orders")), Left(Failure.TableNotFound("orders", session.ref)))
      )
      ._1
    // A failure is one view, so no bar: the tab bar is for a node that has loaded.
    assert(!Tui.snapshot(described, 100, 8).exists(_.contains("Overview")))
    val file = TuiSuite.fileState()
    val frame = Tui.snapshot(file, width = 120, height = 12)
    assert(frame(1).contains("File │ Columns │ Deletes │ Row groups │ Footer"), frame.mkString("\n"))
    assert(frame(2).contains("FILE"), frame.mkString("\n"))
    // The footer was read: its tab shows it, not a load on its way.
    val footer = Tui.snapshot(file.copy(tab = Some("Footer")), width = 120, height = 12)
    assert(!footer.exists(_.contains("loading")), footer.mkString("\n"))
  }

  test("a tab bar too narrow for every tab keeps the current one in it, and marks what is out of sight") {
    // File, Columns, Deletes, Row groups and Footer: a title and a space either side, a divider each.
    val lengths = List(4, 7, 7, 10, 6)
    assertEquals(Tui.tabWindow(lengths, 0, 100), (0, 5))
    assertEquals(Tui.tabWindow(lengths, 0, 37), (0, 3))
    assertEquals(Tui.tabWindow(lengths, 4, 37), (2, 5))
    // Too narrow for even the current one: it alone, cut.
    assertEquals(Tui.tabWindow(lengths, 3, 5), (3, 4))
    val file = TuiSuite.fileState()
    val first = Tui.snapshot(file, width = 60, height = 12)
    assert(first(1).contains("File │ Columns │ Deletes") && first(1).contains("›"), first.mkString("\n"))
    val last = Tui.snapshot(file.copy(tab = Some("Footer")), width = 60, height = 12)
    assert(last(1).contains("‹") && last(1).contains("Deletes │ Row groups │ Footer"), last.mkString("\n"))
  }

  test("a long file name is cut in the middle, keeping both ends") {
    assertEquals(Tui.middle("00000-3-8b4c2d1e-aaaa-bbbb-cccc-0123456789ab-00001.parquet", 21), "00000-3-8b…01.parquet")
    assertEquals(Tui.middle("short.parquet", 21), "short.parquet")
  }

  test("a hint too long for the row keeps its start, and the label shares the row with it") {
    val puffin = "00000-353-6629eef4-0497-451c-9067-412c87106dc9-00001-deletes.puffin"
    val hint = Some("dv for 00000-326-6629eef4-0497-451c-9067-412c87106dc9-00001.parquet")
    val (label, shown) = Tui.fitted(puffin, hint, room = 60)
    assertEquals((label.length, shown.length), (16, 44))
    assert(label.startsWith("00000-35") && label.endsWith(".puffin"), label)
    assert(shown.startsWith("  dv for 00000-326-6629") && shown.endsWith("00001.parquet"), shown)
    // In a deep tree at 160 columns, the task number that tells the data files apart still shows.
    assert(Tui.fitted(puffin, hint, room = 42)._2.startsWith("  dv for 00000-326"), Tui.fitted(puffin, hint, 42))
    assertEquals(Tui.fitted("health", Some("pos"), room = 60), ("health", "  pos"))
    // Little room: the hint keeps its kind; none, and the label has the row.
    assertEquals(Tui.fitted(puffin, hint, room = 28), (Tui.middle(puffin, 24), "  dv"))
    assertEquals(Tui.fitted(puffin, hint, room = 16), (Tui.middle(puffin, 16), ""))
  }

  test("rows wider than the panel are clipped, not wrapped") {
    val wide = listed(opened, None, ("x" * 200) -> Kind.Table, "second" -> Kind.Table)
    val frame = Tui.snapshot(wide, width = 60, height = 8)
    assert(frame(5).contains("second"), frame.mkString("\n"))
  }

object TuiSuite:

  /** A Parquet data file of an Iceberg table selected, its footer read: a panel with every tab.
    *
    * The table is real, in memory, because the nodes hold one; its one file is made up.
    */
  def fileState(): Explorer =
    val name = "staging.pageviews"
    val path = "s3://lake/pageviews/data/de.parquet"
    val memory = InMemoryCatalog()
    memory.initialize("memory", Map.empty[String, String].asJava)
    memory.createNamespace(org.apache.iceberg.catalog.Namespace.of("staging"))
    val schema = Schema(Types.NestedField.required(1, "id", Types.LongType.get))
    val loaded = memory.createTable(TableIdentifier.parse(name), schema, PartitionSpec.unpartitioned)
    val session = Session(IcebergConnection(CatalogRef.at("memory"), memory), Modules.registry)
    val table = IcebergTable(IcebergTableRef(TableName.parse(name), loaded), session)
    val key = PartitionKey(0, PartitionTuple.empty)
    val row = FileRow(
      Content.Data,
      path,
      "parquet",
      key,
      Nil,
      10,
      100,
      Nil,
      false,
      Nil,
      Nil,
      None,
      Some(1),
      Some(1),
      None,
      None,
      None,
      None
    )
    val footer = ParquetFooter(100, 20, None, Encryption.Unencrypted, Nil, Nil, Vector.empty)
    val manifest = "memory://staging/pageviews/metadata/m0.avro"
    val summary =
      PartitionSummary(key, Nil, PartitionTotals.empty.copy(dataFiles = 1, recordCount = 10, dataSizeInBytes = 100))
    val loads = Loads.empty
      .updated(
        IcebergSource.Partitions(table),
        Loadable.Loaded(PartitionIndex(Some(1), Map(0 -> "unpartitioned"), Vector(summary), Map.empty))
      )
      .updated(
        IcebergSource.Partition(table, key),
        Loadable.Loaded(PartitionFiles(key, Vector(row.copy(manifest = Some(manifest)))))
      )
      .updated(IcebergSource.FileMetrics(table, manifest, key, path), Loadable.Loaded(Nil))
      .updated(
        FooterSource(ParquetFile(table.storage, path, session)(FileHints.none)),
        Loadable.Loaded(footer)
      )
    val open = Set(table.root, IcebergNode.Partitions(table), IcebergNode.Partition(table, key))
    Explorer(table.root, loads, open, IcebergNode.ContentFile(table, key, path), None, 0, running = true)
