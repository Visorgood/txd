// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.CatalogEntry.Kind

/** `Explorer.update`, with no terminal, no catalog and no threads: messages in, state and loads out. */
class ExplorerSuite extends munit.FunSuite:

  private val catalog = CatalogRef("http://localhost:8181/catalog", Some("demo"))

  private val prod = Node.Namespace("prod")
  private val events = Node.Namespace("prod.events")
  // Plain names too: an enum case constructor is typed as the enum, so `.name` is not on it.
  private val clicksName = "prod.events.clicks"
  private val clicks = Node.Table(clicksName)
  private val impressions = Node.Table("prod.events.impressions")

  private def listed(namespace: Option[String], names: (String, Kind)*): Msg =
    Msg.Loaded(Source.Listing(namespace), Right(names.toList.map(CatalogEntry(_, _))))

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
    val (start, _) = Explorer.start(catalog)
    run(
      start,
      Seq(listed(None, "prod" -> Kind.Namespace, "staging" -> Kind.Namespace)) ++
        press(Key.Down, Key.Right) ++
        Seq(listed(Some("prod"), "prod.events" -> Kind.Namespace)) ++
        press(Key.Down, Key.Right) ++
        Seq(listed(Some("prod.events"), "prod.events.clicks" -> Kind.Table, "prod.events.impressions" -> Kind.Table))*
    )._1

  // -- below a table: made-up files and a footer, so nothing is read ---------

  private val tableName = "staging.pageviews"
  private val table = Node.Table(tableName)
  private val de = PartitionKey(0, "country=DE")
  private val us = PartitionKey(1, "country=US/event_ts_day=2026-09-07")
  private val dePath = "s3://lake/pageviews/data/country=DE/de.parquet"
  private val usPath = "s3://lake/pageviews/data/country=US/event_ts_day=2026-09-07/us.parquet"
  private val eqPath = "s3://lake/pageviews/data/country=DE/eq-deletes.parquet"
  private val dvPath = "s3://lake/pageviews/data/country=DE/dv.puffin"

  private def file(path: String, key: PartitionKey, content: Content = Content.Data, format: String = "parquet") =
    FileRow(
      content = content,
      path = path,
      format = format,
      partition = key,
      partitionValues =
        if key == de then List(PartitionValue("country", "identity", "country", "DE"))
        else
          List(
            PartitionValue("country", "identity", "country", "US"),
            PartitionValue("event_ts_day", "day", "event_ts", "2026-09-07")
          )
      ,
      recordCount = 100,
      fileSizeInBytes = 1000,
      columns = Nil,
      encrypted = false,
      splitOffsets = Nil,
      equalityIds = Nil,
      sortOrderId = None,
      dataSequenceNumber = Some(1),
      fileSequenceNumber = Some(1),
      firstRowId = None,
      referencedDataFile = None,
      contentOffset = None,
      contentSizeInBytes = None
    )

  private val files = TableFiles(
    snapshotId = Some(7),
    specs = Map(0 -> "identity(country)", 1 -> "identity(country), day(event_ts)"),
    // Out of order on purpose: the tree sorts.
    files = Vector(
      file(usPath, us),
      file(eqPath, de, Content.EqualityDeletes),
      file(dvPath, de, Content.DeletionVector, "puffin"),
      file(dePath, de)
    ),
    deletesOf = Map(dePath -> List(eqPath, dvPath))
  )

  private def chunk(path: String) = ColumnChunkMeta(
    path = path,
    physicalType = "INT64",
    logicalType = None,
    codec = "ZSTD",
    encodings = List("PLAIN"),
    dictionaryPages = None,
    dataPages = None,
    valueCount = 50,
    nullCount = Some(0),
    min = Some("1"),
    max = Some("50"),
    compressedSize = 100,
    uncompressedSize = 200,
    firstDataPageOffset = 4,
    dictionaryPageOffset = None,
    columnIndex = None,
    offsetIndex = None,
    bloomFilter = None,
    unencodedByteArrayBytes = None
  )

  private val footer = ParquetFooter(
    fileSize = 1000,
    footerLength = 300,
    createdBy = Some("parquet-mr"),
    encryption = "unencrypted",
    keyValueMetadata = Nil,
    columns = List(ParquetColumn("id", Some(1), "INT64", None, "required", 0, 0)),
    rowGroups = Vector(
      RowGroupMeta(0, 50, Some(0), 4, 200, 400, Vector(chunk("id"), chunk("ts"))),
      RowGroupMeta(1, 50, Some(50), 204, 200, 400, Vector(chunk("id"), chunk("ts")))
    )
  )

  /** A table selected, opened, and its partitions opened with the files already read. */
  private val atPartitions: Explorer =
    val loads = Loads.empty
      .updated(Source.Listing(None), Loadable.Loaded(List(CatalogEntry("staging", Kind.Namespace))))
      .updated(Source.Listing(Some("staging")), Loadable.Loaded(List(CatalogEntry(tableName, Kind.Table))))
      .updated(Source.Files(tableName), Loadable.Loaded(files))
    val open = Set(Node.Warehouse, Node.Namespace("staging"), table, Node.Partitions(tableName))
    Explorer(catalog, loads, open, Node.Partitions(tableName), None, 0, running = true)

  private def select(node: Node, from: Explorer): (Explorer, List[Cmd]) =
    val rows = from.rows.map(_.node)
    val steps = rows.indexOf(node) - rows.indexOf(from.selected)
    assert(rows.contains(node), s"${node.toString} is not in the tree:\n${rows.mkString("\n")}")
    run(from, Seq.fill(steps.abs)(Msg.Pressed(if steps > 0 then Key.Down else Key.Up))*)

  private val opened = atPartitions.copy(expanded = atPartitions.expanded + Node.Partition(tableName, de))

  private val onFile: Explorer =
    val (state, _) = select(Node.File(tableName, dePath), opened)
    Explorer.update(state, Msg.Loaded(Source.Footer(tableName, dePath), Right(footer)))._1

  private val long: Explorer =
    val (start, _) = Explorer.start(catalog)
    run(start, listed(None, (1 to 25).map(i => s"ns$i" -> Kind.Namespace)*))._1

  // -- starting and listing --------------------------------------------------

  test("it starts on the warehouse, open, with its listing on the way") {
    val (state, cmds) = Explorer.start(catalog)
    assertEquals(state.selected, Node.Warehouse)
    assertEquals(state.rows, Vector(Row(Node.Warehouse, 0)))
    assertEquals(cmds, List(Cmd.Load(Source.Listing(None))))
    assertEquals(state.panel.title, "http://localhost:8181/catalog --warehouse demo")
    assertEquals(lines(state.panel), List("loading…"))
  }

  test("a listing that arrives becomes children in the tree and the panel's contents") {
    val (start, _) = Explorer.start(catalog)
    val (state, _) = run(start, listed(None, "prod" -> Kind.Namespace))
    assertEquals(state.rows, Vector(Row(Node.Warehouse, 0), Row(prod, 1)))
    assertEquals(lines(state.panel), List("CONTENTS  1 namespaces, 0 tables", "  NAME  KIND", "  prod  namespace"))
  }

  test("selecting a namespace lists it, so its panel has something to show before it is opened") {
    val (start, _) = Explorer.start(catalog)
    val (state, cmds) = run(start, listed(None, "prod" -> Kind.Namespace), Msg.Pressed(Key.Down))
    assertEquals(state.selected, prod)
    assertEquals(state.expanded(prod), false)
    assertEquals(cmds, List(Cmd.Load(Source.Listing(Some("prod")))))
  }

  test("opening a namespace already being listed does not list it twice") {
    val (start, _) = Explorer.start(catalog)
    val (_, cmds) = run(start, Seq(listed(None, "prod" -> Kind.Namespace)) ++ press(Key.Down, Key.Right)*)
    assertEquals(cmds, List(Cmd.Load(Source.Listing(Some("prod")))))
  }

  test("nested namespaces and tables are indented under what contains them") {
    assertEquals(
      atEvents.rows.map(row => (row.node, row.depth)),
      Vector(Node.Warehouse -> 0, prod -> 1, events -> 2, clicks -> 3, impressions -> 3, Node.Namespace("staging") -> 1)
    )
  }

  test("a failed listing shows the failure in the panel, and marks the node") {
    val failure = List("error: namespace not found: prod.events")
    val failed = Explorer.update(atEvents, Msg.Loaded(Source.Listing(Some("prod.events")), Left(failure)))._1
    assertEquals(lines(failed.panel), failure)
    assertEquals(failed.panel.tabs.head.sections, List(Section.Text(List(List(Cell(failure.head, Tone.Bad))))))
    assertEquals(failed.children(events), Nil)
    assertEquals(failed.status(events), Some(Loadable.Failed(failure)))
  }

  // -- tables and their loads ------------------------------------------------

  test("selecting a table loads its description") {
    val (state, cmds) = run(atEvents, Msg.Pressed(Key.Down))
    assertEquals(state.selected, clicks)
    assertEquals(cmds, List(Cmd.Load(Source.Description(clicksName))))
    assertEquals(state.panel.title, "prod.events.clicks")
    assertEquals(state.status(clicks), Some(Loadable.Loading))
  }

  test("moving off a table still loading cancels that load and forgets it") {
    val (state, cmds) = run(atEvents, press(Key.Down, Key.Down)*)
    assertEquals(
      cmds,
      List(
        Cmd.Load(Source.Description(clicksName)),
        Cmd.Cancel(Source.Description(clicksName)),
        Cmd.Load(Source.Description("prod.events.impressions"))
      )
    )
    assertEquals(state.loads(Source.Description(clicksName)), None)
  }

  test("coming back to a cancelled table loads it again") {
    val (_, cmds) = run(atEvents, press(Key.Down, Key.Down, Key.Up)*)
    assertEquals(cmds.count(_ == Cmd.Load(Source.Description(clicksName))), 2)
  }

  test("an answer that lands after its cancellation is kept, not thrown away") {
    val history = Msg.Loaded(Source.History(clicksName), Right(Nil))
    val (state, _) = run(atEvents, Msg.Pressed(Key.Down), Msg.Pressed(Key.Down), history)
    assertEquals(state.loads(Source.History(clicksName)), Some(Loadable.Loaded(Nil)))
  }

  test("a table opens onto its partitions, history and refs, without loading any of them yet") {
    val (state, cmds) = run(atEvents, press(Key.Down, Key.Right)*)
    assertEquals(
      state.children(clicks),
      List(Node.Partitions(clicksName), Node.Snapshots(clicksName), Node.Refs(clicksName))
    )
    assertEquals(cmds, List(Cmd.Load(Source.Description(clicksName))))
  }

  test("→ on an open node steps into its first child, which loads what it shows") {
    val (state, cmds) = run(atEvents, press(Key.Down, Key.Right, Key.Right)*)
    assertEquals(state.selected, Node.Partitions(clicksName))
    assertEquals(cmds.last, Cmd.Load(Source.Files(clicksName)))
  }

  test("a history or a refs node is a leaf: → does nothing there") {
    val (onHistory, _) = run(atEvents, press(Key.Down, Key.Right, Key.Right, Key.Down)*)
    assertEquals(onHistory.selected, Node.Snapshots(clicksName))
    assertEquals(Explorer.update(onHistory, Msg.Pressed(Key.Right)), (onHistory, Nil))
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
    assertEquals(state.selected, Node.Warehouse)
    assert(state.expanded(Node.Warehouse))
  }

  test("the selection stops at the first and the last row") {
    assertEquals(run(atEvents, press(Key.Home, Key.Up)*)._1.selected, Node.Warehouse)
    assertEquals(run(atEvents, press(Key.End, Key.Down)*)._1.selected, Node.Namespace("staging"))
  }

  // -- below a table: partitions, files, row groups, column chunks ------------

  test("partitions are listed by spec, then by value, each once however many files it has") {
    assertEquals(
      atPartitions.children(Node.Partitions(tableName)),
      List(Node.Partition(tableName, de), Node.Partition(tableName, us))
    )
  }

  test("a partition lists its data files first, then its delete files, each by path") {
    assertEquals(
      atPartitions.children(Node.Partition(tableName, de)),
      List(dePath, dvPath, eqPath).map(Node.File(tableName, _))
    )
  }

  test("a partition is labelled by its values, unescaped, with the spec once the table has two") {
    val partition = Node.Partition(tableName, us)
    assertEquals(atPartitions.label(partition), "country=US/event_ts_day=2026-09-07")
    assertEquals(atPartitions.hint(partition), Some("spec 1"))
    val single = files.copy(files = files.files.filter(_.partition == de))
    val one = atPartitions.copy(loads = Loads.empty.updated(Source.Files(tableName), Loadable.Loaded(single)))
    assertEquals(one.hint(Node.Partition(tableName, de)), None)
  }

  test("a delete file is tagged in the tree with its kind") {
    assertEquals(atPartitions.hint(Node.File(tableName, eqPath)), Some("eq"))
    assertEquals(atPartitions.hint(Node.File(tableName, dvPath)), Some("dv"))
    assertEquals(atPartitions.hint(Node.File(tableName, dePath)), None)
  }

  test("selecting a Parquet file reads its footer; a Puffin file has none to read and cannot be opened") {
    val (onData, cmds) = select(Node.File(tableName, dePath), opened)
    assertEquals(cmds, List(Cmd.Load(Source.Footer(tableName, dePath))))
    assert(onData.isExpandable(Node.File(tableName, dePath)))
    val (onDv, dvCmds) = select(Node.File(tableName, dvPath), onData)
    assertEquals(dvCmds, List(Cmd.Cancel(Source.Footer(tableName, dePath))))
    assert(!onDv.isExpandable(Node.File(tableName, dvPath)))
  }

  test("an opened file keeps its footer load when the selection moves on") {
    val (onData, _) = select(Node.File(tableName, dePath), opened)
    val (expanded, _) = run(onData, Msg.Pressed(Key.Right))
    val (moved, cmds) = run(expanded, Msg.Pressed(Key.Down))
    assertEquals(moved.selected, Node.File(tableName, dvPath))
    assertEquals(cmds, Nil)
    assertEquals(moved.loads(Source.Footer(tableName, dePath)), Some(Loadable.Loading))
  }

  test("an open partitions node keeps its file listing loading after the selection leaves it") {
    val loading =
      atPartitions.copy(loads = atPartitions.loads.removed(Source.Files(tableName)).started(Source.Files(tableName)))
    val (moved, cmds) = run(loading, Msg.Pressed(Key.Down))
    assertEquals(moved.selected, Node.Snapshots(tableName))
    assertEquals(cmds, List(Cmd.Load(Source.History(tableName))))
    val closed = loading.copy(expanded = loading.expanded - Node.Partitions(tableName))
    assertEquals(run(closed, Msg.Pressed(Key.Down))._2.head, Cmd.Cancel(Source.Files(tableName)))
  }

  test("a file opens onto its row groups, a row group onto its column chunks, which are leaves") {
    val withFooter = opened.copy(
      loads = opened.loads.updated(Source.Footer(tableName, dePath), Loadable.Loaded(footer)),
      expanded = opened.expanded + Node.File(tableName, dePath) + Node.RowGroup(tableName, dePath, 1)
    )
    assertEquals(
      withFooter.children(Node.File(tableName, dePath)),
      List(Node.RowGroup(tableName, dePath, 0), Node.RowGroup(tableName, dePath, 1))
    )
    assertEquals(
      withFooter.children(Node.RowGroup(tableName, dePath, 1)),
      List(Node.ColumnChunk(tableName, dePath, 1, "id"), Node.ColumnChunk(tableName, dePath, 1, "ts"))
    )
    assert(!withFooter.isExpandable(Node.ColumnChunk(tableName, dePath, 1, "id")))
    assertEquals(withFooter.title(Node.ColumnChunk(tableName, dePath, 1, "id")), "de.parquet · row group 1 · id")
  }

  test("a footer that cannot be read marks the file and fills only its Parquet tabs") {
    val failure = List("error: cannot read from storage")
    val (onData, _) = select(Node.File(tableName, dePath), opened)
    val (broken, _) = run(onData, Msg.Loaded(Source.Footer(tableName, dePath), Left(failure)))
    assertEquals(broken.status(Node.File(tableName, dePath)), Some(Loadable.Failed(failure)))
    val tabs = broken.panel.tabs
    assertEquals(tabs.map(_.name), List("File", "Columns", "Deletes", "Row groups", "Footer"))
    assertEquals(lines(broken.panel, 3), failure)
    assertEquals(lines(broken.panel, 0).head, "FILE")
  }

  // -- tabs --------------------------------------------------------------------

  test("a Parquet data file has five tabs, and Tab and Shift-Tab cycle through them") {
    assertEquals(onFile.panel.tabs.map(_.name), List("File", "Columns", "Deletes", "Row groups", "Footer"))
    val next = run(onFile, press(Key.NextTab, Key.NextTab)*)._1
    assertEquals(next.currentTab, 2)
    assertEquals(run(onFile, Msg.Pressed(Key.PreviousTab))._1.currentTab, 4)
  }

  test("the chosen tab stays chosen on the next file, and falls back to the first where it is missing") {
    val onColumns = run(onFile, Msg.Pressed(Key.NextTab))._1
    val (onDv, _) = run(onColumns, Msg.Pressed(Key.Down))
    assertEquals(onDv.selected, Node.File(tableName, dvPath))
    assertEquals(onDv.panel.tabs(onDv.currentTab).name, "Columns")
    val (onPartition, _) = run(onDv, Msg.Pressed(Key.Up), Msg.Pressed(Key.Up))
    assertEquals(onPartition.currentTab, 0)
  }

  test("a delete file shows what it applies to, not what applies to it") {
    val (onEq, _) = select(Node.File(tableName, eqPath), onFile)
    assertEquals(onEq.panel.tabs.map(_.name), List("File", "Columns", "Applies to", "Row groups", "Footer"))
  }

  test("switching tabs resets the scroll; a panel with one tab ignores Tab") {
    val scrolled = onFile.copy(scroll = 3)
    assertEquals(run(scrolled, Msg.Pressed(Key.NextTab))._1.scroll, 0)
    assertEquals(run(atPartitions, Msg.Pressed(Key.NextTab))._1, atPartitions)
  }

  // -- scrolling and quitting ------------------------------------------------

  test("Page Down stops at the last line of the tab, Page Up at the first") {
    // A heading, a header row and 25 rows.
    assertEquals(long.panel.tabs.head.height, 27)
    assertEquals(run(long, press(Key.PageDown, Key.PageDown, Key.PageDown, Key.PageDown)*)._1.scroll, 26)
    assertEquals(run(long, press(Key.PageDown, Key.PageUp, Key.PageUp)*)._1.scroll, 0)
  }

  test("moving the selection resets the scroll") {
    assertEquals(run(long, press(Key.PageDown, Key.Down)*)._1.scroll, 0)
  }

  test("q stops the loop") {
    assertEquals(run(atEvents, Msg.Pressed(Key.Quit))._1.running, false)
  }
