// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*
import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.inmemory.InMemoryCatalog
import org.apache.iceberg.types.Types
import org.apache.iceberg.{PartitionSpec, Schema}

import scala.jdk.CollectionConverters.*

/** Iceberg's nodes in the tree: what each lists, is called and asks for – over made-up files, so
  * nothing is read.
  *
  * The table is a real Iceberg table, in memory, because a node holds one; its files are not, so
  * every case can be laid out exactly. The only file format registered is a stand-in named
  * `parquet`: what is tested here is the handover to a file format, not Parquet, which its own
  * module tests.
  */
class IcebergTreeSuite extends munit.FunSuite:

  private val tableName = "staging.pageviews"

  private val memory =
    val catalog = InMemoryCatalog()
    catalog.initialize("memory", Map.empty[String, String].asJava)
    catalog.createNamespace(Namespace.of("staging"))
    catalog

  private val loaded =
    val schema = Schema(Types.NestedField.required(1, "id", Types.LongType.get))
    memory.createTable(TableIdentifier.parse(tableName), schema, PartitionSpec.unpartitioned)

  private val registry =
    Registry(List(HadoopConnector), List(IcebergFormat), List(StandIn), Nil, List(IcebergFailures, JvmFailures))
  private val session = Session(IcebergConnection(CatalogRef.at("memory"), memory), registry)
  private val table = IcebergTable(IcebergTableRef(TableName.parse(tableName), loaded), session)
  private val root = table.root

  /** Stands in for Parquet: two tabs, drawn from one load, and nothing below the file. */
  private object StandIn extends FileFormat:
    val name = "parquet"
    def open(storage: Storage, path: String, hints: FileHints, session: Session): File = StandInFile(path, hints)

  private final case class StandInFile(path: String, hints: FileHints) extends File:
    def footer: StandInFooter = StandInFooter(path)
    def needs(loads: Loads): List[Source[?]] = List(footer)
    def feeds(loads: Loads): Option[Source[?]] = Some(footer)
    def parts(loads: Loads): List[Node] = Nil
    def tabs(loads: Loads): List[Tab] = List("Row groups", "Footer").map(Tab(_, Panels.pending(loads(footer))))

  private final case class StandInFooter(path: String) extends Source[Int]:
    def fetch(): Int = 0
    def failure(error: Throwable): Failure = Failure.Unexpected(error.getClass.getSimpleName, error.getMessage)

  // -- made-up files ---------------------------------------------------------

  private val de = PartitionKey(0, PartitionTuple(Vector("DE")))
  private val us = PartitionKey(1, PartitionTuple(Vector[Any]("US", 20703)))
  private val dePath = "s3://lake/pageviews/data/country=DE/de.parquet"
  private val eqPath = "s3://lake/pageviews/data/country=DE/eq-deletes.parquet"
  private val dvPath = "s3://lake/pageviews/data/country=DE/dv.puffin"

  private val manifest = "s3://lake/pageviews/metadata/m0.avro"

  private def valuesOf(key: PartitionKey) =
    if key == de then List(PartitionValue("country", "identity", "country", "DE"))
    else
      List(
        PartitionValue("country", "identity", "country", "US"),
        PartitionValue("event_ts_day", "day", "event_ts", "2026-09-07")
      )

  /** As a partition's read lists it: no metrics, and the manifest they are in. */
  private def file(path: String, key: PartitionKey, content: Content = Content.Data, format: String = "parquet") =
    FileRow(
      content = content,
      path = path,
      format = format,
      partition = key,
      partitionValues = valuesOf(key),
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
      contentSizeInBytes = None,
      manifest = Some(manifest)
    )

  private val idMetrics =
    ColumnMetrics(1, "id", "long", false, Some(10), Some(100), Some(0), None, Some("1"), Some("100"))

  private def summary(key: PartitionKey) = PartitionSummary(
    key,
    valuesOf(key),
    PartitionTotals.empty.copy(dataFiles = 1, recordCount = 100, dataSizeInBytes = 1000)
  )

  private val index = PartitionIndex(
    snapshotId = Some(7),
    specs = Map(0 -> "identity(country)", 1 -> "identity(country), day(event_ts)"),
    partitions = Vector(summary(de), summary(us)),
    deletesOf = Map(dePath -> List(eqPath, dvPath))
  )

  // As the read hands them over: data first, then deletes, each by path.
  private val deFiles = PartitionFiles(
    de,
    Vector(
      file(dePath, de),
      file(dvPath, de, Content.DeletionVector, "puffin"),
      file(eqPath, de, Content.EqualityDeletes)
    )
  )

  private def metricsOf(path: String) = IcebergSource.FileMetrics(table, manifest, de, path)
  private val deMetrics = metricsOf(dePath)

  private val partitions = IcebergNode.Partitions(table)
  private def spec(id: Int) = IcebergNode.SpecPartitions(table, id)
  private def level(specId: Int, values: Any*) =
    IcebergNode.PartitionLevel(table, PartitionPrefix(specId, values.toVector))
  private def partition(key: PartitionKey) = IcebergNode.Partition(table, key)
  private def at(path: String) = IcebergNode.ContentFile(table, de, path)

  /** Rooted at the table – any node can be a root – with the index read, the DE partition open
    * with its files read, and the metrics of the manifest they are in.
    */
  private val opened: Explorer =
    val loads = Loads.empty
      .updated(IcebergSource.Partitions(table), Loadable.Loaded(index))
      .updated(IcebergSource.Partition(table, de), Loadable.Loaded(deFiles))
      .updated(deMetrics, Loadable.Loaded(List(idMetrics)))
      .updated(metricsOf(eqPath), Loadable.Loaded(Nil))
      .updated(metricsOf(dvPath), Loadable.Loaded(Nil))
    Explorer(root, loads, Set(root, partitions, spec(0), partition(de)), partitions, None, 0, running = true)

  private def select(node: Node, from: Explorer = opened): (Explorer, List[Cmd]) =
    val rows = from.rows.map(_.node)
    val steps = rows.indexOf(node) - rows.indexOf(from.selected)
    assert(rows.contains(node), s"${node.toString} is not in the tree:\n${rows.mkString("\n")}")
    Seq.fill(steps.abs)(Msg.Pressed(if steps > 0 then Key.Down else Key.Up)).foldLeft((from, List.empty[Cmd])) {
      case ((state, asked), msg) =>
        val (next, cmds) = Explorer.update(state, msg)
        (next, asked ::: cmds)
    }

  private def lines(panel: Panel, tab: Int): List[String] =
    View.lines(panel.tabs(tab), 200).toList.map(View.plain)

  override def afterAll(): Unit = session.catalog.close()

  // -- the table and its partitions ------------------------------------------

  test("a table opens onto Iceberg's layers in the order they stack, refs last; its own panel is its description") {
    assertEquals(
      opened.children(root),
      List(
        IcebergNode.Metadata(table),
        IcebergNode.Snapshots(table),
        IcebergNode.Manifests(table),
        partitions,
        IcebergNode.Storage(table),
        IcebergNode.Refs(table)
      )
    )
    assertEquals(opened.needs(root), List(IcebergSource.Description(table)))
    assertEquals(
      opened.children(root).map(opened.label),
      List("metadata", "snapshots", "manifests", "partitions", "storage", "refs")
    )
  }

  test("metadata opens onto the statistics files it names, each hinted by kind and by whether it is current") {
    val source = IcebergSource.Metadata(table)
    val history = MetadataHistory(
      metadataFile = "v3.metadata.json",
      newerMetadata = None,
      lastUpdatedMs = 0,
      previousFiles = Nil,
      snapshotLog = Nil,
      schemas = Nil,
      specs = Nil,
      sortOrders = Nil,
      statistics = List(StatisticsRow(7, "s3://lake/pageviews/metadata/stats-7.puffin", 200, 120, Nil)),
      partitionStatistics =
        List(PartitionStatisticsRow(8, "s3://lake/pageviews/metadata/partition-stats-8.parquet", 900)),
      currentSnapshotId = Some(8)
    )
    val loads = Loads.empty.updated(source, Loadable.Loaded(history))
    val metadata = IcebergNode.Metadata(table)
    assert(metadata.isExpandable(loads))
    val children = metadata.children(loads)
    assertEquals(children.map(_.label(loads)), List("stats-7.puffin", "partition-stats-8.parquet"))
    assertEquals(children.map(_.hint(loads)), List(Some("not current"), Some("partition statistics")))
    // The stand-in reads `parquet`: the partition statistics file opens, the Puffin one has no reader here.
    assert(children(1).isExpandable(loads))
    assert(!children(0).isExpandable(loads))
  }

  test("each snapshot of the history is a node of its own, labelled by id and hinted by what it did") {
    val history = IcebergSource.History(table)
    val row = SnapshotRow(7, None, 1, 0, "append", None, None, None, None, DeleteChanges.none, None, List("main"))
    val loads = Loads.empty.updated(history, Loadable.Loaded(List(row)))
    val snapshots = IcebergNode.Snapshots(table)
    assertEquals(snapshots.feeds(loads), Some(history))
    assertEquals(snapshots.children(loads), List(IcebergNode.Snapshot(table, 7)))
    val snapshot = IcebergNode.Snapshot(table, 7)
    assertEquals(snapshot.label(loads), "7")
    assertEquals(snapshot.hint(loads), Some("append · main"))
    assertEquals(snapshot.needs(loads), List(IcebergSource.Snapshot(table, 7)))
  }

  test("partitions open a field at a time, under each spec once files are under two") {
    assertEquals(opened.children(partitions), List(spec(0), spec(1)))
    assertEquals(opened.children(spec(0)), List(partition(de)))
    assertEquals(opened.children(spec(1)), List(level(1, "US")))
    assertEquals(opened.children(level(1, "US")), List(partition(us)))
    assertEquals(opened.label(spec(1)), "spec 1")
    assertEquals(opened.hint(spec(1)), Some("identity(country), day(event_ts)"))
    assertEquals(opened.label(level(1, "US")), "country=US")
    assertEquals(opened.title(level(1, "US")), "staging.pageviews · country=US")
    assertEquals(opened.feeds(level(1, "US")), Some(IcebergSource.Partitions(table)))
  }

  test("under one spec, the first field's values are the partitions' first level, each once") {
    def day(country: String, date: String, days: Int) =
      val key = PartitionKey(1, PartitionTuple(Vector[Any](country, days)))
      PartitionSummary(
        key,
        List(
          PartitionValue("country", "identity", "country", country),
          PartitionValue("event_ts_day", "day", "event_ts", date)
        ),
        PartitionTotals.empty.copy(dataFiles = 2, recordCount = 10, dataSizeInBytes = 100)
      )
    val keys = Vector(day("DE", "2026-09-07", 20703), day("DE", "2026-09-08", 20704), day("US", "2026-09-07", 20703))
    val one = index.copy(partitions = keys, deletesOf = Map.empty)
    val loads = Loads.empty.updated(IcebergSource.Partitions(table), Loadable.Loaded(one))
    val state = opened.copy(loads = loads)
    assertEquals(state.children(partitions), List(level(1, "DE"), level(1, "US")))
    assertEquals(state.children(level(1, "DE")), keys.take(2).toList.map(p => partition(p.key)))
    assertEquals(
      one.within(PartitionPrefix(1, Vector("DE"))),
      (2, PartitionTotals.empty.copy(dataFiles = 4, recordCount = 20, dataSizeInBytes = 200))
    )
    assertEquals(state.label(partition(keys(1).key)), "event_ts_day=2026-09-08")
    assertEquals(state.title(partition(keys(1).key)), "staging.pageviews · country=DE/event_ts_day=2026-09-08")
  }

  test("a partition lists its files as its read hands them over, once they are read") {
    assertEquals(opened.children(partition(de)), List(dePath, dvPath, eqPath).map(at))
    assertEquals(opened.children(partition(us)), Nil)
    assertEquals(opened.feeds(partition(us)), Some(IcebergSource.Partition(table, us)))
  }

  test("a partition's files are read when it is selected, with the values the index keeps for it") {
    // On the way down, past DE's files, each asked its format for its footer.
    val usOpen = opened.copy(expanded = opened.expanded ++ Set(spec(1), level(1, "US")))
    val (_, cmds) = select(partition(us), usOpen)
    assertEquals(cmds.last, Cmd.Load(IcebergSource.Partition(table, us)))
  }

  test("a file is opened by its format only once its metrics are read: the format checks against them") {
    val waiting = opened.copy(loads = opened.loads.removed(deMetrics))
    val (onData, cmds) = select(at(dePath), waiting)
    assertEquals(cmds, List(Cmd.Load(deMetrics)))
    assert(!onData.isExpandable(at(dePath)))
    val (read, more) =
      Explorer.update(onData, Msg.Loaded(deMetrics, Right(List(idMetrics))))
    assertEquals(more, List(Cmd.Load(StandInFooter(dePath))))
    assert(read.isExpandable(at(dePath)))
  }

  test("a file no longer in its partition's read says so") {
    val gone = IcebergNode.ContentFile(table, de, "s3://lake/pageviews/data/country=DE/gone.parquet")
    assertEquals(lines(Panel("", gone.tabs(opened.loads)), 0), List("no longer a live file of the current snapshot"))
  }

  test("a partition is labelled by its last value, and titled by all of them, unescaped") {
    assertEquals(opened.label(partition(us)), "event_ts_day=2026-09-07")
    assertEquals(opened.title(partition(us)), "staging.pageviews · country=US/event_ts_day=2026-09-07")
    assertEquals(opened.label(partition(de)), "country=DE")
    assertEquals(opened.hint(partition(us)), None)
  }

  test("a delete file is tagged in the tree with its kind, and coloured as one") {
    assertEquals(opened.hint(at(eqPath)), Some("eq"))
    assertEquals(opened.hint(at(dvPath)), Some("dv"))
    assertEquals(opened.hint(at(dePath)), None)
    assertEquals(List(eqPath, dePath).map(path => opened.tone(at(path))), List(Tone.Bad, Tone.Plain))
  }

  // -- files: handed to their format -------------------------------------------

  test("selecting a file asks its format for what it needs; a Puffin file has no format here and cannot be opened") {
    val (onData, cmds) = select(at(dePath))
    assertEquals(cmds, List(Cmd.Load(StandInFooter(dePath))))
    assert(onData.isExpandable(at(dePath)))
    val (onDv, dvCmds) = select(at(dvPath), onData)
    assertEquals(dvCmds, List(Cmd.Cancel(StandInFooter(dePath))))
    assert(!onDv.isExpandable(at(dvPath)))
    assertEquals(onDv.panel.tabs.map(_.name), List("File", "Columns", "Applies to"))
  }

  test("a data file has Iceberg's three tabs and then its format's; a delete file shows what it applies to") {
    assertEquals(
      select(at(dePath))._1.panel.tabs.map(_.name),
      List("File", "Columns", "Deletes", "Row groups", "Footer")
    )
    assertEquals(
      select(at(eqPath))._1.panel.tabs.map(_.name),
      List("File", "Columns", "Applies to", "Row groups", "Footer")
    )
  }

  test("a file its format cannot read is marked, and only the format's tabs say why") {
    val failure = Failure.StorageUnreadable("disk on fire")
    val (onData, _) = select(at(dePath))
    val (broken, _) = Explorer.update(onData, Msg.Loaded(StandInFooter(dePath), Left(failure)))
    assertEquals(broken.status(at(dePath)), Some(Loadable.Failed(failure)))
    assertEquals(lines(broken.panel, 3), Render.failure.lines(failure))
    assertEquals(lines(broken.panel, 0).head, "FILE")
  }

  test("the format is handed what the table knows of the file: its columns by field id, with their metrics") {
    val id = ColumnHint(Some(1), None, "id", "long", Some(100), Some(0), Some("1"), Some("100"))
    // And where Iceberg keeps field ids in a format with none of its own: ORC's type attribute.
    val properties = Map("orc.field-id-attribute" -> "iceberg.id")
    assertEquals(
      table.openFile(deFiles.byRef(dePath).copy(columns = List(idMetrics))),
      Some(StandInFile(dePath, FileHints(List(id), Some(1000), properties, records = Some(100))))
    )
    assertEquals(table.openFile(deFiles.files.find(_.path == dvPath).get), None)
  }

  test("a file is titled by its table and its name") {
    assertEquals(opened.title(at(dePath)), "staging.pageviews · de.parquet")
    assertEquals(opened.label(at(dePath)), "de.parquet")
  }
