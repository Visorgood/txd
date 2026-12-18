// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.Section.Grid

/** A catalog, a table format and a file format small enough to read at a glance: every seam of
  * the core, implemented with no library behind it.
  *
  * Shaped like the real ones – a table with a list of files and a log, a file format whose files
  * have parts – so the explorer is tested on the walk it really makes. In `ExplorerSuite` nothing
  * is fetched: loads arrive as messages, so `fetch` only says where an answer would come from.
  */
object Toy:

  val ref: CatalogRef = CatalogRef.at("http://localhost:8181/catalog", Some("demo"))

  val registry: Registry = Registry(Nil, List(Format), List(Blocks), Nil, List(JvmFailures))

  def session(): Session = Session(Connection(Map.empty), registry)

  /** Lists from a map; any name resolves to a toy table. */
  final class Connection(entries: Map[Namespace, List[CatalogEntry]]) extends CatalogConnection:
    def ref: CatalogRef = Toy.ref
    def list(namespace: Namespace): List[CatalogEntry] = entries.getOrElse(namespace, Nil)
    def resolve(table: TableName): TableRef = Ref(table)
    def close(): Unit = ()

  final case class Ref(name: TableName) extends TableRef:
    def format: String = Format.name
    def location: String = s"mem://${name.toString}"

  object Format extends TableFormat:
    val name = "toy"
    def open(ref: LocatedTableRef, session: Session): TableReader = Table(ref.name, session)

  /** No bytes anywhere: a toy file format never reads. */
  object NoStorage extends Storage:
    def length(path: String): Long = throw UnsupportedOperationException(path)
    def open(path: String): SeekableInputStream = throw UnsupportedOperationException(path)
    def list(prefix: String): Iterator[FileInfo] = throw UnsupportedOperationException(prefix)

  // ---------------------------------------------------------------- the table format

  final case class Table(name: TableName, session: Session) extends TableReader:
    def ref: TableRef = Ref(name)
    def root: Node = TableRoot(this)
    override def health: Option[Node] = Some(HealthNode(this))

  /** A one-line description: what the table's own panel shows. */
  final case class Summary(table: Table) extends Source[String]:
    def fetch(): String = s"${table.name.toString}, a toy"
    def failure(error: Throwable): Failure = table.session.failure(error, table.name.toString)

  /** Its files, as (path, format). */
  final case class Files(table: Table) extends Source[List[(String, String)]]:
    def fetch(): List[(String, String)] = Nil
    def failure(error: Throwable): Failure = table.session.failure(error, table.name.toString)

  final case class Log(table: Table) extends Source[List[String]]:
    def fetch(): List[String] = Nil
    def failure(error: Throwable): Failure = table.session.failure(error, table.name.toString)

  /** The toy's own checks: what its health shows, in tabs that are not Iceberg's. */
  final case class Checks(table: Table) extends Source[List[CheckResult]]:
    def fetch(): List[CheckResult] = Nil
    def failure(error: Throwable): Failure = table.session.failure(error, table.name.toString)

  /** A health of the toy's own (decision 14): its checks, and its log's length. */
  final case class HealthNode(table: Table) extends Node:
    def label(loads: Loads): String = "health"
    def title(loads: Loads): String = s"${table.name.toString} · health"
    def needs(loads: Loads): List[Source[?]] = List(Checks(table), Log(table))
    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, Checks(table))(results =>
        List(
          Tab("Checks", HealthPanels.details(results)),
          Tab(
            "Log",
            Panels
              .from(loads, Log(table))(entries =>
                Panels.single(Section.text(Cell(s"${entries.size.toString} entries")))
              )
              .flatMap(_.sections)
          )
        )
      )

  /** A finding in the toy's terms: its log against a length it declares. */
  def longLog(entries: Int): CheckResult =
    CheckResult.Applicable(
      "toy.log.max-entries",
      Threshold("3", Threshold.Source.Default("toy")),
      List(
        Finding(
          "toy.log.max-entries",
          Threshold("3", Threshold.Source.Default("toy")),
          Finding.Table,
          headline = s"${entries.toString} log entries, 3 kept",
          what = s"${entries.toString} entries, 3 kept",
          remedy = Some("toy trim")
        )
      ),
      s"no more than 3 log entries"
    )

  final case class TableRoot(table: Table) extends Node:
    def label(loads: Loads): String = table.name.name
    def title(loads: Loads): String = table.name.toString
    def needs(loads: Loads): List[Source[?]] = List(Summary(table))
    override def isExpandable(loads: Loads): Boolean = true
    override def children(loads: Loads): List[Node] = List(FilesNode(table), LogNode(table))
    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, Summary(table))(summary => Panels.single(Section.text(Cell(summary))))

  final case class FilesNode(table: Table) extends Node:
    def label(loads: Loads): String = "files"
    def title(loads: Loads): String = s"${table.name.toString} · files"
    def needs(loads: Loads): List[Source[?]] = List(Files(table))
    override def feeds(loads: Loads): Option[Source[?]] = Some(Files(table))
    override def isExpandable(loads: Loads): Boolean = true
    override def children(loads: Loads): List[Node] =
      loads.loaded(Files(table)).fold(Nil)(_.map((path, _) => FileNode(table, path)))
    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, Files(table))(files =>
        Panels.single(Grid("FILES", "", List(Panels.left("PATH")), files.map((path, _) => List(Cell(path)))))
      )

  /** A file: one tab of the table's own, then whatever its format adds, and its parts below it. */
  final case class FileNode(table: Table, path: String) extends Node:
    private def opened(loads: Loads): Option[File] =
      loads
        .loaded(Files(table))
        .flatMap(_.collectFirst { case (`path`, format) => format })
        .flatMap(table.session.registry.fileFormat)
        .map(_.open(NoStorage, path, FileHints.none, table.session))

    def label(loads: Loads): String = path
    def title(loads: Loads): String = s"${table.name.toString} · $path"
    def needs(loads: Loads): List[Source[?]] = Files(table) :: opened(loads).fold(Nil)(_.needs(loads))
    override def feeds(loads: Loads): Option[Source[?]] = opened(loads).flatMap(_.feeds(loads))
    override def isExpandable(loads: Loads): Boolean = opened(loads).isDefined
    override def children(loads: Loads): List[Node] = opened(loads).fold(Nil)(_.parts(loads))
    def tabs(loads: Loads): List[Tab] =
      Tab("File", List(Section.text(Cell(path)))) :: opened(loads).fold(Nil)(_.tabs(loads))

  /** The log, one line per entry: long enough, when it is, to scroll. */
  final case class LogNode(table: Table) extends Node:
    def label(loads: Loads): String = "log"
    def title(loads: Loads): String = s"${table.name.toString} · log"
    def needs(loads: Loads): List[Source[?]] = List(Log(table))
    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, Log(table))(entries =>
        Panels.single(Grid("LOG", "", List(Panels.left("ENTRY")), entries.map(entry => List(Cell(entry)))))
      )

  // ---------------------------------------------------------------- the file format

  /** Files made of blocks, listed in an index at the end: Parquet's shape, without Parquet. */
  object Blocks extends FileFormat:
    val name = "blocks"
    def open(storage: Storage, path: String, hints: FileHints, session: Session): File = BlockFile(path, session)

  val BlockTabs: List[String] = List("Blocks", "Index")

  final case class BlockFile(path: String, session: Session) extends File:
    def index: Index = Index(this)
    def needs(loads: Loads): List[Source[?]] = List(index)
    def feeds(loads: Loads): Option[Source[?]] = Some(index)
    def parts(loads: Loads): List[Node] = loads.loaded(index).fold(Nil)(_.indices.toList.map(Block(this, _)))
    def tabs(loads: Loads): List[Tab] = loads(index) match
      case Some(Loadable.Loaded(sizes)) =>
        BlockTabs.map(Tab(_, List(Section.text(Cell(s"${sizes.size.toString} blocks")))))
      case pending => BlockTabs.map(Tab(_, Panels.pending(pending)))

  /** The block sizes, from the file's index. */
  final case class Index(file: BlockFile) extends Source[List[Long]]:
    def fetch(): List[Long] = Nil
    def failure(error: Throwable): Failure = file.session.failure(error, file.path)

  final case class Block(file: BlockFile, number: Int) extends Node:
    def label(loads: Loads): String = s"block ${number.toString}"
    def title(loads: Loads): String = s"${file.path} · ${label(loads)}"
    def needs(loads: Loads): List[Source[?]] = List(file.index)
    def tabs(loads: Loads): List[Tab] = Panels.from(loads, file.index)(sizes =>
      Panels.single(Section.text(Cell(s"${sizes.lift(number).getOrElse(0L).toString} bytes")))
    )
