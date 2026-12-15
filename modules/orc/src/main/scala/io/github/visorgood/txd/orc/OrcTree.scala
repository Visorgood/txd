// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.orc

import io.github.visorgood.txd.*

/** ORC behind the file format axis. */
object OrcFormat extends FileFormat:
  val name = "orc"

  /** The key of [[FileHints.properties]] that names the type attribute holding the table's field
    * ids. ORC has no field id of its own, so a table format keeps it in an attribute and says
    * which: Iceberg's is `iceberg.id`. Without it, columns are matched by name.
    */
  val FieldIdAttribute = "orc.field-id-attribute"

  /** The table's field id for a column, from the attribute the hints name. */
  def fieldId(column: OrcColumn, hints: FileHints): Option[Int] =
    hints.properties.get(FieldIdAttribute).flatMap(column.attributes.get).flatMap(_.toIntOption)

  def open(storage: Storage, path: String, hints: FileHints, session: Session): File =
    OrcFile(storage, path, session)(hints)

/** An ORC file: its tail, read once, and the stripes and columns below it.
  *
  * A value: equal to any other of the same file in the same store, so the tail it reads is a key
  * the explorer finds again from one frame to the next. What the table knows of the file is in a
  * second parameter list, which a case class leaves out of `equals` and `hashCode`, for the reason
  * `ParquetFile` gives.
  */
final case class OrcFile(storage: Storage, path: String, session: Session)(val hints: FileHints) extends File:

  def tail: TailSource = TailSource(this)
  def name: String = path.substring(path.lastIndexOf('/') + 1)

  def needs(loads: Loads): List[Source[?]] = List(tail)
  def feeds(loads: Loads): Option[Source[?]] = Some(tail)

  def parts(loads: Loads): List[Node] =
    loads.loaded(tail).fold(Nil)(_.stripes.toList.map(stripe => OrcNode.Stripe(this, stripe.ordinal)))

  /** There from the start, so the tab bar does not jump when the tail arrives. */
  def tabs(loads: Loads): List[Tab] = loads(tail) match
    case Some(Loadable.Loaded(read)) => OrcPanels.file(read, hints)
    case pending => OrcPanels.FileTabs.map(Tab(_, Panels.pending(pending)))

  /** One stripe's footer, once the tail says where the stripe is. */
  def stripe(loads: Loads, ordinal: Int): Option[StripeSource] =
    loads.loaded(tail).filter(_.stripes.isDefinedAt(ordinal)).map(StripeSource(this, ordinal))

  /** One column's row index in a stripe, once the stripe's footer says where it is; none for a
    * column the writer wrote none for.
    */
  def rowIndex(loads: Loads, ordinal: Int, column: Int): Option[RowIndexSource] =
    for
      read <- loads.loaded(tail)
      source <- stripe(loads, ordinal)
      footer <- loads.loaded(source)
      stream <- footer.rowIndexOf(column)
    yield RowIndexSource(this, ordinal, column)(read, stream)

/** One ORC file's tail: shared by the file, its stripes and their columns. */
final case class TailSource(file: OrcFile) extends Source[OrcTail]:
  def fetch(): OrcTail = Orc.tail(file.storage, file.path, file.hints.size)
  def failure(error: Throwable): Failure = file.session.failure(error, file.path)

/** One stripe's footer, read only when the stripe or one of its columns is selected: a few
  * hundred bytes, whatever the number of columns.
  *
  * The tail it reads with is ORC's own, already read; it is not part of the key, which is the
  * file and the stripe – a tail compared field by field would be every column of every stripe.
  */
final case class StripeSource(file: OrcFile, ordinal: Int)(val tail: OrcTail) extends Source[StripeDetail]:
  def fetch(): StripeDetail = Orc.stripe(file.storage, file.path, tail, ordinal)
  def failure(error: Throwable): Failure = file.session.failure(error, file.path)

/** One column's row index in one stripe, read only when that column is selected: what is shown,
  * not every column's (docs/architecture.md, decision 6). Keyed by the file, the stripe and the
  * column; the tail and the stream's place come from loads already in hand.
  */
final case class RowIndexSource(file: OrcFile, ordinal: Int, column: Int)(val tail: OrcTail, val stream: StreamMeta)
    extends Source[Vector[RowIndexEntry]]:
  def fetch(): Vector[RowIndexEntry] = Orc.rowIndex(file.storage, file.path, tail, ordinal, stream)
  def failure(error: Throwable): Failure = file.session.failure(error, file.path)

/** A place inside an ORC file. The tail draws the stripes and their statistics; a stripe's
  * footer adds its streams and encodings, and a column's row index its runs of rows.
  */
sealed trait OrcNode extends Node:
  def file: OrcFile
  def stripe: Int
  def needs(loads: Loads): List[Source[?]] = file.tail :: file.stripe(loads, stripe).toList

  /** The stripe's own read, as far as it has come: what a section drawn from it shows meanwhile. */
  protected def detail(loads: Loads): Either[List[Section], StripeDetail] =
    file.stripe(loads, stripe) match
      case None => Left(Panels.pending(None))
      case Some(source) =>
        loads(source) match
          case Some(Loadable.Loaded(read)) => Right(read)
          case pending => Left(Panels.pending(pending))

object OrcNode:

  /** A stripe: ORC's unit of parallelism, and of skipping by statistics. */
  final case class Stripe(file: OrcFile, stripe: Int) extends OrcNode:
    def label(loads: Loads): String = s"stripe ${stripe.toString}"
    def title(loads: Loads): String = s"${file.name} · ${label(loads)}"
    override def feeds(loads: Loads): Option[Source[?]] = Some(file.tail)
    override def isExpandable(loads: Loads): Boolean = true

    /** Every column below the root: compound ones too, since ORC keeps statistics for each. */
    override def children(loads: Loads): List[Node] =
      loads.loaded(file.tail).fold(Nil)(_.leaves.toList.map(column => Column(file, stripe, column.id)))

    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, file.tail)(OrcPanels.stripe(_, stripe, detail(loads)))

  /** One column of one stripe: its streams, its encoding, and its row index. */
  final case class Column(file: OrcFile, stripe: Int, column: Int) extends OrcNode:
    def label(loads: Loads): String = loads.loaded(file.tail).flatMap(_.columns.lift(column)).fold(s"#$column")(_.name)
    def title(loads: Loads): String = s"${file.name} · stripe ${stripe.toString} · ${label(loads)}"
    override def tone(loads: Loads): Tone = Tone.Type
    override def needs(loads: Loads): List[Source[?]] = super.needs(loads) ++ file.rowIndex(loads, stripe, column)

    /** The row index as far as it has come: none once the footer shows the column has none. */
    private def index(loads: Loads): Either[List[Section], Option[Vector[RowIndexEntry]]] =
      detail(loads).flatMap { _ =>
        file.rowIndex(loads, stripe, column) match
          case None => Right(None)
          case Some(source) =>
            loads(source) match
              case Some(Loadable.Loaded(entries)) => Right(Some(entries))
              case pending => Left(Panels.pending(pending))
      }

    def tabs(loads: Loads): List[Tab] =
      Panels.from(loads, file.tail)(OrcPanels.column(_, stripe, column, file.hints, detail(loads), index(loads)))
