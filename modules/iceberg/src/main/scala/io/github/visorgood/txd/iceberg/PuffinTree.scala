// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Panels.{bars, gridOr, left, num, right, share}
import io.github.visorgood.txd.Section.Facts

/** Puffin behind the file format axis: statistics files, and v3's deletion vectors.
  *
  * In this module rather than one of its own: Puffin is part of the Iceberg spec, and its reader
  * is in iceberg-core, the dependency this module already has (docs/architecture.md, decision 9).
  */
object PuffinFormat extends FileFormat:
  val name = "puffin"

  def open(storage: Storage, path: String, hints: FileHints, session: Session): File =
    PuffinFile(storage, path, session)(hints)

/** A Puffin file: its footer, read once. Its blobs are listed, not opened, so it has no parts. */
/** Equal to any other of the same file in the same store: its `hints` are left out, as a Parquet file's are. */
final case class PuffinFile(storage: Storage, path: String, session: Session)(val hints: FileHints) extends File:
  def footer: PuffinSource = PuffinSource(this)
  def needs(loads: Loads): List[Source[?]] = List(footer)
  def feeds(loads: Loads): Option[Source[?]] = None
  def parts(loads: Loads): List[Node] = Nil

  def tabs(loads: Loads): List[Tab] = loads(footer) match
    case Some(Loadable.Loaded(read)) => PuffinPanels.file(read, hints)
    case pending => PuffinPanels.FileTabs.map(Tab(_, Panels.pending(pending)))

final case class PuffinSource(file: PuffinFile) extends Source[PuffinFooter]:
  def fetch(): PuffinFooter = Iceberg.puffin(file.storage, file.path, file.hints.size)
  def failure(error: Throwable): List[String] = file.session.failure(error, file.path)

/** What a Puffin file's tabs hold: its blobs, and its footer. */
object PuffinPanels:

  val FileTabs: List[String] = List("Blobs", "Footer")

  def file(footer: PuffinFooter, hints: FileHints): List[Tab] =
    def column(id: Int) = hints.column(Some(id), "").fold(s"#$id")(_.name)
    val largest = footer.blobs.map(_.length).maxOption.getOrElse(0L)
    val blobs = gridOr("none")(
      "BLOBS",
      s"${footer.blobs.size}, as the footer lists them",
      List(
        right("#"),
        left("TYPE"),
        left("COLUMNS"),
        left("SNAPSHOT"),
        right("SEQ"),
        right("OFFSET"),
        right("LENGTH"),
        bars,
        left("COMPRESSION"),
        Column("PROPERTIES", shrink = Shrink.KeepStart)
      ),
      footer.blobs.toList.map { blob =>
        List(
          Cell(blob.ordinal.toString, Tone.Number),
          Cell(blob.kind, Tone.Type),
          if blob.fields.isEmpty then Cell.Dash else Cell(blob.fields.map(column).mkString(", "), Tone.Name),
          Cell(blob.snapshotId.toString),
          num(blob.sequenceNumber),
          num(blob.offset),
          Cell.bytes(blob.length),
          Cell.bar(blob.length, largest),
          blob.compression.fold(Cell.dim("none"))(Cell(_)),
          Cell(blob.properties.toList.sorted.map((k, v) => s"$k=$v").mkString(", "))
        )
      }
    )
    val data = footer.blobs.map(_.length).sum
    val facts = Facts(
      "FOOTER",
      "",
      List(
        Fact("created by", footer.properties.get("created-by").fold(Cell.Dash)(Cell(_))),
        Fact("blobs", num(footer.blobs.size.toLong)),
        Fact("blob data", Cell.bytes(data), Cell.dim("  "), share(data, footer.fileSize)),
        Fact("footer", Cell.bytes(footer.footerSize), Cell.dim("  "), share(footer.footerSize, footer.fileSize)),
        Fact("footer compressed", if footer.footerCompressed then Cell("yes, lz4") else Cell.dim("no"))
      )
    )
    val properties = gridOr("none")(
      "PROPERTIES",
      "",
      List(left("KEY"), Column("VALUE", shrink = Shrink.KeepStart)),
      footer.properties.toList.sorted.map((key, value) => List(Cell(key, Tone.Name), Cell(value)))
    )
    FileTabs.zip(List(List(blobs), List(facts, properties))).map(Tab(_, _))
