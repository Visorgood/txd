// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.orc

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Panels.{bars, gridOr, left, num, opt, right, share, single, text}
import io.github.visorgood.txd.Section.{Facts, Grid}

import java.util.Locale

/** What an ORC file's panels hold: its tail, and a stripe's footer and row index, as tabs,
  * sections and cells.
  *
  * ORC's vocabulary throughout – postscript, stripe, stream, encoding, row index – and no
  * judgement: a bar shows how big something is next to its neighbours, never whether that is too
  * big. Laid out as Parquet's are, so the two formats read alike.
  */
object OrcPanels:

  /** The tabs an ORC file adds to its file's panel, in order. */
  val FileTabs: List[String] = List("Stripes", "Footer", "Check")

  def file(tail: OrcTail, hints: FileHints): List[Tab] =
    val largest = tail.stripes.map(_.dataLength).maxOption.getOrElse(0L)
    val stripes = Grid(
      "STRIPES",
      s"${Panels.counted(tail.stripes.size.toLong, "stripe", "stripes")}, ${Panels.counted(tail.rowCount, "row", "rows")}",
      List(
        right("#"),
        right("ROWS"),
        right("FIRST ROW"),
        right("OFFSET"),
        right("INDEX"),
        right("DATA"),
        bars,
        right("FOOTER")
      ),
      tail.stripes.toList.map { stripe =>
        List(
          Cell(stripe.ordinal.toString, Tone.Number),
          num(stripe.rowCount),
          num(stripe.firstRow),
          num(stripe.offset),
          Cell.bytes(stripe.indexLength),
          Cell.bytes(stripe.dataLength),
          Cell.bar(stripe.dataLength, largest),
          Cell.bytes(stripe.footerLength)
        )
      }
    )
    val inStripes = tail.stripes.map(_.length).sum
    val facts = Facts(
      "TAIL",
      "postscript, footer and metadata",
      List(
        Fact("written by", text(tail.softwareVersion), Cell.dim(s"  ${tail.writer}, ${tail.writerVersion}")),
        Fact("format", Cell(s"ORC ${tail.fileVersion}")),
        Fact(
          "compression",
          Cell(tail.compression.toLowerCase(Locale.ROOT)),
          Cell.dim(
            if tail.compression == "NONE" then ""
            else s"  in blocks of ${Render.bytes(tail.compressionBlockSize.toLong)}, the tail too"
          )
        ),
        Fact(
          "row index",
          if tail.rowIndexStride > 0 then Cell(s"an entry every ${Render.count(tail.rowIndexStride.toLong)} rows")
          else Cell.dim("none")
        ),
        Fact(
          "stripes",
          Cell.bytes(inStripes),
          Cell.dim("  "),
          share(inStripes, tail.fileSize),
          Cell.dim("  their index, data and footers")
        ),
        Fact(
          "metadata",
          Cell.bytes(tail.metadataLength),
          Cell.dim("  "),
          share(tail.metadataLength, tail.fileSize),
          Cell.dim("  each stripe's statistics")
        ),
        Fact("footer", Cell.bytes(tail.footerLength), Cell.dim("  "), share(tail.footerLength, tail.fileSize)),
        Fact("postscript", Cell.bytes(tail.postscriptLength.toLong)),
        Fact(
          "rows",
          num(tail.rowCount),
          Cell.dim(s"  in ${Panels.counted(tail.stripes.size.toLong, "stripe", "stripes")}")
        ),
        Fact("columns", num(tail.leaves.size.toLong)),
        Fact("calendar", Cell.dim(tail.calendar)),
        Fact("encryption", if tail.encrypted then Cell("columns encrypted", Tone.Warn) else Cell.dim("none"))
      )
    )
    val onDisk = tail.leaves.flatMap(_.stats.bytesOnDisk).maxOption.getOrElse(0L)
    val schema = Grid(
      "SCHEMA",
      "every type is a column, by id",
      List(
        right("ID"),
        left("COLUMN"),
        right("FIELD ID"),
        left("IN TABLE"),
        left("TYPE"),
        right("ON DISK"),
        bars
      ),
      tail.leaves.toList.map { column =>
        List(
          Cell(column.id.toString, Tone.Number),
          Cell(column.name, Tone.Name),
          OrcFormat.fieldId(column, hints).fold(Cell.Dash)(id => Cell(id.toString, Tone.Number)),
          inTable(column, hints),
          Cell(column.typeName, Tone.Type),
          column.stats.bytesOnDisk.fold(Cell.Dash)(Cell.bytes),
          column.stats.bytesOnDisk.fold(Cell.Dash)(Cell.bar(_, onDisk))
        )
      }
    )
    val metadata = gridOr("none")(
      "USER METADATA",
      "",
      List(left("KEY"), right("SIZE"), Column("VALUE", shrink = Shrink.KeepStart)),
      tail.userMetadata.map((key, value) =>
        List(Cell(key, Tone.Name), Cell.bytes(value.size), value.text.fold(Cell.dim("binary"))(Cell.dim))
      )
    )
    FileTabs.zip(List(List(stripes), List(facts, schema, metadata), check(tail, hints))).map(Tab(_, _))

  /** The column's name in the table now: by the field id the file was written with, or by the name
    * it was written under. A rename since shows here.
    */
  private def inTable(column: OrcColumn, hints: FileHints): Cell =
    hints
      .column(OrcFormat.fieldId(column, hints), column.name)
      .fold(Cell.Dash)(hint => Cell(hint.name, if hint.name == column.name then Tone.Dim else Tone.Warn))

  /** What the table records about the file, against what the tail says: the record count, the
    * size, and each column's counts and bounds – of the columns holding values, as the table keeps
    * them; a struct's are its fields'.
    *
    * Counts are compared, since both sides count the same values; nulls as ORC's are worked out
    * (`OrcStats`), so where the table counts them another way it shows here. Bounds are compared
    * by value, both sides spelled as [[Bounds]] spells them: a table's need only contain every
    * value, so wider is no fault – Iceberg raises an ORC timestamp's upper to the microsecond.
    */
  private def check(tail: OrcTail, hints: FileHints): List[Section] =
    if hints.records.isEmpty && hints.columns.isEmpty then
      List(Section.titled("CHECK", "no table to check the tail against"))
    else
      def agree(table: Option[Long], file: Option[Long]): Cell = (table, file) match
        case (Some(expected), Some(found)) =>
          if expected == found then Cell("same", Tone.Good)
          else Cell(s"differs by ${Render.count(found - expected)}", Tone.Bad)
        case _ => Cell.Dash
      val file = Facts(
        "FILE",
        "the table's record, against the tail",
        List(
          Fact(
            "records",
            opt(hints.records),
            Cell.dim("  in the table, "),
            num(tail.rowCount),
            Cell.dim("  in the tail  "),
            agree(hints.records, Some(tail.rowCount))
          ),
          Fact(
            "size",
            opt(hints.size),
            Cell.dim("  in the table, "),
            num(tail.fileSize),
            Cell.dim("  read  "),
            agree(hints.size, Some(tail.fileSize))
          )
        )
      )
      val primitive = tail.leaves.filterNot(_.compound)
      val keepsIds = hints.properties.contains(OrcFormat.FieldIdAttribute)
      val matched = primitive.toList.map { column =>
        val fieldId = OrcFormat.fieldId(column, hints)
        (column, fieldId, hints.column(fieldId, column.name))
      }
      val counts = Grid(
        "COUNTS",
        "values with nulls, and nulls: the table's, then the file's",
        List(
          left("COLUMN"),
          // Left out before the verdict, in a narrow pane: what the table calls the column, then its id.
          Column("FIELD ID", Align.Right, optional = true),
          Column("IN TABLE", optional = true),
          right("TABLE VALUES"),
          right("FILE VALUES"),
          right("TABLE NULLS"),
          right("FILE NULLS"),
          left("")
        ),
        matched.map { (column, fieldId, hint) =>
          val verdicts = List(
            agree(hint.flatMap(_.valueCount), column.stats.valuesWithNulls),
            agree(hint.flatMap(_.nullCount), column.stats.nulls)
          )
          val verdict =
            if hint.isEmpty then
              // Without the key, the table finds columns by name: a column without an id is no news.
              if !keepsIds then Cell.dim("no table column of this name")
              else if fieldId.isEmpty then Cell("no field id", Tone.Warn)
              else Cell.dim("the table keeps no metrics")
            else if column.inContainer then Cell.dim("in a list or map: ORC counts elements")
            else verdicts.find(_.tone == Tone.Bad).orElse(verdicts.find(_.tone == Tone.Good)).getOrElse(Cell.Dash)
          List(
            Cell(column.name, Tone.Name),
            fieldId.fold(Cell.Dash)(id => Cell(id.toString, Tone.Number)),
            hint.fold(Cell.Dash)(h => Cell(h.name, if h.name == column.name then Tone.Dim else Tone.Warn)),
            opt(hint.flatMap(_.valueCount)),
            // Not known below a list or a map, where ORC counts elements and no nulls.
            opt(column.stats.valuesWithNulls),
            opt(hint.flatMap(_.nullCount)),
            opt(column.stats.nulls),
            verdict
          )
        }
      )
      val bounds = Grid(
        "BOUNDS",
        "the table's, then the file's: the table's may be wider, never narrower",
        List(
          left("COLUMN"),
          Column("TABLE LOWER", shrink = Shrink.KeepStart),
          Column("FILE MIN", shrink = Shrink.KeepStart),
          Column("TABLE UPPER", shrink = Shrink.KeepStart),
          Column("FILE MAX", shrink = Shrink.KeepStart),
          left("")
        ),
        matched.map { (column, _, hint) =>
          List(
            Cell(column.name, Tone.Name),
            text(hint.flatMap(_.lower)),
            text(column.stats.min),
            text(hint.flatMap(_.upper)),
            text(column.stats.max),
            hint.fold(Cell.Dash)(h =>
              Bounds.verdict(h.typeName, (h.lower, h.upper), (column.stats.min, column.stats.max))
            )
          )
        }
      )
      List(file, counts, bounds)

  /** A stripe: its place and size from the tail, its columns' statistics from the tail's metadata,
    * and their encodings and streams from the stripe's own footer, once read.
    */
  def stripe(tail: OrcTail, ordinal: Int, detail: Either[List[Section], StripeDetail]): List[Tab] =
    tail.stripes.lift(ordinal) match
      case None => single(Section.text(Cell(s"no stripe $ordinal in this file", Tone.Warn)))
      case Some(stripe) =>
        val facts = Facts(
          "STRIPE",
          s"#$ordinal of ${tail.stripes.size}",
          List(
            Fact("rows", num(stripe.rowCount)),
            Fact("first row", num(stripe.firstRow)),
            Fact("offset", num(stripe.offset)),
            Fact(
              "length",
              Cell.bytes(stripe.length),
              Cell.dim("  "),
              share(stripe.length, tail.fileSize),
              Cell.dim(" of the file")
            ),
            Fact("index", Cell.bytes(stripe.indexLength), Cell.dim("  row index and bloom filters")),
            Fact("data", Cell.bytes(stripe.dataLength)),
            Fact("footer", Cell.bytes(stripe.footerLength), Cell.dim("  streams and encodings")),
            Fact(
              "writer time zone",
              detail.fold(_ => Cell.dim("…"), d => text(d.writerTimezone))
            )
          )
        )
        val storage = detail.fold(
          waiting => Section.text(Cell("COLUMNS", Tone.Heading)) :: waiting,
          read =>
            val sizes = tail.leaves.map(column => column -> streams(read, column.id))
            val largest = sizes.map((_, s) => data(s)).maxOption.getOrElse(0L)
            List(
              Grid(
                "COLUMNS",
                "from the stripe's footer",
                List(
                  left("COLUMN"),
                  Column("TYPE", shrink = Shrink.KeepStart),
                  left("ENCODING"),
                  Column("STREAMS", shrink = Shrink.KeepStart),
                  right("DATA"),
                  bars,
                  right("INDEX")
                ),
                sizes.toList.map { (column, own) =>
                  List(
                    Cell(column.name, Tone.Name),
                    Cell(column.typeName, Tone.Type),
                    read.encodings.lift(column.id).fold(Cell.Dash)(encoding),
                    Cell.dim(own.filterNot(_.isIndex).map(_.kind).mkString(", ")),
                    Cell.bytes(data(own)),
                    Cell.bar(data(own), largest),
                    Cell.bytes(own.filter(_.isIndex).map(_.length).sum)
                  )
                }
              )
            )
        )
        val statistics = gridOr("the writer kept no statistics for this stripe")(
          "STATISTICS",
          "per column, from the tail's metadata",
          List(
            left("COLUMN"),
            right("VALUES"),
            right("NULLS"),
            Column("MIN", shrink = Shrink.KeepStart),
            Column("MAX", shrink = Shrink.KeepStart),
            right("BLOOM FILTER")
          ),
          tail.leaves.toList.flatMap { column =>
            stripe.columns.lift(column.id).map { stats =>
              List(
                Cell(column.name, Tone.Name),
                num(stats.values),
                opt(stats.nulls),
                text(stats.min),
                text(stats.max),
                detail.fold(
                  _ => Cell.dim("…"),
                  read => bloomFilter(streams(read, column.id)).fold(Cell.Dash)(Cell.bytes)
                )
              )
            }
          }
        )
        single((facts :: storage) :+ statistics*)

  private def streams(read: StripeDetail, column: Int): Vector[StreamMeta] = read.streams.filter(_.column == column)
  private def data(streams: Vector[StreamMeta]): Long = streams.filterNot(_.isIndex).map(_.length).sum

  private def bloomFilter(streams: Vector[StreamMeta]): Option[Long] =
    streams.filter(_.kind.startsWith("BLOOM_FILTER")).map(_.length).reduceOption(_ + _)

  /** `DICTIONARY_V2, 3 entries`: the encoding, and the dictionary's size where there is one. */
  private def encoding(meta: EncodingMeta): Cell =
    val name = meta.kind.toLowerCase(Locale.ROOT)
    Cell(meta.dictionarySize.fold(name)(n => s"$name, ${Render.count(n.toLong)} entries"))

  /** The tabs of a column in a stripe, in order. */
  val ColumnTabs: List[String] = List("Column", "Row index")

  def column(
      tail: OrcTail,
      ordinal: Int,
      id: Int,
      hints: FileHints,
      detail: Either[List[Section], StripeDetail],
      index: Either[List[Section], Option[Vector[RowIndexEntry]]]
  ): List[Tab] =
    (tail.stripes.lift(ordinal), tail.columns.lift(id)) match
      case (None, _) => single(Section.text(Cell(s"no stripe $ordinal in this file", Tone.Warn)))
      case (_, None) => single(Section.text(Cell(s"no column $id in this file", Tone.Warn)))
      case (Some(stripe), Some(column)) =>
        val fieldId = OrcFormat.fieldId(column, hints)
        val known = hints.column(fieldId, column.name)
        val identity = Facts(
          "COLUMN",
          "",
          List(
            Fact("name", Cell(column.name, Tone.Name)),
            Fact("id", Cell(column.id.toString, Tone.Number), Cell.dim("  in ORC's numbering of the schema")),
            Fact(
              "field id",
              fieldId.fold(Cell.Dash)(n => Cell(n.toString, Tone.Number)) ::
                known.map(hint => Cell.dim(s"  ${hint.name}, ${hint.typeName}")).toList*
            ),
            Fact(
              "attributes",
              if column.attributes.isEmpty then Cell.Dash
              else Cell.dim(column.attributes.toList.sorted.map((k, v) => s"$k=$v").mkString(", "))
            ),
            Fact("type", Cell(column.typeName, Tone.Type)),
            Fact(
              "parent",
              column.parent
                .flatMap(tail.columns.lift)
                .fold(Cell.Dash)(p => if p.id == 0 then Cell.dim("the row") else Cell(p.name, Tone.Name))
            )
          )
        )
        val stats = stripe.columns.lift(id).getOrElse(OrcStats.none)
        val statistics = Facts(
          "STATISTICS",
          "in this stripe",
          List(
            Fact("values", num(stats.values), Cell.dim("  without nulls")),
            Fact(
              "nulls",
              opt(stats.nulls),
              Cell.dim(
                if column.inContainer then "  below a list or map: not known"
                else if stats.hasNull then "  some written as null"
                else if stats.nulls.exists(_ > 0) then "  none written: a struct above is null"
                else ""
              )
            ),
            Fact("min", text(stats.min)),
            Fact("max", text(stats.max)),
            Fact("sum", text(stats.sum))
          )
        )
        val encodingAndStreams = detail.fold(
          waiting => Section.text(Cell("STREAMS", Tone.Heading)) :: waiting,
          read =>
            val own = streams(read, id)
            List(
              Facts(
                "ENCODING",
                "",
                List(
                  Fact("encoding", read.encodings.lift(id).fold(Cell.Dash)(encoding)),
                  Fact("data", Cell.bytes(data(own))),
                  Fact("bloom filter", bloomFilter(own).fold(Cell.dim("none"))(Cell.bytes))
                )
              ),
              gridOr("none")(
                "STREAMS",
                "in the order they sit in the stripe",
                List(left("KIND"), right("OFFSET"), right("LENGTH"), left("")),
                own.toList.map(stream =>
                  List(
                    Cell(stream.kind),
                    num(stream.offset),
                    Cell.bytes(stream.length),
                    if stream.isIndex then Cell.dim("index") else Cell.dim("data")
                  )
                )
              )
            )
        )
        val runs = index.fold(waiting => waiting, rowIndex(_, stripe, tail.rowIndexStride))
        ColumnTabs.zip(List((identity :: statistics :: encodingAndStreams), runs)).map(Tab(_, _))

  /** A column's row index in a stripe: an entry per run of rows, with that run's statistics –
    * what lets a reader skip a run without decompressing it.
    */
  private def rowIndex(index: Option[Vector[RowIndexEntry]], stripe: StripeMeta, stride: Int): List[Section] =
    val entries = index.getOrElse(Vector.empty)
    if entries.isEmpty then List(Section.titled("ROW INDEX", "none: the writer did not write one"))
    else
      List(
        Grid(
          "ROW INDEX",
          s"${entries.size} ${if entries.size == 1 then "entry" else "entries"} of up to ${Render.count(stride.toLong)} rows",
          List(
            right("#"),
            right("FIRST ROW"),
            right("ROWS"),
            right("VALUES"),
            right("NULLS"),
            Column("MIN", shrink = Shrink.KeepStart),
            Column("MAX", shrink = Shrink.KeepStart)
          ),
          entries.toList.map { entry =>
            List(
              Cell(entry.ordinal.toString, Tone.Number),
              num(stripe.firstRow + entry.firstRow),
              num(entry.rows),
              num(entry.stats.values),
              opt(entry.stats.nulls),
              text(entry.stats.min),
              text(entry.stats.max)
            )
          }
        )
      )
