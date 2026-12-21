// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Panels.{bars, gridOr, left, num, opt, ratio, right, share, single, text}
import io.github.visorgood.txd.Section.{Facts, Grid}

import java.util.Locale

/** What a Parquet file's panels hold: its footer, as tabs, sections and cells.
  *
  * Parquet's vocabulary throughout – the names of fields in its footer – and no judgement: a bar
  * shows how big something is next to its neighbours, never whether that is too big.
  */
object ParquetPanels:

  /** The tabs a Parquet file adds to its file's panel, in order. */
  val FileTabs: List[String] = List("Row groups", "Footer", "Check")

  def file(footer: ParquetFooter, hints: FileHints): List[Tab] =
    val largest = footer.rowGroups.map(_.compressedSize).maxOption.getOrElse(0L)
    val groups = Grid(
      "ROW GROUPS",
      s"${Panels.counted(footer.rowGroups.size.toLong, "group", "groups")}, ${Panels.counted(footer.rowCount, "row", "rows")}",
      List(
        right("#"),
        right("ROWS"),
        right("FIRST ROW"),
        right("OFFSET"),
        right("COMPRESSED"),
        bars,
        right("UNCOMPRESSED"),
        right("RATIO")
      ),
      footer.rowGroups.toList.map { group =>
        List(
          Cell(group.ordinal.toString, Tone.Number),
          num(group.rowCount),
          opt(group.firstRowIndex),
          num(group.startingOffset),
          Cell.bytes(group.compressedSize),
          Cell.bar(group.compressedSize, largest),
          Cell.bytes(group.uncompressedSize),
          ratio(group.uncompressedSize, group.compressedSize)
        )
      }
    )
    val data = footer.rowGroups.map(_.compressedSize).sum
    // The layout is `PAR1`, the row groups, whatever else, the footer, its length and `PAR1` again.
    val outside = (footer.fileSize - 4 - data - footer.footerLength - 8).max(0)
    val facts = Facts(
      "FOOTER",
      "",
      List(
        Fact("created by", text(footer.createdBy)),
        Fact("row group data", Cell.bytes(data), Cell.dim("  "), share(data, footer.fileSize)),
        // Page indexes and bloom filters sit between the last row group and the footer.
        Fact(
          "outside row groups",
          Cell.bytes(outside),
          Cell.dim("  "),
          share(outside, footer.fileSize),
          Cell.dim("  page indexes, bloom filters")
        ),
        Fact("footer", Cell.bytes(footer.footerLength), Cell.dim("  "), share(footer.footerLength, footer.fileSize)),
        Fact("row groups", num(footer.rowGroups.size)),
        Fact("rows", num(footer.rowCount)),
        Fact("leaf columns", num(footer.columns.size)),
        Fact(
          "encryption",
          if footer.encryption == Encryption.Unencrypted then Cell.dim(footer.encryption.label)
          else Cell(footer.encryption.label, Tone.Warn)
        )
      )
    )
    val schema = Grid(
      "SCHEMA",
      "leaf columns",
      List(left("COLUMN"), right("FIELD ID"), left("IN TABLE"), left("PHYSICAL"), left("LOGICAL"), left("REPETITION")),
      footer.columns.map { column =>
        val current = hints.column(column.fieldId, column.path).map(_.name)
        List(
          Cell(column.path, Tone.Name),
          column.fieldId.fold(Cell.Dash)(id => Cell(id.toString, Tone.Number)),
          // The column's name now, by field id. A rename since the file was written shows here.
          current.fold(Cell.Dash)(name => Cell(name, if name == column.path then Tone.Dim else Tone.Warn)),
          Cell(column.physicalType, Tone.Type),
          text(column.logicalType, Tone.Type),
          Cell.dim(column.repetition)
        )
      }
    )
    val keyValues = gridOr("none")(
      "KEY-VALUE METADATA",
      "",
      List(left("KEY"), right("SIZE"), Column("VALUE", shrink = Shrink.KeepStart)),
      footer.keyValueMetadata.map((key, value) =>
        List(Cell(key, Tone.Name), Cell.bytes(value.length.toLong), Cell.dim(value))
      )
    )
    FileTabs.zip(List(List(groups), List(facts, schema, keyValues), check(footer, hints))).map(Tab(_, _))

  /** What the table records about the file, against what the footer says: the record count,
    * the size, and each column's counts and bounds.
    *
    * Counts are compared, since both sides count the same values. Bounds are compared by value,
    * both sides spelled as [[Bounds]] spells them: a table's need only contain every value, so
    * wider is no fault – a table format may keep a string's cut to its first characters.
    */
  private def check(footer: ParquetFooter, hints: FileHints): List[Section] =
    if hints.records.isEmpty && hints.columns.isEmpty then
      List(Section.titled("CHECK", "no table to check the footer against"))
    else
      def agree(table: Option[Long], file: Option[Long]): Cell = (table, file) match
        case (Some(expected), Some(found)) =>
          if expected == found then Cell("same", Tone.Good)
          else Cell(s"differs by ${Render.count(found - expected)}", Tone.Bad)
        case _ => Cell.Dash
      val file = Facts(
        "FILE",
        "the table's record, against the footer",
        List(
          Fact(
            "records",
            opt(hints.records),
            Cell.dim("  in the table, "),
            num(footer.rowCount),
            Cell.dim("  in the footer  "),
            agree(hints.records, Some(footer.rowCount))
          ),
          Fact(
            "size",
            opt(hints.size),
            Cell.dim("  in the table, "),
            num(footer.fileSize),
            Cell.dim("  read  "),
            agree(hints.size, Some(footer.fileSize))
          )
        )
      )
      val matched = footer.columns.map(column => column -> hints.column(column.fieldId, column.path))
      val counts = Grid(
        "COUNTS",
        "values with nulls, and nulls: the table's, then the footer's",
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
        matched.map { (column, hint) =>
          val verdicts = List(
            agree(hint.flatMap(_.valueCount), Some(column.valueCount)),
            agree(hint.flatMap(_.nullCount), column.nullCount)
          )
          val verdict =
            if hint.isEmpty then
              if column.fieldId.isEmpty then Cell("no field id", Tone.Warn) else Cell.dim("the table keeps no metrics")
            else verdicts.find(_.tone == Tone.Bad).orElse(verdicts.find(_.tone == Tone.Good)).getOrElse(Cell.Dash)
          List(
            Cell(column.path, Tone.Name),
            column.fieldId.fold(Cell.Dash)(id => Cell(id.toString, Tone.Number)),
            hint.fold(Cell.Dash)(h => Cell(h.name, if h.name == column.path then Tone.Dim else Tone.Warn)),
            opt(hint.flatMap(_.valueCount)),
            num(column.valueCount),
            opt(hint.flatMap(_.nullCount)),
            opt(column.nullCount),
            verdict
          )
        }
      )
      val bounds = Grid(
        "BOUNDS",
        "the table's, then the footer's: the table's may be wider, never narrower",
        List(
          left("COLUMN"),
          Column("TABLE LOWER", shrink = Shrink.KeepStart),
          Column("FILE MIN", shrink = Shrink.KeepStart),
          Column("TABLE UPPER", shrink = Shrink.KeepStart),
          Column("FILE MAX", shrink = Shrink.KeepStart),
          left("")
        ),
        matched.map { (column, hint) =>
          List(
            Cell(column.path, Tone.Name),
            text(hint.flatMap(_.lower)),
            text(column.min),
            text(hint.flatMap(_.upper)),
            text(column.max),
            hint.fold(Cell.Dash)(h => Bounds.verdict(h.typeName, (h.lower, h.upper), (column.min, column.max)))
          )
        }
      )
      List(file, counts, bounds)

  def rowGroup(footer: ParquetFooter, ordinal: Int): List[Tab] =
    footer.rowGroups.lift(ordinal) match
      case None => single(Section.text(Cell(s"no row group $ordinal in this file", Tone.Warn)))
      case Some(group) =>
        val facts = Facts(
          "ROW GROUP",
          s"#$ordinal of ${footer.rowGroups.size}",
          List(
            Fact("rows", num(group.rowCount)),
            Fact("first row", opt(group.firstRowIndex)),
            Fact("offset", num(group.startingOffset)),
            Fact(
              "compressed",
              Cell.bytes(group.compressedSize),
              Cell.dim("  "),
              share(group.compressedSize, footer.fileSize),
              Cell.dim(" of the file")
            ),
            Fact("uncompressed", Cell.bytes(group.uncompressedSize)),
            Fact("ratio", ratio(group.uncompressedSize, group.compressedSize))
          )
        )
        val largest = group.columns.map(_.compressedSize).maxOption.getOrElse(0L)
        // Two grids rather than one: storage and statistics side by side do not fit a pane, and
        // a timestamp bound alone is 31 characters in Parquet's own rendering.
        val chunks = Grid(
          "COLUMN CHUNKS",
          "",
          List(
            left("COLUMN"),
            Column("TYPE", shrink = Shrink.KeepStart),
            left("CODEC"),
            Column("ENCODINGS", shrink = Shrink.KeepStart),
            right("VALUES"),
            right("COMPRESSED"),
            bars,
            right("RATIO")
          ),
          group.columns.toList.map { chunk =>
            List(
              Cell(chunk.path, Tone.Name),
              Cell(chunk.logicalType.getOrElse(chunk.physicalType), Tone.Type),
              Cell.dim(chunk.codec.toLowerCase(Locale.ROOT)),
              Cell(dataEncodings(chunk), if chunk.dictionaryFallback.contains(true) then Tone.Warn else Tone.Plain),
              num(chunk.valueCount),
              Cell.bytes(chunk.compressedSize),
              Cell.bar(chunk.compressedSize, largest),
              ratio(chunk.uncompressedSize, chunk.compressedSize)
            )
          }
        )
        val statistics = Grid(
          "STATISTICS",
          "per chunk",
          List(
            left("COLUMN"),
            right("NULLS"),
            Column("MIN", shrink = Shrink.KeepStart),
            Column("MAX", shrink = Shrink.KeepStart),
            left("PAGE INDEX"),
            right("BLOOM FILTER")
          ),
          group.columns.toList.map { chunk =>
            List(
              Cell(chunk.path, Tone.Name),
              opt(chunk.nullCount),
              text(chunk.min),
              text(chunk.max),
              if chunk.columnIndex.isDefined && chunk.offsetIndex.isDefined then Cell("yes")
              else if chunk.offsetIndex.isDefined then Cell("offsets only")
              else Cell.Dash,
              chunk.bloomFilter.fold(Cell.Dash)(at => at.length.fold(Cell("yes"))(n => Cell.bytes(n.toLong)))
            )
          }
        )
        single(facts, chunks, statistics)

  /** Whether the chunk's data pages are dictionary-encoded: all of them, or some until the
    * dictionary filled up and the writer went on in plain encoding.
    */
  private def dictionary(chunk: ColumnChunkMeta): Cell =
    chunk.dictionaryFallback match
      case None => if chunk.dictionaryPageOffset.isDefined then Cell("used") else Cell.dim("not used")
      case Some(true) =>
        val plain = chunk.dataPages.getOrElse(Nil).collect { case (e, n) if !ColumnChunkMeta.isDictionary(e) => n }.sum
        Cell(s"full: the last $plain data pages fell back to plain encoding", Tone.Warn)
      case Some(false) =>
        if chunk.dataPages.exists(_.exists((e, _) => ColumnChunkMeta.isDictionary(e))) then Cell("every data page")
        else Cell.dim("not used")

  /** The encodings of the data pages – what decides how values are read – when the writer said. */
  private def dataEncodings(chunk: ColumnChunkMeta): String =
    chunk.dataPages.filter(_.nonEmpty).fold(chunk.encodings.mkString(", "))(_.map(_._1).distinct.mkString(", "))

  /** The tabs of a column chunk, in order. */
  val ChunkTabs: List[String] = List("Chunk", "Pages")

  /** A chunk's pages, from its page index: where each is, which rows it holds, its bounds.
    *
    * The bounds' order is the writer's claim: `ascending` means each page's min and max are no
    * lower than the page before's, which is what lets a reader stop at the first page past a
    * filter's value instead of checking them all.
    */
  def pages(index: PageIndex): List[Section] =
    if !index.hasOffsets then List(Section.titled("PAGES", "no page index: the writer did not write one"))
    else
      val largest = index.pages.map(_.compressedSize.toLong).maxOption.getOrElse(0L)
      val unencoded = index.pages.exists(_.unencodedBytes.isDefined)
      val note = s"${index.pages.size} pages" +
        index.boundaryOrder.fold(", offsets only: no column index")(order => s", bounds $order")
      List(
        Grid(
          "PAGES",
          note,
          List(
            right("#"),
            right("FIRST ROW"),
            right("ROWS"),
            right("OFFSET"),
            right("COMPRESSED"),
            bars,
            right("NULLS"),
            Column("MIN", shrink = Shrink.KeepStart),
            Column("MAX", shrink = Shrink.KeepStart)
          ) ::: (if unencoded then List(right("UNENCODED")) else Nil),
          index.pages.toList.map { page =>
            List(
              Cell(page.ordinal.toString, Tone.Number),
              num(page.firstRow),
              num(page.rows),
              num(page.offset),
              Cell.bytes(page.compressedSize.toLong),
              Cell.bar(page.compressedSize.toLong, largest),
              opt(page.nullCount),
              if page.nullPage then Cell.dim("all null") else text(page.min),
              text(page.max)
            ) ::: (if unencoded then List(page.unencodedBytes.fold(Cell.Dash)(Cell.bytes)) else Nil)
          }
        )
      )

  def columnChunk(
      footer: ParquetFooter,
      ordinal: Int,
      path: String,
      hints: FileHints,
      pageList: List[Section]
  ): List[Tab] =
    val chunk = footer.rowGroups.lift(ordinal).flatMap(_.columns.find(_.path == path))
    val column = footer.columns.find(_.path == path)
    chunk match
      case None => single(Section.text(Cell(s"no column $path in row group $ordinal", Tone.Warn)))
      case Some(chunk) =>
        // The column as the table knows it now: by the field id the file was written with, or by
        // the name it was written under.
        val known = column.flatMap(c => hints.column(c.fieldId, c.path))
        def location(index: Option[IndexLocation]) = index.fold(List(Cell.dim("none"))) { at =>
          at.length.fold(List(Cell(s"at ${Render.count(at.offset)}", Tone.Number))) { length =>
            List(Cell.bytes(length.toLong), Cell.dim(s"  at ${Render.count(at.offset)}"))
          }
        }
        def pageCounts(counts: Option[List[(String, Int)]]) =
          counts
            .filter(_.nonEmpty)
            .fold(Cell.Dash)(list => Cell(list.map((encoding, n) => s"$n $encoding").mkString(", ")))
        val identity = Facts(
          "COLUMN",
          "",
          List(
            Fact("path", Cell(chunk.path, Tone.Name)),
            Fact(
              "field id",
              column.flatMap(_.fieldId).fold(Cell.Dash)(id => Cell(id.toString, Tone.Number)) ::
                known.map(hint => Cell.dim(s"  ${hint.name}, ${hint.typeName}")).toList*
            ),
            Fact("physical type", Cell(chunk.physicalType, Tone.Type)),
            Fact("logical type", text(chunk.logicalType, Tone.Type)),
            Fact("repetition", text(column.map(_.repetition))),
            Fact(
              "levels",
              text(column.map(c => s"definition ${c.maxDefinitionLevel}, repetition ${c.maxRepetitionLevel}"))
            )
          )
        )
        val storage = Facts(
          "STORAGE",
          "",
          List(
            Fact("codec", Cell(chunk.codec.toLowerCase(Locale.ROOT))),
            Fact("compressed", Cell.bytes(chunk.compressedSize)),
            Fact("uncompressed", Cell.bytes(chunk.uncompressedSize)),
            Fact("ratio", ratio(chunk.uncompressedSize, chunk.compressedSize)),
            Fact("encodings", Cell(chunk.encodings.mkString(", "))),
            Fact("dictionary pages", pageCounts(chunk.dictionaryPages)),
            Fact("dictionary", dictionary(chunk)),
            Fact("data pages", pageCounts(chunk.dataPages)),
            Fact(
              "dictionary page",
              chunk.dictionaryPageOffset.fold(Cell.dim("none"))(o => Cell(s"at ${Render.count(o)}", Tone.Number))
            ),
            Fact("first data page", Cell(s"at ${Render.count(chunk.firstDataPageOffset)}", Tone.Number))
          )
        )
        val statistics = Facts(
          "STATISTICS",
          "",
          List(
            Fact("values", num(chunk.valueCount)),
            Fact("nulls", opt(chunk.nullCount)),
            Fact("min", text(chunk.min)),
            Fact("max", text(chunk.max))
          ) ::: chunk.unencodedByteArrayBytes.map(n => Fact("unencoded bytes", Cell.bytes(n))).toList
        )
        val indexes = Facts(
          "INDEXES",
          "",
          List(
            Fact("column index", location(chunk.columnIndex)*),
            Fact("offset index", location(chunk.offsetIndex)*),
            Fact("bloom filter", location(chunk.bloomFilter)*)
          )
        )
        ChunkTabs.zip(List(List(identity, storage, statistics, indexes), pageList)).map(Tab(_, _))
