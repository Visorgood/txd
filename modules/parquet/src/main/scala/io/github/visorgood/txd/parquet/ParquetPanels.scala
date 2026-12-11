// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Panels.{gridOr, left, num, opt, ratio, right, share, single, text}
import io.github.visorgood.txd.Section.{Facts, Grid}

/** What a Parquet file's panels hold: its footer, as tabs, sections and cells.
  *
  * Parquet's vocabulary throughout — the names of fields in its footer — and no judgement: a bar
  * shows how big something is next to its neighbours, never whether that is too big.
  */
object ParquetPanels:

  /** The tabs a Parquet file adds to its file's panel, in order. */
  val FileTabs: List[String] = List("Row groups", "Footer")

  def file(footer: ParquetFooter, hints: FileHints): List[Tab] =
    val largest = footer.rowGroups.map(_.compressedSize).maxOption.getOrElse(0L)
    val groups = Grid(
      "ROW GROUPS",
      s"${footer.rowGroups.size} groups, ${Render.count(footer.rowCount)} rows",
      List(
        right("#"),
        right("ROWS"),
        right("FIRST ROW"),
        right("OFFSET"),
        right("COMPRESSED"),
        left(""),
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
          if footer.encryption == "unencrypted" then Cell.dim(footer.encryption) else Cell(footer.encryption, Tone.Warn)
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
    FileTabs.zip(List(List(groups), List(facts, schema, keyValues))).map(Tab(_, _))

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
            left(""),
            right("RATIO")
          ),
          group.columns.toList.map { chunk =>
            List(
              Cell(chunk.path, Tone.Name),
              Cell(chunk.logicalType.getOrElse(chunk.physicalType), Tone.Type),
              Cell.dim(chunk.codec.toLowerCase),
              Cell(dataEncodings(chunk)),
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

  /** The encodings of the data pages — what decides how values are read — when the writer said. */
  private def dataEncodings(chunk: ColumnChunkMeta): String =
    chunk.dataPages.filter(_.nonEmpty).fold(chunk.encodings.mkString(", "))(_.map(_._1).distinct.mkString(", "))

  def columnChunk(footer: ParquetFooter, ordinal: Int, path: String, hints: FileHints): List[Tab] =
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
        def pages(counts: Option[List[(String, Int)]]) =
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
            Fact("codec", Cell(chunk.codec.toLowerCase)),
            Fact("compressed", Cell.bytes(chunk.compressedSize)),
            Fact("uncompressed", Cell.bytes(chunk.uncompressedSize)),
            Fact("ratio", ratio(chunk.uncompressedSize, chunk.compressedSize)),
            Fact("encodings", Cell(chunk.encodings.mkString(", "))),
            Fact("dictionary pages", pages(chunk.dictionaryPages)),
            Fact("data pages", pages(chunk.dataPages)),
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
        single(identity, storage, statistics, indexes)
