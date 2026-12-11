// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.Section.{Facts, Grid, Text}
import org.apache.iceberg.types.Types

import scala.jdk.CollectionConverters.*

/** What each node's panel holds: the domain values, arranged as tabs, sections and cells.
  *
  * Iceberg's vocabulary throughout — the headings and labels are the names of fields in its
  * metadata and of columns in its metadata tables — and no judgement: a bar shows how big
  * something is next to its neighbours, never whether that is too big. Thresholds belong to
  * `diagnose`, and come from the table's own properties.
  */
object Panels:

  def of(state: Explorer): Panel =
    val node = state.selected
    val title = state.title(node)

    def from[A](source: Source[A])(build: A => List[Tab]): Panel =
      Panel(title, state.loads(source).fold(waiting)(answered(_)(build)))

    node match
      case Node.Warehouse | Node.Namespace(_) => from(Source.Listing(Node.namespaceOf(node)))(listing)
      case Node.Table(name) => from(Source.Description(name))(table)
      case Node.Snapshots(table) => from(Source.History(table))(history)
      case Node.Refs(table) => from(Source.Refs(table))(refs)
      case Node.Partitions(table) => from(Source.Files(table))(partitions)
      case Node.Partition(table, key) => from(Source.Files(table))(partition(_, key))
      case Node.File(table, path) => from(Source.Files(table))(file(_, path, state.loads(Source.Footer(table, path))))
      case Node.RowGroup(table, path, ordinal) =>
        from(Source.Footer(table, path))(rowGroup(_, ordinal))
      case Node.ColumnChunk(table, path, ordinal, column) =>
        from(Source.Footer(table, path))(columnChunk(_, ordinal, column, state.fileRow(table, path)))

  private def answered[A](load: Loadable[A])(build: A => List[Tab]): List[Tab] = load match
    case Loadable.Loaded(value) => build(value)
    case Loadable.Loading => waiting
    case Loadable.Failed(lines) => List(Tab("", List(failed(lines))))

  private val waiting: List[Tab] = List(Tab("", List(Section.text(Cell.dim("loading…")))))

  private def failed(lines: List[String]): Section = Text(lines.map(line => List(Cell(line, Tone.Bad))))

  private def single(sections: Section*): List[Tab] = List(Tab("", sections.toList))

  /** A grid, or a line saying there is nothing to put in one. */
  private def gridOr(empty: String)(title: String, note: String, columns: List[Column], rows: List[List[Cell]]) =
    if rows.isEmpty then Section.text(Cell(title, Tone.Heading), Cell.dim(s"  $empty"))
    else Grid(title, note, columns, rows)

  private def opt(value: Option[Long]): Cell = value.fold(Cell.Dash)(Cell.number)
  private def text(value: Option[String], tone: Tone = Tone.Plain): Cell = value.fold(Cell.Dash)(Cell(_, tone))
  private def num(value: Long): Cell = Cell.number(value)

  private def right(header: String) = Column(header, Align.Right)
  private def left(header: String) = Column(header)

  /** `1.6x`: how much the codec saved. */
  private def ratio(uncompressed: Long, compressed: Long): Cell =
    if compressed <= 0 then Cell.Dash else Cell(f"${uncompressed.toDouble / compressed}%.1fx", Tone.Number)

  private def share(part: Long, whole: Long): Cell =
    if whole <= 0 then Cell.Dash else Cell.dim(f"${100.0 * part / whole}%.1f%%")

  /** Coloured by what the commit did: appends add, deletes remove, overwrites do both. */
  private def operation(name: String): Cell = Cell(
    name,
    name match
      case "append" => Tone.Good
      case "delete" => Tone.Bad
      case "overwrite" => Tone.Warn
      case _ => Tone.Accent
  )

  private def content(value: Content): Cell = Cell(value.label, if value.isDelete then Tone.Bad else Tone.Plain)

  // ---------------------------------------------------------------- catalog

  private def listing(entries: List[CatalogEntry]): List[Tab] =
    val namespaces = entries.count(_.kind == CatalogEntry.Kind.Namespace)
    val tables = entries.size - namespaces
    val rows = entries.map { entry =>
      val namespace = entry.kind == CatalogEntry.Kind.Namespace
      List(Cell(entry.name, if namespace then Tone.Accent else Tone.Name), Cell.dim(entry.kind.toString.toLowerCase))
    }
    single(
      gridOr("empty")("CONTENTS", s"$namespaces namespaces, $tables tables", List(left("NAME"), left("KIND")), rows)
    )

  // ---------------------------------------------------------------- table

  private def table(description: TableDescription): List[Tab] =
    val layout = description.layout
    val spec = description.spec
    val order = description.sortOrder
    val schema = description.schema
    val overview = Facts(
      "TABLE",
      "",
      List(
        Fact("format version", Cell(layout.formatVersion.toString, Tone.Number)),
        Fact("location", Cell(layout.location, Tone.Path)),
        Fact("uuid", Cell.dim(layout.uuid)),
        Fact("last updated", Cell(Render.at(layout.lastUpdatedMs))),
        Fact(
          "partitioned by",
          if spec.isUnpartitioned then Cell.dim("unpartitioned") else Cell(specFields(description))
        ),
        Fact("sorted by", if order.isUnsorted then Cell.dim("unsorted") else Cell(sortFields(description))),
        Fact("snapshots", num(layout.snapshotCount)),
        Fact("refs", if layout.refs.isEmpty then Cell.dim("none") else Cell(layout.refs.mkString(", "), Tone.Accent))
      ) ::: layout.nextRowId.map(id => Fact("next-row-id", num(id))).toList
    )
    val current = layout.current match
      case None =>
        Section.text(Cell("CURRENT SNAPSHOT", Tone.Heading), Cell.dim("  none — the table has never been written to"))
      case Some(snapshot) =>
        def row(label: String, value: Option[Long], cell: Long => Cell = num) =
          value.map(v => Fact(label, cell(v))).toList
        Facts(
          "CURRENT SNAPSHOT",
          snapshot.id.toString,
          List(
            Fact("committed", Cell(Render.at(snapshot.timestampMs))),
            Fact("operation", operation(snapshot.operation))
          )
            ::: row("data files", snapshot.dataFiles)
            ::: row("delete files", snapshot.deleteFiles)
            ::: row("records", snapshot.records)
            // Right under records: under merge-on-read the rows they delete are still counted there.
            ::: row("position deletes", snapshot.positionDeletes)
            ::: row("equality deletes", snapshot.equalityDeletes)
            ::: row("total size", snapshot.sizeInBytes, Cell.bytes)
        )

    val identifiers = schema.identifierFieldNames.asScala.toList.sorted
    val schemaTab = List(
      Grid(
        "SCHEMA",
        s"schema-id ${schema.schemaId}" + (if identifiers.isEmpty then ""
                                           else s", identifier ${identifiers.mkString(", ")}"),
        List(right("ID"), left("NAME"), left("TYPE"), left("NULLABILITY"), Column("DOC", shrink = Shrink.KeepStart)),
        schema.columns.asScala.toList.flatMap(fieldRows(_, 0))
      )
    )

    val partitioning = List(
      if spec.isUnpartitioned then Section.text(Cell("PARTITION SPEC", Tone.Heading), Cell.dim("  unpartitioned"))
      else
        Grid(
          "PARTITION SPEC",
          s"spec-id ${spec.specId}",
          List(right("FIELD ID"), left("NAME"), left("TRANSFORM"), left("SOURCE")),
          spec.fields.asScala.toList.map { field =>
            List(
              Cell(field.fieldId.toString, Tone.Number),
              Cell(field.name, Tone.Name),
              Cell(field.transform.toString, Tone.Type),
              Cell(schema.findColumnName(field.sourceId))
            )
          }
        )
      ,
      if order.isUnsorted then Section.text(Cell("SORT ORDER", Tone.Heading), Cell.dim("  unsorted"))
      else
        Grid(
          "SORT ORDER",
          s"order-id ${order.orderId}",
          List(left("TERM"), left("DIRECTION"), left("NULLS")),
          order.fields.asScala.toList.map { field =>
            val source = schema.findColumnName(field.sourceId)
            val term = if field.transform.isIdentity then source else s"${field.transform.toString}($source)"
            List(
              Cell(term, Tone.Name),
              Cell(field.direction.toString.toLowerCase),
              Cell(field.nullOrder.toString.toLowerCase)
            )
          }
        )
    )

    val properties = gridOr("none set")(
      "PROPERTIES",
      "",
      List(left("KEY"), Column("VALUE", shrink = Shrink.KeepStart)),
      description.properties.toList.sorted.map((key, value) => List(Cell(key, Tone.Name), Cell(value)))
    )

    List(
      Tab("Overview", List(overview, current)),
      Tab("Schema", schemaTab),
      Tab("Partitioning", partitioning),
      Tab("Properties", List(properties))
    )

  /** A field and, indented under it, the fields of a struct, list or map it holds. */
  private def fieldRows(field: Types.NestedField, depth: Int): List[List[Cell]] =
    val fieldType = field.`type`
    val row = List(
      Cell(field.fieldId.toString, Tone.Number),
      Cell("  " * depth + field.name, Tone.Name),
      Cell(if fieldType.isPrimitiveType then fieldType.toString else fieldType.typeId.toString.toLowerCase, Tone.Type),
      if field.isRequired then Cell("required") else Cell.dim("optional"),
      Cell.dim(Option(field.doc).getOrElse(""))
    )
    val nested = if fieldType.isNestedType then fieldType.asNestedType.fields.asScala.toList else Nil
    row :: nested.flatMap(fieldRows(_, depth + 1))

  private def specFields(description: TableDescription): String =
    description.spec.fields.asScala
      .map(field => s"${field.transform.toString}(${description.schema.findColumnName(field.sourceId)})")
      .mkString(", ")

  private def sortFields(description: TableDescription): String =
    description.sortOrder.fields.asScala
      .map { field =>
        val source = description.schema.findColumnName(field.sourceId)
        val term = if field.transform.isIdentity then source else s"${field.transform.toString}($source)"
        s"$term ${field.direction.toString.toLowerCase}"
      }
      .mkString(", ")

  // ---------------------------------------------------------------- history

  private def history(rows: List[SnapshotRow]): List[Tab] =
    val columns = List(
      left("SNAPSHOT ID"),
      // Ids differ at the end, so a narrowed parent keeps its last digits.
      Column("PARENT", shrink = Shrink.KeepEnd),
      left("COMMITTED"),
      left("OPERATION"),
      right("SEQ"),
      right("DATA FILES"),
      right("RECORDS"),
      left("DELETE FILES"),
      left("DELETES"),
      Column("ENGINE", shrink = Shrink.KeepStart),
      Column("REFS", shrink = Shrink.KeepStart)
    )
    val cells = rows.map { row =>
      List(
        Cell(row.id.toString),
        row.parentId.fold(Cell.Dash)(id => Cell.dim(id.toString)),
        Cell(Render.at(row.timestampMs)),
        operation(row.operation),
        Cell(row.sequenceNumber.toString, Tone.Number),
        text(Render.signed(Change(row.addedFiles, row.removedFiles)), Tone.Number),
        text(Render.signed(Change(row.addedRecords, row.removedRecords)), Tone.Number),
        deletes(Render.deleteFilesCell(row.deletes)),
        deletes(Render.deletesCell(row.deletes)),
        text(row.engine, Tone.Dim),
        Cell(row.refs.mkString(", "), Tone.Accent)
      )
    }
    single(
      gridOr("none — the table has never been written to")("SNAPSHOTS", s"${rows.size}, newest first", columns, cells)
    )

  private def deletes(value: String): Cell = if value == Render.dash then Cell.Dash else Cell(value, Tone.Bad)

  private def refs(rows: List[RefRow]): List[Tab] =
    val columns =
      List(
        left("NAME"),
        left("TYPE"),
        left("SNAPSHOT ID"),
        right("MIN SNAPSHOTS"),
        right("MAX SNAPSHOT AGE"),
        right("MAX REF AGE")
      )
    val cells = rows.map { row =>
      List(
        Cell(row.name, Tone.Accent),
        Cell.dim(row.kind.toString.toLowerCase),
        Cell(row.snapshotId.toString),
        // Unset means the table's history.expire.* property applies instead.
        row.minSnapshotsToKeep.fold(Cell.Dash)(n => Cell(n.toString, Tone.Number)),
        row.maxSnapshotAgeMs.fold(Cell.Dash)(ms => Cell(Render.duration(ms), Tone.Number)),
        row.maxRefAgeMs.fold(Cell.Dash)(ms => Cell(Render.duration(ms), Tone.Number))
      )
    }
    single(gridOr("none")("REFS", "", columns, cells))

  // ---------------------------------------------------------------- partitions

  private def partitions(files: TableFiles): List[Tab] =
    files.snapshotId match
      case None => single(Section.text(Cell.dim("no snapshot — the table has never been written to")))
      case Some(snapshot) =>
        val all = files.partitions
        val data = files.files.filter(_.content == Content.Data)
        val summary = Facts(
          "FILES",
          s"snapshot $snapshot",
          List(
            Fact("partitions", num(all.size)),
            Fact("data files", num(data.size)),
            Fact("records", num(data.map(_.recordCount).sum)),
            Fact("data size", Cell.bytes(data.map(_.fileSizeInBytes).sum)),
            Fact("delete files", deleteFiles(files.files.filter(_.content.isDelete))),
            Fact("deleted", deletedRows(files.files.filter(_.content.isDelete)))
          ) ::: files.specs.toList.sorted.map((id, fields) =>
            Fact(
              s"spec $id",
              Cell(fields, if files.files.exists(_.partition.specId == id) then Tone.Plain else Tone.Dim)
            )
          )
        )
        val largest = all.map(_.dataSizeInBytes).maxOption.getOrElse(0L)
        val evolved = files.isEvolved
        val columns = List(Column("PARTITION", shrink = Shrink.KeepStart)) :::
          (if evolved then List(right("SPEC")) else Nil) :::
          List(right("DATA FILES"), right("RECORDS"), right("SIZE"), left(""), left("DELETE FILES"), left("DELETED"))
        val rows = all.map { partition =>
          val values =
            if partition.key.isUnpartitioned then Cell.dim("unpartitioned")
            else Cell(partition.values.map(value => s"${value.field}=${value.value}").mkString("/"), Tone.Accent)
          List(values) :::
            (if evolved then List(Cell(partition.key.specId.toString, Tone.Number)) else Nil) :::
            List(
              num(partition.dataFiles),
              num(partition.recordCount),
              Cell.bytes(partition.dataSizeInBytes),
              Cell.bar(partition.dataSizeInBytes, largest),
              tagged(
                List(
                  "pos" -> partition.positionDeleteFiles,
                  "dv" -> partition.deletionVectors,
                  "eq" -> partition.equalityDeleteFiles
                )
              ),
              tagged(List("pos" -> partition.positionDeletes, "eq" -> partition.equalityDeletes))
            )
        }
        single(summary, gridOr("no live files")("PARTITIONS", "by spec, then by value", columns, rows))

  /** `3 pos, 1 eq` — kinds are never summed: an equality delete is a predicate, not a row. */
  private def tagged(counts: List[(String, Long)]): Cell =
    val parts = counts.collect { case (tag, n) if n > 0 => s"${Render.count(n)} $tag" }
    if parts.isEmpty then Cell.Dash else Cell(parts.mkString(", "), Tone.Bad)

  private def deleteFiles(files: Vector[FileRow]): Cell =
    tagged(
      List(Content.PositionDeletes, Content.DeletionVector, Content.EqualityDeletes).map(c =>
        c.tag -> files.count(_.content == c).toLong
      )
    )

  private def deletedRows(files: Vector[FileRow]): Cell =
    val positional = files.filter(f => f.content == Content.PositionDeletes || f.content == Content.DeletionVector)
    val equality = files.filter(_.content == Content.EqualityDeletes)
    tagged(List("pos" -> positional.map(_.recordCount).sum, "eq" -> equality.map(_.recordCount).sum))

  private def partition(files: TableFiles, key: PartitionKey): List[Tab] =
    val in = files.byPartition.getOrElse(key, Vector.empty)
    val summary = files.partitions.find(_.key == key)
    val values = in.headOption.fold(Nil)(_.partitionValues).map { value =>
      Fact(value.field, Cell(value.value, Tone.Accent), Cell.dim(s"  ${value.transform}(${value.source})"))
    }
    val facts = Facts(
      "PARTITION",
      "",
      Fact("spec", Cell(key.specId.toString, Tone.Number), Cell.dim(s"  ${files.specs.getOrElse(key.specId, "")}")) ::
        values :::
        summary.toList.flatMap { s =>
          List(
            Fact("data files", num(s.dataFiles)),
            Fact("records", num(s.recordCount)),
            Fact("data size", Cell.bytes(s.dataSizeInBytes)),
            Fact("delete files", deleteFiles(in.filter(_.content.isDelete))),
            Fact("deleted", deletedRows(in.filter(_.content.isDelete)))
          )
        }
    )
    val largest = in.map(_.fileSizeInBytes).maxOption.getOrElse(0L)
    val columns = List(
      Column("FILE", shrink = Shrink.KeepEnd),
      left("CONTENT"),
      left("FORMAT"),
      right("RECORDS"),
      right("SIZE"),
      left(""),
      right("DELETES"),
      right("APPLIES TO")
    )
    val rows = in.toList.map { file =>
      List(
        Cell(file.name, if file.content.isDelete then Tone.Bad else Tone.Plain),
        content(file.content),
        Cell.dim(file.format),
        num(file.recordCount),
        Cell.bytes(file.fileSizeInBytes),
        Cell.bar(file.fileSizeInBytes, largest),
        if file.content.isDelete then Cell("")
        else files.deletesOf.get(file.path).fold(Cell.Dash)(d => Cell(d.size.toString, Tone.Bad)),
        if !file.content.isDelete then Cell("")
        else files.appliesTo.get(file.path).fold(Cell("0", Tone.Warn))(d => Cell(d.size.toString, Tone.Number))
      )
    }
    single(facts, gridOr("no live files")("FILES", "data files first", columns, rows))

  // ---------------------------------------------------------------- one file

  private def file(files: TableFiles, path: String, footer: Option[Loadable[ParquetFooter]]): List[Tab] =
    files.byPath.get(path) match
      case None => single(Section.text(Cell("no longer a live file of the current snapshot", Tone.Warn)))
      case Some(row) =>
        // The Parquet tabs are there from the start, so the tab bar does not jump when the footer
        // arrives; until then they say it is on its way, or why it never came.
        val parquet = footer.map {
          case Loadable.Loaded(footer) => parquetTabs(footer, row)
          case pending => ParquetTabs.map(name => Tab(name, answered(pending)(_ => Nil).head.sections))
        }
        List(Tab("File", fileFacts(row)), Tab("Columns", List(columnMetrics(row))), linked(files, row)) :::
          parquet.getOrElse(Nil)

  private def fileFacts(row: FileRow): List[Section] =
    val partitionText =
      if row.partition.isUnpartitioned then Cell.dim("unpartitioned")
      else Cell(row.partitionValues.map(v => s"${v.field}=${v.value}").mkString("/"), Tone.Accent)
    val identity = List(
      Fact("path", Cell(row.path, Tone.Path)),
      Fact("content", content(row.content)),
      Fact("format", Cell(row.format)),
      Fact("partition", partitionText, Cell.dim(s"  spec ${row.partition.specId}")),
      Fact("records", num(row.recordCount)),
      // Exact bytes beside the rounded size, once rounding has hidden them.
      Fact(
        "size",
        Cell.bytes(row.fileSizeInBytes) :: (if row.fileSizeInBytes < 1024 then Nil
                                            else List(Cell.dim(s"  ${Render.count(row.fileSizeInBytes)} B")))*
      )
    )
    val lineage = List(
      Fact("data sequence", opt(row.dataSequenceNumber)),
      Fact("file sequence", opt(row.fileSequenceNumber))
    ) ::: row.firstRowId.map(id => Fact("first-row-id", num(id))).toList
    // Order id 0 is reserved for "unsorted" by the spec, so it is said rather than left as a bare 0.
    val layout = row.sortOrderId.map { id =>
      Fact("sort order", Cell(id.toString, Tone.Number) :: (if id == 0 then List(Cell.dim("  unsorted")) else Nil))
    }.toList :::
      (if row.splitOffsets.isEmpty then Nil
       else List(Fact("split offsets", Cell(row.splitOffsets.map(Render.count).mkString(", "), Tone.Number)))) :::
      (if row.encrypted then List(Fact("encryption", Cell("key metadata set", Tone.Warn))) else Nil)
    val names = row.columns.map(c => c.fieldId -> c.name).toMap
    val delete =
      (if row.equalityIds.isEmpty then Nil
       else
         List(
           Fact(
             "equality ids",
             Cell(row.equalityIds.map(id => names.get(id).fold(s"#$id")(n => s"$n ($id)")).mkString(", "))
           )
         )
      ) :::
        row.referencedDataFile.map(path => Fact("referenced file", Cell(path, Tone.Path))).toList :::
        row.contentOffset.map(offset => Fact("content offset", num(offset))).toList :::
        row.contentSizeInBytes.map(size => Fact("content size", Cell.bytes(size))).toList
    List(
      Some(Facts("FILE", "", identity ::: layout)),
      Some(Facts("SEQUENCE", "", lineage)),
      Option.when(delete.nonEmpty)(Facts("DELETES", "", delete))
    ).flatten

  private def columnMetrics(row: FileRow): Section =
    val columns = List(
      right("ID"),
      left("COLUMN"),
      left("TYPE"),
      right("SIZE"),
      right("VALUES"),
      right("NULLS"),
      right("NaN"),
      Column("LOWER", shrink = Shrink.KeepStart),
      Column("UPPER", shrink = Shrink.KeepStart)
    )
    val rows = row.columns.map { metrics =>
      List(
        Cell(metrics.fieldId.toString, Tone.Number),
        if metrics.dropped then Cell.dim(s"${metrics.name} (dropped)") else Cell(metrics.name, Tone.Name),
        Cell(metrics.typeName, Tone.Type),
        metrics.columnSize.fold(Cell.Dash)(Cell.bytes),
        opt(metrics.valueCount),
        opt(metrics.nullValueCount),
        opt(metrics.nanValueCount),
        text(metrics.lowerBound),
        text(metrics.upperBound)
      )
    }
    gridOr("none — the table's metrics mode is none")("COLUMN METRICS", "as the manifest records them", columns, rows)

  /** For a data file, the delete files merged into it on read; for a delete file, the reverse. */
  private def linked(files: TableFiles, row: FileRow): Tab =
    val columns = List(left("CONTENT"), right("RECORDS"), right("SIZE"), Column("FILE", shrink = Shrink.KeepEnd))
    def rows(paths: List[String]) = paths.flatMap(files.byPath.get).map { other =>
      List(content(other.content), num(other.recordCount), Cell.bytes(other.fileSizeInBytes), Cell(other.name))
    }
    if row.content.isDelete then
      val targets = files.appliesTo.getOrElse(row.path, Nil)
      val empty = Section.text(Cell("DATA FILES", Tone.Heading), Cell("  applies to no live data file", Tone.Warn))
      Tab(
        "Applies to",
        List(if targets.isEmpty then empty else Grid("DATA FILES", "this file deletes from", columns, rows(targets)))
      )
    else
      Tab(
        "Deletes",
        List(
          gridOr("none apply to this file")(
            "DELETE FILES",
            "merged into this file on read",
            columns,
            rows(files.deletesOf.getOrElse(row.path, Nil))
          )
        )
      )

  // ---------------------------------------------------------------- Parquet

  private val ParquetTabs = List("Row groups", "Footer")

  private def parquetTabs(footer: ParquetFooter, row: FileRow): List[Tab] =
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
    val names = row.columns.map(c => c.fieldId -> c.name).toMap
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
      List(left("COLUMN"), right("FIELD ID"), left("ICEBERG"), left("PHYSICAL"), left("LOGICAL"), left("REPETITION")),
      footer.columns.map { column =>
        val current = column.fieldId.flatMap(names.get)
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
    ParquetTabs.zip(List(List(groups), List(facts, schema, keyValues))).map(Tab(_, _))

  private def rowGroup(footer: ParquetFooter, ordinal: Int): List[Tab] =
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

  private def columnChunk(footer: ParquetFooter, ordinal: Int, path: String, row: Option[FileRow]): List[Tab] =
    val chunk = footer.rowGroups.lift(ordinal).flatMap(_.columns.find(_.path == path))
    val column = footer.columns.find(_.path == path)
    chunk match
      case None => single(Section.text(Cell(s"no column $path in row group $ordinal", Tone.Warn)))
      case Some(chunk) =>
        val iceberg = for
          id <- column.flatMap(_.fieldId)
          metrics <- row.flatMap(_.columns.find(_.fieldId == id))
        yield metrics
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
                iceberg.map(m => Cell.dim(s"  ${m.name}, ${m.typeName}")).toList*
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
