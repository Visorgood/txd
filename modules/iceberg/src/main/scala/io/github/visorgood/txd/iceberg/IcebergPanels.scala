// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Panels.{Shown, bars, gridOr, left, num, opt, right, single, text}
import io.github.visorgood.txd.Section.{Facts, Grid}
import org.apache.iceberg.DataOperations

import java.util.Locale

/** What each Iceberg node's panel holds: the domain values, arranged as tabs, sections and cells.
  *
  * Iceberg's vocabulary throughout – the headings and labels are the names of fields in its
  * metadata and of columns in its metadata tables – and no judgement: a bar shows how big
  * something is next to its neighbours, never whether that is too big. Thresholds belong to
  * `diagnose`, and come from the table's own properties.
  */
object IcebergPanels:

  /** Coloured by what the commit did: appends add, deletes remove, overwrites do both. */
  private[iceberg] def operation(name: String): Cell = Cell(
    name,
    // Iceberg's own names for them; an operation is a string in the spec, and an engine may write
    // one of its own.
    name match
      case DataOperations.APPEND => Tone.Good
      case DataOperations.DELETE => Tone.Bad
      case DataOperations.OVERWRITE => Tone.Warn
      case _ => Tone.Accent
  )

  /** A file by its name alone: the table's location is its root, the content and the partition
    * say where under it, and a full path in every row would push the rest off the pane.
    */
  private[iceberg] def name(path: String): String = path.substring(path.lastIndexOf('/') + 1)

  private[iceberg] def content(value: Content): Cell =
    Cell(value.label, if value.isDelete then Tone.Bad else Tone.Plain)

  // ---------------------------------------------------------------- table

  def table(description: TableDescription): List[Tab] =
    val layout = description.layout
    val spec = description.spec
    val order = description.sortOrder
    val schema = description.schema
    val overview = Facts(
      "TABLE",
      "",
      List(
        Fact("format version", Cell(layout.formatVersion.toString, Tone.Number)),
        Fact("location", Cell(layout.location, Tone.Path))
      ) ::: layout.metadataFile.map { path =>
        Fact(
          "metadata file",
          Cell(name(path), Tone.Path) ::
            layout.newerMetadata.map(newer => Cell(s"  opened as named – ${name(newer)} is newer", Tone.Warn)).toList*
        )
      }.toList ::: List(
        Fact("uuid", Cell.dim(layout.uuid)),
        Fact("last updated", Cell(Render.at(layout.lastUpdatedMs))),
        Fact("partitioned by", if spec.isUnpartitioned then Cell.dim("unpartitioned") else Cell(spec.text)),
        Fact("sorted by", if order.isUnsorted then Cell.dim("unsorted") else Cell(order.text)),
        Fact("snapshots", num(layout.snapshotCount)),
        Fact("refs", if layout.refs.isEmpty then Cell.dim("none") else Cell(layout.refs.mkString(", "), Tone.Accent))
      ) ::: layout.lastSequenceNumber.map(n => Fact("last sequence number", num(n))).toList
        ::: layout.nextRowId.map(id => Fact("next-row-id", num(id))).toList
        ::: (if layout.encryptionKeys.isEmpty then Nil
             else
               List(
                 Fact(
                   "encryption keys",
                   Cell(
                     layout.encryptionKeys
                       .map(key => key.encryptedBy.fold(key.keyId)(by => s"${key.keyId} (wrapped by $by)"))
                       .mkString(", "),
                     Tone.Warn
                   )
                 )
               ))
    )
    val current = layout.current match
      case None =>
        Section.titled("CURRENT SNAPSHOT", "none – the table has never been written to")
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

    val identifiers = schema.identifierFields
    // v3 defaults: the value a file written before the column existed reads as, and the value a
    // writer fills in when given none. Shown only for a schema that has any.
    val defaults = schema.hasDefaults
    val schemaTab = List(
      Grid(
        "SCHEMA",
        s"schema-id ${schema.id}, last column id ${layout.lastColumnId}" +
          (if identifiers.isEmpty then "" else s", identifier ${identifiers.mkString(", ")}"),
        List(right("ID"), left("NAME"), left("TYPE"), left("NULLABILITY")) :::
          (if defaults then List(left("INITIAL DEFAULT"), left("WRITE DEFAULT")) else Nil) :::
          List(Column("DOC", shrink = Shrink.KeepStart)),
        schema.fields.flatMap(fieldRows(_, 0, defaults))
      )
    )
    // The id the next partition field will get, less one: it never goes back, so a field dropped
    // and added again gets a new one. Ids start at 1000, so 999 means none was ever assigned.
    val lastPartitionId = Option.when(layout.lastPartitionId >= 1000)(s", last partition id ${layout.lastPartitionId}")

    val partitioning = List(
      if spec.isUnpartitioned then Section.titled("PARTITION SPEC", "unpartitioned" + lastPartitionId.getOrElse(""))
      else
        Grid(
          "PARTITION SPEC",
          s"spec-id ${spec.id}" + lastPartitionId.getOrElse(""),
          List(right("FIELD ID"), left("NAME"), left("TRANSFORM"), left("SOURCE")),
          spec.fields.map { field =>
            List(
              Cell(field.fieldId.toString, Tone.Number),
              Cell(field.name, Tone.Name),
              Cell(field.transform, Tone.Type),
              Cell(field.source)
            )
          }
        )
      ,
      if order.isUnsorted then Section.titled("SORT ORDER", "unsorted")
      else
        Grid(
          "SORT ORDER",
          s"order-id ${order.id}",
          List(left("TERM"), left("DIRECTION"), left("NULLS")),
          order.fields.map(field =>
            List(Cell(field.term, Tone.Name), Cell(field.direction.label), Cell(field.nulls.label))
          )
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
      Tab("Partitioning & Sorting", partitioning),
      Tab("Properties", List(properties))
    )

  /** A field and, indented under it, the fields of a struct, list or map it holds. */
  private def fieldRows(field: SchemaField, depth: Int, defaults: Boolean): List[List[Cell]] =
    def default(value: Option[String]) = value.fold(Cell.Dash)(Cell(_))
    val row = List(
      Cell(field.id.toString, Tone.Number),
      Cell("  " * depth + field.name, Tone.Name),
      Cell(field.typeName, Tone.Type),
      if field.required then Cell("required") else Cell.dim("optional")
    ) ::: (if defaults then List(default(field.initialDefault), default(field.writeDefault)) else Nil) :::
      List(Cell.dim(field.doc.getOrElse("")))
    row :: field.children.flatMap(fieldRows(_, depth + 1, defaults))

  // ---------------------------------------------------------------- history

  def history(rows: List[SnapshotRow]): List[Tab] =
    val columns = List(
      left("SNAPSHOT ID"),
      // An id is never cut: a parent that is not the row below is how a rollback or a branch shows.
      left("PARENT"),
      left("COMMITTED"),
      left("OPERATION"),
      // Before the counts: a pane too narrow for the whole row clips at the right, and which
      // snapshot a branch or tag points at matters more than its engine.
      Column("REFS", shrink = Shrink.KeepStart),
      right("SEQ"),
      right("DATA FILES"),
      right("RECORDS"),
      Column("DELETE FILES", shrink = Shrink.KeepStart),
      Column("DELETES", shrink = Shrink.KeepStart),
      Column("ENGINE", shrink = Shrink.KeepStart)
    )
    val cells = rows.map { row =>
      List(
        Cell(row.id.toString),
        row.parentId.fold(Cell.Dash)(id => Cell.dim(id.toString)),
        Cell(Render.at(row.timestampMs)),
        operation(row.operation),
        Cell(row.refs.mkString(", "), Tone.Accent),
        Cell(row.sequenceNumber.toString, Tone.Number),
        text(signed(Change(row.addedFiles, row.removedFiles)), Tone.Number),
        text(signed(Change(row.addedRecords, row.removedRecords)), Tone.Number),
        text(deleteFilesChange(row.deletes), Tone.Bad),
        text(deletesChange(row.deletes), Tone.Bad),
        text(row.engine, Tone.Dim)
      )
    }
    single(
      gridOr("none – the table has never been written to")("SNAPSHOTS", s"${rows.size}, newest first", columns, cells)
    )

  /** A commit's change to a counter: `+3`, `+8 -8`, or nothing at all. */
  private[iceberg] def signed(change: Change): Option[String] =
    val parts = List(
      change.added.filter(_ > 0).map(value => s"+${Render.count(value)}"),
      change.removed.filter(_ > 0).map(value => s"-${Render.count(value)}")
    ).flatten
    Option.when(parts.nonEmpty)(parts.mkString(" "))

  /** Several counters in one cell, each tagged with its kind: `+1 dv`, `+2 pos, -2 eq`.
    *
    * The tags are the abbreviations Iceberg's own summary keys and docs use, not new words.
    */
  private def byKind(changes: List[(String, Change)]): Option[String] =
    val parts = changes.flatMap((kind, change) => signed(change).map(value => s"$value $kind"))
    Option.when(parts.nonEmpty)(parts.mkString(", "))

  /** Delete files by kind. A writer that sets only the all-kinds key still gets its count shown,
    * untagged, rather than a dash that would claim the commit added none.
    */
  private[iceberg] def deleteFilesChange(deletes: DeleteChanges): Option[String] =
    byKind(
      List(
        "dv" -> deletes.deletionVectors,
        "pos" -> deletes.positionDeleteFiles,
        "eq" -> deletes.equalityDeleteFiles
      )
    ).orElse(signed(deletes.deleteFiles))

  /** Deleted rows for `pos`, delete keys for `eq` – which is why they are never summed: one key
    * can delete any number of rows, and which is not known without a scan.
    */
  private[iceberg] def deletesChange(deletes: DeleteChanges): Option[String] =
    byKind(List("pos" -> deletes.positionDeletes, "eq keys" -> deletes.equalityDeletes))

  def refs(rows: List[RefRow]): List[Tab] =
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
        Cell.dim(row.kind.label),
        Cell(row.snapshotId.toString),
        // Unset means the table's history.expire.* property applies instead.
        row.minSnapshotsToKeep.fold(Cell.Dash)(n => Cell(n.toString, Tone.Number)),
        row.maxSnapshotAgeMs.fold(Cell.Dash)(ms => Cell(Render.duration(ms), Tone.Number)),
        row.maxRefAgeMs.fold(Cell.Dash)(ms => Cell(Render.duration(ms), Tone.Number))
      )
    }
    single(gridOr("none")("REFS", "", columns, cells))

  // ---------------------------------------------------------------- partitions

  def partitions(index: PartitionIndex): List[Tab] =
    index.snapshotId match
      case None => single(Section.text(Cell.dim("no snapshot – the table has never been written to")))
      case Some(snapshot) =>
        val all = index.partitions
        val total = index.total
        val summary = Facts(
          "FILES",
          s"snapshot $snapshot",
          List(
            Fact("partitions", num(all.size)),
            Fact("data files", num(total.dataFiles)),
            Fact("records", num(total.recordCount)),
            Fact("data size", Cell.bytes(total.dataSizeInBytes)),
            Fact("delete files", deleteFiles(total.totals)),
            Fact("deleted", deletedRows(total.totals))
          ) ::: index.specs.toList.sorted.map((id, fields) =>
            Fact(s"spec $id", Cell(fields, if all.exists(_.key.specId == id) then Tone.Plain else Tone.Dim))
          )
        )
        if index.isEvolved then single(summary, specsGrid(index))
        else
          single(
            summary :: index.specsWithFiles.headOption.toList.map(spec =>
              groupsGrid(index, PartitionPrefix(spec, Vector.empty))
            )*
          )

  /** A spec's partitions, or those that share their first values: the values fixed so far, their
    * sums, and the next field's values below.
    */
  def level(index: PartitionIndex, prefix: PartitionPrefix): List[Tab] =
    val (partitions, totals) = index.within(prefix)
    val fixed = (1 to prefix.values.size).toList.flatMap { n =>
      index.groupAt.get(PartitionPrefix(prefix.specId, prefix.values.take(n))).map { group =>
        val value = group.value
        Fact(value.field, Cell(value.value, Tone.Accent), Cell.dim(s"  ${value.transform}(${value.source})"))
      }
    }
    val unpartitioned = index.partitions.find(p => p.key.specId == prefix.specId && p.key.isUnpartitioned)
    val sum = unpartitioned.fold(totals)(_.totals)
    val facts = Facts(
      "PARTITIONS",
      "",
      Fact(
        "spec",
        Cell(prefix.specId.toString, Tone.Number),
        Cell.dim(s"  ${index.specs.getOrElse(prefix.specId, "")}")
      ) :: fixed ::: List(
        Fact("partitions", num(unpartitioned.fold(partitions)(_ => 1))),
        Fact("data files", num(sum.dataFiles)),
        Fact("records", num(sum.recordCount)),
        Fact("data size", Cell.bytes(sum.dataSizeInBytes)),
        Fact("delete files", deleteFiles(sum)),
        Fact("deleted", deletedRows(sum))
      )
    )
    single(facts, groupsGrid(index, prefix))

  /** The specs with live files, each a row: once files are under two. */
  private def specsGrid(index: PartitionIndex): Section =
    val rows = index.specsWithFiles.toList.map { spec =>
      val prefix = PartitionPrefix(spec, Vector.empty)
      val unpartitioned = index.partitions.find(p => p.key.specId == spec && p.key.isUnpartitioned)
      val (partitions, totals) = unpartitioned.fold(index.within(prefix))(p => (1, p.totals))
      (List(Cell(s"spec $spec", Tone.Accent)), Some(partitions), totals)
    }
    sumsGrid("SPECS", "by id, each with its partitions", List(left("SPEC")), rows)

  /** The groups below a prefix – or an unpartitioned spec's one partition – each a row. */
  private def groupsGrid(index: PartitionIndex, prefix: PartitionPrefix): Section =
    index.levels.get(prefix) match
      case Some(groups) =>
        val field = groups.head.value.field
        val leaves = groups.forall(_.key.isDefined)
        val rows = groups.take(Shown).toList.map { group =>
          (List(Cell(group.value.value, Tone.Accent)), Option.unless(leaves)(group.partitions), group.totals)
        }
        sumsGrid(
          "PARTITIONS",
          shown(groups.size, if leaves then s"by $field" else s"by $field, each with the partitions below it"),
          List(Column(field.toUpperCase(Locale.ROOT), shrink = Shrink.KeepStart)),
          rows
        )
      case None =>
        val rows = index.partitions.toList
          .filter(p => p.key.specId == prefix.specId && p.key.isUnpartitioned)
          .map(p => (List(Cell.dim("unpartitioned")), None, p.totals))
        sumsGrid("PARTITIONS", "", List(left("PARTITION")), rows)

  /** Rows of what some partitions add up to, after the cells that name them. */
  private def sumsGrid(
      title: String,
      note: String,
      naming: List[Column],
      rows: List[(List[Cell], Option[Int], PartitionTotals)]
  ): Section =
    val largest = rows.map(_._3.dataSizeInBytes).maxOption.getOrElse(0L)
    val counted = rows.exists(_._2.isDefined)
    val columns = naming ::: (if counted then List(right("PARTITIONS")) else Nil) :::
      List(right("DATA FILES"), right("RECORDS"), right("SIZE"), bars, left("DELETE FILES"), left("DELETED"))
    val cells = rows.map { (names, partitions, sum) =>
      names ::: (if counted then List(partitions.fold(Cell.Dash)(n => num(n))) else Nil) :::
        List(
          num(sum.dataFiles),
          num(sum.recordCount),
          Cell.bytes(sum.dataSizeInBytes),
          Cell.bar(sum.dataSizeInBytes, largest),
          deleteFiles(sum),
          deletedRows(sum)
        )
    }
    gridOr("no live files")(title, note, columns, cells)

  /** A grid the tree lists in full, cut at [[Panels.Shown]] rows. */
  private def shown(total: Int, order: String): String =
    if total <= Shown then order else s"${Panels.shown(total, order)} – the tree lists every one"

  /** `3 pos, 1 eq` – kinds are never summed: an equality delete is a predicate, not a row. */
  private def tagged(counts: List[(String, Long)]): Cell =
    val parts = counts.collect { case (tag, n) if n > 0 => s"${Render.count(n)} $tag" }
    if parts.isEmpty then Cell.Dash else Cell(parts.mkString(", "), Tone.Bad)

  private def deleteFiles(sum: PartitionTotals): Cell =
    tagged(
      List(
        Content.PositionDeletes.tag -> sum.positionDeleteFiles.toLong,
        Content.DeletionVector.tag -> sum.deletionVectors.toLong,
        Content.EqualityDeletes.tag -> sum.equalityDeleteFiles.toLong
      )
    )

  /** Rows for position deletes; for equality deletes, keys – a key deletes every row that matches it. */
  private def deletedRows(sum: PartitionTotals): Cell =
    tagged(
      List(
        "pos" -> sum.positionDeletes,
        (if sum.equalityDeletes == 1 then "eq key" else "eq keys") -> sum.equalityDeletes
      )
    )

  /** The partition's sums at once, from the index; its files once they are read. */
  def partition(index: PartitionIndex, key: PartitionKey, files: Option[Loadable[PartitionFiles]]): List[Tab] =
    val summary = index.byKey.get(key)
    val values = summary.fold(Nil)(_.values).map { value =>
      Fact(value.field, Cell(value.value, Tone.Accent), Cell.dim(s"  ${value.transform}(${value.source})"))
    }
    val facts = Facts(
      "PARTITION",
      "",
      Fact("spec", Cell(key.specId.toString, Tone.Number), Cell.dim(s"  ${index.specs.getOrElse(key.specId, "")}")) ::
        values :::
        summary.toList.flatMap { s =>
          List(
            Fact("data files", num(s.dataFiles)),
            Fact("records", num(s.recordCount)),
            Fact("data size", Cell.bytes(s.dataSizeInBytes)),
            Fact("delete files", deleteFiles(s.totals)),
            Fact("deleted", deletedRows(s.totals))
          )
        }
    )
    files match
      case Some(Loadable.Loaded(listed)) => single(facts, filesGrid(index, listed))
      case pending =>
        val waiting = Panels.pending(pending).collect { case Section.Text(lines) => lines }.flatten
        single(facts, Section.Text(List(Cell("FILES", Tone.Heading)) :: waiting))

  private def filesGrid(index: PartitionIndex, listed: PartitionFiles): Section =
    val in = listed.files
    val first = in.take(Shown)
    val largest = first.map(_.size).maxOption.getOrElse(0L)
    val columns = List(
      Column("FILE", shrink = Shrink.Middle),
      left("CONTENT"),
      Column("FORMAT", optional = true),
      right("RECORDS"),
      right("SIZE"),
      bars,
      right("DELETES"),
      right("APPLIES TO")
    )
    val rows = first.toList.map { file =>
      List(
        Cell(file.name, if file.content.isDelete then Tone.Bad else Tone.Plain),
        content(file.content),
        Cell.dim(file.format),
        num(file.recordCount),
        Cell.bytes(file.size),
        Cell.bar(file.size, largest),
        if file.content.isDelete then Cell("")
        else index.deletesOf.get(file.path).fold(Cell.Dash)(d => Cell(d.size.toString, Tone.Bad)),
        if !file.content.isDelete then Cell("")
        else index.appliesTo.get(file.ref).fold(Cell("0", Tone.Warn))(d => Cell(d.size.toString, Tone.Number))
      )
    }
    gridOr("no live files")("FILES", shown(in.size, "data files first"), columns, rows)

  // ---------------------------------------------------------------- one file

  /** Iceberg's three tabs for a file, then the ones its format adds – `formatTabs`. Its column
    * metrics are read apart from it, so its Columns tab waits for them.
    */
  def file(
      index: PartitionIndex,
      partition: PartitionFiles,
      row: FileRow,
      metrics: Option[Loadable[List[ColumnMetrics]]],
      formatTabs: List[Tab]
  ): List[Tab] =
    val columns = metrics match
      case Some(Loadable.Loaded(read)) => List(columnMetrics(read))
      case pending => Panels.pending(pending)
    List(Tab("File", fileFacts(row)), Tab("Columns", columns), linked(index, partition, row)) ::: formatTabs

  private def fileFacts(row: FileRow): List[Section] =
    val partitionText =
      if row.partition.isUnpartitioned then Cell.dim("unpartitioned")
      else Cell(row.partitionValues.map(v => s"${v.field}=${v.value}").mkString("/"), Tone.Accent)
    val identity = List(
      Fact("name", Cell(row.name, Tone.Path)),
      Fact("content", content(row.content)),
      Fact("format", Cell(row.format)),
      Fact("partition", partitionText, Cell.dim(s"  spec ${row.partition.specId}")),
      Fact("records", num(row.recordCount)),
      // Exact bytes beside the rounded size, once rounding has hidden them.
      Fact(
        // A deletion vector's own size is its content size, below: this is its Puffin file's.
        if row.content == Content.DeletionVector then "puffin size" else "size",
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
        row.referencedDataFile.map(path => Fact("referenced file", Cell(name(path), Tone.Path))).toList :::
        row.contentOffset.map(offset => Fact("content offset", num(offset))).toList :::
        row.contentSizeInBytes.map(size => Fact("content size", Cell.bytes(size))).toList
    List(
      Some(Facts("FILE", "", identity ::: layout)),
      Some(Facts("SEQUENCE", "", lineage)),
      Option.when(delete.nonEmpty)(Facts("DELETES", "", delete))
    ).flatten

  private def columnMetrics(metrics: List[ColumnMetrics]): Section =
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
    val rows = metrics.map { metrics =>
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
    gridOr("none – the table's metrics mode is none")("COLUMN METRICS", "as the manifest records them", columns, rows)

  /** For a data file, the delete files merged into it on read; for a delete file, the reverse.
    *
    * The pairs are the index's; the details are the partition's files. A file in another
    * partition – an equality delete written unpartitioned applies everywhere – is named only.
    */
  private def linked(index: PartitionIndex, partition: PartitionFiles, row: FileRow): Tab =
    val columns = List(left("CONTENT"), right("RECORDS"), right("SIZE"), Column("FILE", shrink = Shrink.Middle))
    def rows(refs: List[String]) = refs.map { ref =>
      partition.byRef.get(ref) match
        case Some(other) =>
          List(content(other.content), num(other.recordCount), Cell.bytes(other.size), Cell(other.name))
        case None => List(Cell.Dash, Cell.Dash, Cell.Dash, Cell(name(ref.replaceFirst("#[0-9]+$", ""))))
    }
    if row.content.isDelete then
      val targets = index.appliesTo.getOrElse(row.ref, Nil)
      val empty = Section.titled("DATA FILES", "applies to no live data file", Tone.Warn)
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
            rows(index.deletesOf.getOrElse(row.path, Nil))
          )
        )
      )
