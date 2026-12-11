// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.Render
import io.github.visorgood.txd.Render.{at, bytes, columns, count, dash, duration, indent, sections}
import org.apache.iceberg.{PartitionSpec, Schema, SortOrder}

import scala.jdk.CollectionConverters.*

/** How Iceberg's values are printed by the CLI: `describe`, `snapshots`, `refs`.
  *
  * Instances of the core's `Render`, brought into scope with `import IcebergRender.given`.
  */
object IcebergRender:

  /** A commit's change to a counter: `+3`, `+8 -8`, or nothing at all. */
  private def delta(added: Option[Long], removed: Option[Long]): String =
    signed(Change(added, removed)).getOrElse(dash)

  private[txd] def signed(change: Change): Option[String] =
    val parts = List(
      change.added.filter(_ > 0).map(value => s"+${count(value)}"),
      change.removed.filter(_ > 0).map(value => s"-${count(value)}")
    ).flatten
    Option.when(parts.nonEmpty)(parts.mkString(" "))

  /** Several counters in one cell, each tagged with its kind: `+1 dv`, `+2 pos, -2 eq`.
    *
    * The tags are the abbreviations Iceberg's own summary keys and docs use, not new words.
    */
  private def byKind(changes: List[(String, Change)]): Option[String] =
    val parts = changes.flatMap((kind, change) => signed(change).map(value => s"$value $kind"))
    Option.when(parts.nonEmpty)(parts.mkString(", "))

  given refListing: Render[List[RefRow]] = new Render[List[RefRow]]:
    def lines(rows: List[RefRow]): List[String] =
      if rows.isEmpty then List("no refs")
      else
        val header =
          List("NAME", "TYPE", "SNAPSHOT ID", "MIN SNAPSHOTS", "MAX SNAPSHOT AGE", "MAX REF AGE")
        val body = rows.map { row =>
          List(
            row.name,
            row.kind.toString.toLowerCase,
            row.snapshotId.toString,
            // Unset means the table's history.expire.* property applies instead; showing the
            // resolved value here would hide which of the two a reader is looking at.
            row.minSnapshotsToKeep.fold(dash)(_.toString),
            row.maxSnapshotAgeMs.fold(dash)(duration),
            row.maxRefAgeMs.fold(dash)(duration)
          )
        }
        columns(header :: body)

  /** Reads as a timeline: newest first, one row per commit, header included. */
  given snapshotHistory: Render[List[SnapshotRow]] = new Render[List[SnapshotRow]]:
    def lines(rows: List[SnapshotRow]): List[String] =
      if rows.isEmpty then List("no snapshots — the table has never been written to")
      else
        val header = List(
          "SNAPSHOT ID",
          "PARENT",
          "COMMITTED",
          "OPERATION",
          "SEQ",
          "DATA FILES",
          "RECORDS",
          "DELETE FILES",
          "DELETES",
          "ENGINE",
          "REFS"
        )
        val body = rows.map { row =>
          List(
            row.id.toString,
            row.parentId.fold(dash)(_.toString),
            at(row.timestampMs),
            row.operation,
            row.sequenceNumber.toString,
            delta(row.addedFiles, row.removedFiles),
            delta(row.addedRecords, row.removedRecords),
            deleteFilesCell(row.deletes),
            deletesCell(row.deletes),
            row.engine.getOrElse(dash),
            if row.refs.isEmpty then "" else row.refs.mkString(", ")
          )
        }
        columns(header :: body)

  /** Delete files by kind. A writer that sets only the all-kinds key still gets its count shown,
    * untagged, rather than a dash that would claim the commit added none.
    */
  private[txd] def deleteFilesCell(deletes: DeleteChanges): String =
    byKind(
      List(
        "dv" -> deletes.deletionVectors,
        "pos" -> deletes.positionDeleteFiles,
        "eq" -> deletes.equalityDeleteFiles
      )
    ).orElse(signed(deletes.deleteFiles)).getOrElse(dash)

  /** Deleted rows for `pos`, delete predicates for `eq` — which is why they are never summed. */
  private[txd] def deletesCell(deletes: DeleteChanges): String =
    byKind(List("pos" -> deletes.positionDeletes, "eq" -> deletes.equalityDeletes)).getOrElse(dash)

  given tableLayout: Render[TableLayout] = new Render[TableLayout]:
    def lines(layout: TableLayout): List[String] =
      val storage = "STORAGE" :: indent(
        columns(
          List(
            List("format version", layout.formatVersion.toString),
            List("location", layout.location),
            List("uuid", layout.uuid),
            List("last updated", at(layout.lastUpdatedMs)),
            List("snapshots", layout.snapshotCount.toString),
            List("refs", if layout.refs.isEmpty then "none" else layout.refs.mkString(", "))
          ) ::: layout.nextRowId.map(id => List("next-row-id", count(id))).toList
        )
      )
      val snapshot = layout.current match
        case None =>
          List("SNAPSHOT  none — the table has never been written to")
        case Some(current) =>
          def row(label: String, value: Option[String]) = value.map(List(label, _)).toList
          "SNAPSHOT" :: indent(
            columns(
              List(
                // A snapshot id is too long to sit in a heading the way a schema id does.
                List("current-snapshot-id", current.id.toString),
                List("committed", at(current.timestampMs)),
                List("operation", current.operation)
              ) ::: row("data files", current.dataFiles.map(count))
                ::: row("delete files", current.deleteFiles.map(count))
                ::: row("records", current.records.map(count))
                // Right under records, because under merge-on-read they are part of that count.
                ::: row("position deletes", current.positionDeletes.map(count))
                ::: row("equality deletes", current.equalityDeletes.map(count))
                ::: row("total size", current.sizeInBytes.map(bytes))
            )
          )
      sections(List(storage, snapshot))

  given tableDescription: Render[TableDescription] = new Render[TableDescription]:
    def lines(description: TableDescription): List[String] =
      sections(
        List(
          List(description.name),
          schemaLines(description.schema),
          specLines(description.spec, description.schema),
          sortOrderLines(description.sortOrder, description.schema),
          propertyLines(description.properties),
          Render[TableLayout].lines(description.layout)
        )
      )

  // -- table description sections --------------------------------------------

  private def schemaLines(schema: Schema): List[String] =
    // Top-level fields only. A struct, list or map column prints its full type string; laying
    // nested fields out properly is its own problem and is not solved here.
    val fields = schema.columns.asScala.toList.map { field =>
      List(
        field.fieldId.toString,
        field.name,
        field.`type`.toString,
        if field.isRequired then "required" else "optional",
        Option(field.doc).getOrElse("")
      )
    }
    val identifiers = schema.identifierFieldNames.asScala.toList.sorted
    val identifierLine =
      if identifiers.isEmpty then Nil else List(s"identifier  ${identifiers.mkString(", ")}")
    s"SCHEMA  current-schema-id ${schema.schemaId}" :: indent(columns(fields) ::: identifierLine)

  private def specLines(spec: PartitionSpec, schema: Schema): List[String] =
    if spec.isUnpartitioned then List("PARTITION SPEC  unpartitioned")
    else
      val fields = spec.fields.asScala.toList.map { field =>
        val source = schema.findColumnName(field.sourceId)
        List(field.fieldId.toString, field.name, s"${field.transform.toString}($source)")
      }
      s"PARTITION SPEC  default-spec-id ${spec.specId}" :: indent(columns(fields))

  private def sortOrderLines(order: SortOrder, schema: Schema): List[String] =
    if order.isUnsorted then List("SORT ORDER  unsorted")
    else
      val fields = order.fields.asScala.toList.map { field =>
        val source = schema.findColumnName(field.sourceId)
        val term = if field.transform.isIdentity then source else s"${field.transform.toString}($source)"
        // NullOrder renders as "NULLS FIRST" / "NULLS LAST" — Iceberg's own spelling, kept.
        List(term, field.direction.toString.toLowerCase, field.nullOrder.toString.toLowerCase)
      }
      s"SORT ORDER  default-sort-order-id ${order.orderId}" :: indent(columns(fields))

  private def propertyLines(properties: Map[String, String]): List[String] =
    if properties.isEmpty then List("PROPERTIES  none set")
    else
      val rows = properties.toList.sorted.map((key, value) => List(key, value))
      "PROPERTIES" :: indent(columns(rows))
