// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import org.apache.iceberg.types.TypeUtil
import org.apache.iceberg.util.SnapshotUtil
import org.apache.iceberg.{Schema, SnapshotRef}

import scala.jdk.CollectionConverters.*

/** What `metadata.json` says, read from the table the catalog loaded (R2-R5): its description,
  * history, refs and past. No read: over REST the metadata came inline with the table, and from a
  * directory it was read when the table was opened. Pure, then, though it reads Iceberg's objects.
  */
object MetadataReads:

  // ---------------------------------------------------------------- R2 + R3: describe

  def describe(context: TableContext, name: String): TableDescription =
    val table = context.table
    TableDescription(
      name = name,
      layout = layout(context),
      schema = Decode.schema(table.schema),
      spec = Decode.spec(table.spec, context.columns.name),
      sortOrder = Decode.order(table.sortOrder, context.columns.name),
      properties = table.properties.asScala.toMap
    )

  private def layout(context: TableContext): TableLayout =
    val table = context.table
    val metadata = context.metadata
    TableLayout(
      formatVersion = metadata.formatVersion,
      location = table.location,
      uuid = metadata.uuid,
      lastUpdatedMs = metadata.lastUpdatedMillis,
      snapshotCount = table.snapshots.asScala.size,
      refs = table.refs.asScala.keys.toList.sorted,
      // Below v3 the field is absent from metadata.json and the getter returns 0, which would read
      // as "no rows written yet" rather than "this table has no row lineage".
      nextRowId = Option.when(metadata.formatVersion >= 3)(metadata.nextRowId),
      // v1 has no sequence numbers: the field is there and is always 0.
      lastSequenceNumber = Option.when(metadata.formatVersion >= 2)(metadata.lastSequenceNumber),
      lastColumnId = metadata.lastColumnId,
      lastPartitionId = metadata.lastAssignedPartitionId,
      metadataFile = Option(metadata.metadataFileLocation),
      newerMetadata = context.newerMetadata,
      encryptionKeys = Option(metadata.encryptionKeys).fold(Nil)(_.asScala.toList).map { key =>
        EncryptionKeyRow(key.keyId, Option(key.encryptedById))
      },
      current = context.current.map { snapshot =>
        val summary = snapshot.summary.asScala
        def total(key: String) = summary.get(key).flatMap(_.toLongOption)
        CurrentSnapshot(
          id = snapshot.snapshotId,
          timestampMs = snapshot.timestampMillis,
          operation = snapshot.operation,
          dataFiles = total("total-data-files"),
          deleteFiles = total("total-delete-files"),
          records = total("total-records"),
          positionDeletes = total("total-position-deletes"),
          equalityDeletes = total("total-equality-deletes"),
          sizeInBytes = total("total-files-size")
        )
      }
    )

  // ---------------------------------------------------------------- R5: refs

  /** Branches and tags, `main` first, then the rest of the branches, then the tags. */
  def refs(context: TableContext): List[RefRow] =
    context.table.refs.asScala.toList
      .map { (name, ref) =>
        RefRow(
          name = name,
          kind = if ref.isBranch then RefRow.Kind.Branch else RefRow.Kind.Tag,
          snapshotId = ref.snapshotId,
          // A tag carries only maxRefAgeMs; the other two are branch-only and stay null there.
          minSnapshotsToKeep = Option(ref.minSnapshotsToKeep).map(_.intValue),
          maxSnapshotAgeMs = Option(ref.maxSnapshotAgeMs).map(_.longValue),
          maxRefAgeMs = Option(ref.maxRefAgeMs).map(_.longValue)
        )
      }
      // MAIN_BRANCH is Iceberg's own name for the default ref, so putting it first is not a
      // preference of ours – it is the one every other ref is measured against.
      .sortBy(row => (row.kind.ordinal, if row.name == SnapshotRef.MAIN_BRANCH then 0 else 1, row.name))

  // ---------------------------------------------------------------- R4: snapshots

  /** The whole history, newest first. */
  def snapshots(context: TableContext): List[SnapshotRow] =
    val refs = refsBySnapshot(context)
    context.table.snapshots.asScala.toList
      .map(Decode.snapshot(_, refs))
      .sortBy(row => (row.timestampMs, row.sequenceNumber))
      .reverse

  /** A snapshot does not know which refs point at it, so the table's ref map is inverted once. */
  private[iceberg] def refsBySnapshot(context: TableContext): Map[Long, List[String]] =
    context.table.refs.asScala.toList
      .groupMap((_, ref) => ref.snapshotId)((name, _) => name)
      .view
      .mapValues(_.sorted)
      .toMap

  // ---------------------------------------------------------------- metadata.json

  /** Everything `metadata.json` keeps of the table's past. */
  def history(context: TableContext): MetadataHistory =
    val table = context.table
    val metadata = context.metadata
    val columns = context.columns
    val log = metadata.snapshotLog.asScala.toList
    def exists(id: Long) = Option(table.snapshot(id)).isDefined
    val moves = log.zipWithIndex.map { (entry, i) =>
      val move =
        import SnapshotLogRow.Move
        if i == 0 then Move.First
        else
          val before = log(i - 1).snapshotId
          val after = entry.snapshotId
          if !exists(before) || !exists(after) then Move.Unknown
          // `isAncestorOf(table, a, b)`: whether b is an ancestor of a.
          else if SnapshotUtil.isAncestorOf(table, after, before) then Move.Commit
          else if SnapshotUtil.isAncestorOf(table, before, after) then Move.Rollback
          else Move.Jump
      SnapshotLogRow(entry.timestampMillis, entry.snapshotId, move)
    }
    val schemas = metadata.schemas.asScala.toList.sortBy(_.schemaId)
    MetadataHistory(
      metadataFile = metadata.metadataFileLocation,
      newerMetadata = context.newerMetadata,
      lastUpdatedMs = metadata.lastUpdatedMillis,
      previousFiles =
        metadata.previousFiles.asScala.toList.map(entry => MetadataLogRow(entry.timestampMillis, entry.file)),
      snapshotLog = moves,
      schemas = schemas.zipWithIndex.map { (schema, i) =>
        SchemaVersion(
          schemaId = schema.schemaId,
          isCurrent = schema.schemaId == metadata.currentSchemaId,
          fieldCount = TypeUtil.indexById(schema.asStruct).size,
          changes = if i == 0 then Nil else schemaChanges(schemas(i - 1), schema)
        )
      },
      specs = metadata.specs.asScala.toList
        .sortBy(_.specId)
        .map { spec =>
          val fields = Decode.spec(spec, columns.name)
          VersionRow(
            spec.specId,
            Option.unless(fields.isUnpartitioned)(fields.text),
            spec.specId == metadata.defaultSpecId
          )
        },
      sortOrders = metadata.sortOrders.asScala.toList
        .sortBy(_.orderId)
        .map { order =>
          val fields = Decode.order(order, columns.name)
          VersionRow(
            order.orderId,
            Option.unless(fields.isUnsorted)(fields.text),
            order.orderId == metadata.defaultSortOrderId
          )
        },
      statistics = metadata.statisticsFiles.asScala.toList.map { file =>
        StatisticsRow(
          snapshotId = file.snapshotId,
          path = file.path,
          size = file.fileSizeInBytes,
          footerSize = file.fileFooterSizeInBytes,
          blobs = file.blobMetadata.asScala.toList.map(blob =>
            BlobRow(blob.`type`, blob.fields.asScala.toList.map(id => columns.name(id)), blob.properties.asScala.toMap)
          )
        )
      },
      partitionStatistics = metadata.partitionStatisticsFiles.asScala.toList.map(file =>
        PartitionStatisticsRow(file.snapshotId, file.path, file.fileSizeInBytes)
      ),
      currentSnapshotId = Option(metadata.currentSnapshot).map(_.snapshotId)
    )

  /** What changed from one schema to the next, field by field id, in the user's words.
    *
    * A rename is looked for in a field's own name, so renaming a struct does not report every
    * field inside it; a type is compared only between primitives, since a struct's type changes
    * whenever a field inside it does.
    */
  private def schemaChanges(before: Schema, after: Schema): List[String] =
    val old = TypeUtil.indexById(before.asStruct).asScala
    val now = TypeUtil.indexById(after.asStruct).asScala
    val oldNames = TypeUtil.indexNameById(before.asStruct).asScala
    val newNames = TypeUtil.indexNameById(after.asStruct).asScala
    def nullability(field: org.apache.iceberg.types.Types.NestedField) =
      if field.isOptional then "optional" else "required"
    val fields = (old.keySet ++ now.keySet).toList.sortBy(_.intValue).flatMap { id =>
      (old.get(id), now.get(id)) match
        case (None, Some(added)) => List(s"added ${newNames(id)} ${added.`type`.toString}")
        case (Some(_), None) => List(s"dropped ${oldNames(id)}")
        case (Some(o), Some(n)) =>
          List(
            Option.when(o.name != n.name)(s"renamed ${oldNames(id)} → ${newNames(id)}"),
            Option.when(o.`type`.isPrimitiveType && n.`type`.isPrimitiveType && o.`type` != n.`type`)(
              s"${newNames(id)}: ${o.`type`.toString} → ${n.`type`.toString}"
            ),
            Option.when(o.isOptional != n.isOptional)(s"${newNames(id)}: ${nullability(o)} → ${nullability(n)}"),
            Option.when(Option(o.doc) != Option(n.doc))(s"${newNames(id)}: doc changed")
          ).flatten
        case (None, None) => Nil
    }
    val identifiers =
      def names(schema: Schema) = schema.identifierFieldNames.asScala.toList.sorted
      Option.when(names(before) != names(after))(
        s"identifier fields: ${names(before).mkString(", ")} → ${names(after).mkString(", ")}"
          .replace(":  →", ": none →")
      )
    fields ::: identifiers.toList
