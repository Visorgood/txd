// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{Bounds, ColumnHint, Failure, FailureException}
import org.apache.iceberg.transforms.{Transform, Transforms}
import org.apache.iceberg.types.{Conversions, Type, TypeUtil, Types}
import org.apache.iceberg.util.{ByteBuffers, ContentFileUtil, DateTimeUtil}
import org.apache.iceberg.{
  ContentFile,
  DeleteFile,
  FileContent,
  ManifestContent,
  ManifestFile,
  NullOrder,
  PartitionSpec,
  Schema,
  Snapshot,
  SortDirection,
  SortOrder,
  StructLike,
  Table
}

import java.nio.ByteBuffer
import java.time.{Instant, LocalDateTime, LocalTime, ZoneOffset}
import java.util.Locale
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Iceberg's Java values, already in memory, as the values of `Model.scala`. Pure: no read.
  *
  * The one place a getter that may return null is asked: each such value goes through `Option`
  * here, and nothing past this object sees Iceberg's types. The reads (`*Reads`) do the I/O and
  * hand what they read here; the panels see only the model.
  */
private[iceberg] object Decode:

  // ---------------------------------------------------------------- files

  /** A file as a manifest lists it, without its column metrics: those are read on their own, for
    * the one file selected ([[PartitionReads.metrics]]).
    */
  def file(context: TableContext, file: ContentFile[?], manifest: Option[String] = None): FileRow =
    val spec = context.spec(file.specId)
    val (key, values) = partition(context, spec, file.partition)
    val delete = file match
      case deleteFile: DeleteFile => Some(deleteFile)
      case _ => None
    FileRow(
      content = content(file),
      path = file.location,
      format = file.format.toString.toLowerCase(Locale.ROOT),
      partition = key,
      partitionValues = values,
      recordCount = file.recordCount,
      fileSizeInBytes = file.fileSizeInBytes,
      columns = Nil,
      encrypted = Option(file.keyMetadata).isDefined,
      splitOffsets = Option(file.splitOffsets).map(_.asScala.toList.map(_.longValue)).getOrElse(Nil),
      equalityIds = Option(file.equalityFieldIds).map(_.asScala.toList.map(_.intValue)).getOrElse(Nil),
      sortOrderId = Option(file.sortOrderId).map(_.intValue),
      dataSequenceNumber = Option(file.dataSequenceNumber).map(_.longValue),
      fileSequenceNumber = Option(file.fileSequenceNumber).map(_.longValue),
      firstRowId = Option(file.firstRowId).map(_.longValue),
      referencedDataFile = delete.flatMap(file => Option(file.referencedDataFile)),
      contentOffset = delete.flatMap(file => Option(file.contentOffset)).map(_.longValue),
      contentSizeInBytes = delete.flatMap(file => Option(file.contentSizeInBytes)).map(_.longValue),
      manifest = manifest
    )

  /** A file's [[FileRow.ref]]: its path, and a deletion vector's offset in its Puffin file. */
  def ref(file: ContentFile[?]): String = file match
    case delete: DeleteFile => FileRow.ref(delete.location, Option(delete.contentOffset).map(_.longValue))
    case _ => file.location

  /** What a file holds. A deletion vector is a position-delete file stored in Puffin. */
  def content(file: ContentFile[?]): Content = file.content match
    case FileContent.DATA => Content.Data
    case FileContent.EQUALITY_DELETES => Content.EqualityDeletes
    case FileContent.POSITION_DELETES =>
      file match
        case delete: DeleteFile if ContentFileUtil.isDV(delete) => Content.DeletionVector
        case _ => Content.PositionDeletes
    // The enum also names manifests (`DATA_MANIFEST`, `DELETE_MANIFEST`); no scan yields one.
    case other => throw FailureException(Failure.Corrupt(file.location, s"listed as ${other.name}, not a file"))

  /** What one file adds to its partition's totals. */
  def totals(file: ContentFile[?]): PartitionTotals = content(file) match
    case Content.Data =>
      PartitionTotals.empty.copy(dataFiles = 1, recordCount = file.recordCount, dataSizeInBytes = file.fileSizeInBytes)
    case Content.PositionDeletes =>
      PartitionTotals.empty.copy(positionDeleteFiles = 1, positionDeletes = file.recordCount)
    case Content.DeletionVector => PartitionTotals.empty.copy(deletionVectors = 1, positionDeletes = file.recordCount)
    case Content.EqualityDeletes =>
      PartitionTotals.empty.copy(equalityDeleteFiles = 1, equalityDeletes = file.recordCount)

  /** One entry per column the file has any metric for, in field-id order. */
  def metrics(context: TableContext, file: ContentFile[?]): List[ColumnMetrics] =
    val columns = context.columns
    def map[V](metrics: java.util.Map[Integer, V]): Map[Int, V] =
      Option(metrics).map(_.asScala.toMap.map((id, value) => id.intValue -> value)).getOrElse(Map.empty)
    val sizes = map(file.columnSizes)
    val values = map(file.valueCounts)
    val nulls = map(file.nullValueCounts)
    val nans = map(file.nanValueCounts)
    val lower = map(file.lowerBounds)
    val upper = map(file.upperBounds)
    val ids =
      (sizes.keySet ++ values.keySet ++ nulls.keySet ++ nans.keySet ++ lower.keySet ++ upper.keySet).toList.sorted
    ids.map { fieldId =>
      val fieldType = columns.typeOf(fieldId)
      def bound(buffer: ByteBuffer) = fieldType.fold(s"${buffer.remaining} bytes")(human(_, buffer))
      ColumnMetrics(
        fieldId = fieldId,
        name = columns.name(fieldId),
        typeName = fieldType.fold("?")(_.toString),
        dropped = columns.isDropped(fieldId),
        columnSize = sizes.get(fieldId).map(_.longValue),
        valueCount = values.get(fieldId).map(_.longValue),
        nullValueCount = nulls.get(fieldId).map(_.longValue),
        nanValueCount = nans.get(fieldId).map(_.longValue),
        lowerBound = lower.get(fieldId).map(bound),
        upperBound = upper.get(fieldId).map(bound)
      )
    }

  // ---------------------------------------------------------------- partitions

  /** A partition's key, and its values spelled out field by field. */
  def partition(context: TableContext, spec: PartitionSpec, tuple: StructLike): (PartitionKey, List[PartitionValue]) =
    key(spec, tuple) -> values(context, spec, tuple)

  /** A partition's key: its spec, and its values copied out of the struct – a reader reuses the
    * one it hands out for the next file, strings as Avro's mutable `Utf8` included.
    */
  def key(spec: PartitionSpec, tuple: StructLike): PartitionKey =
    PartitionKey(
      spec.specId,
      PartitionTuple(spec.javaClasses.toVector.zipWithIndex.map { (javaClass, i) =>
        tuple.get(i, javaClass.asInstanceOf[Class[Any]]) match
          case text: CharSequence => text.toString
          case bytes: ByteBuffer => ByteBuffer.wrap(org.apache.iceberg.util.ByteBuffers.toByteArray(bytes))
          case other => other
      })
    )

  /** Each field's value as Iceberg prints it under its transform: a day as a date. */
  def values(context: TableContext, spec: PartitionSpec, tuple: StructLike): List[PartitionValue] =
    val types = spec.partitionType.fields.asScala
    val classes = spec.javaClasses
    spec.fields.asScala.toList.zipWithIndex.map { (field, i) =>
      // A Transform's value type is only known at runtime; `partitionToPath` does the same cast.
      val transform = field.transform.asInstanceOf[Transform[Any, Any]]
      val value = tuple.get(i, classes(i).asInstanceOf[Class[Any]])
      PartitionValue(
        field.name,
        field.transform.toString,
        context.columns.name(field.sourceId),
        transform.toHumanString(types(i).`type`, value)
      )
    }

  // ---------------------------------------------------------------- snapshots and manifests

  def snapshot(snapshot: Snapshot, refs: Map[Long, List[String]]): SnapshotRow =
    val summary = snapshot.summary.asScala
    def delta(key: String) = summary.get(key).flatMap(_.toLongOption)
    def change(what: String) = Change(delta(s"added-$what"), delta(s"removed-$what"))
    SnapshotRow(
      id = snapshot.snapshotId,
      parentId = Option(snapshot.parentId).map(_.longValue),
      sequenceNumber = snapshot.sequenceNumber,
      timestampMs = snapshot.timestampMillis,
      operation = snapshot.operation,
      addedFiles = delta("added-data-files"),
      removedFiles = delta("deleted-data-files"),
      addedRecords = delta("added-records"),
      removedRecords = delta("deleted-records"),
      // The key names are Iceberg's (SnapshotSummary); only data files and records break
      // the added-/removed- pattern, with deleted-data-files and deleted-records above.
      deletes = DeleteChanges(
        deleteFiles = change("delete-files"),
        deletionVectors = change("dvs"),
        positionDeleteFiles = change("position-delete-files"),
        equalityDeleteFiles = change("equality-delete-files"),
        positionDeletes = change("position-deletes"),
        equalityDeletes = change("equality-deletes")
      ),
      // Only engines stamp this; a commit made through the Java API leaves it unset.
      engine = summary.get("engine-name").map { name =>
        summary.get("engine-version").fold(name)(version => s"$name $version")
      },
      refs = refs.getOrElse(snapshot.snapshotId, Nil)
    )

  def manifest(context: TableContext, manifest: ManifestFile): ManifestRow =
    val spec = Option(context.spec(manifest.partitionSpecId))
    val fields = spec.fold(Nil)(_.fields.asScala.toList)
    val types = spec.fold(Nil)(_.partitionType.fields.asScala.toList)
    val summaries = Option(manifest.partitions).fold(Nil)(_.asScala.toList)
    ManifestRow(
      path = manifest.path,
      length = manifest.length,
      specId = manifest.partitionSpecId,
      content =
        if manifest.content == ManifestContent.DELETES then ManifestRow.Content.Deletes else ManifestRow.Content.Data,
      sequenceNumber = manifest.sequenceNumber,
      minSequenceNumber = manifest.minSequenceNumber,
      addedSnapshotId = Option(manifest.snapshotId).map(_.longValue),
      addedFiles = Option(manifest.addedFilesCount).map(_.intValue),
      existingFiles = Option(manifest.existingFilesCount).map(_.intValue),
      deletedFiles = Option(manifest.deletedFilesCount).map(_.intValue),
      addedRows = Option(manifest.addedRowsCount).map(_.longValue),
      existingRows = Option(manifest.existingRowsCount).map(_.longValue),
      deletedRows = Option(manifest.deletedRowsCount).map(_.longValue),
      // A summary's bounds are values of the partition field's own type, printed under its
      // transform as a partition's values are: a month is 2026-09, not the 680 it is stored as.
      partitions = fields.zip(types).zip(summaries).map { case ((field, partitionField), summary) =>
        val fieldType = partitionField.`type`
        val transform = field.transform.asInstanceOf[Transform[Any, Any]]
        def bound(buffer: ByteBuffer) =
          if field.transform.isIdentity then human(fieldType, buffer)
          else
            Try(transform.toHumanString(fieldType, Conversions.fromByteBuffer[Any](fieldType, buffer.duplicate)))
              .getOrElse(human(fieldType, buffer))
        val floating = fieldType.typeId == Type.TypeID.FLOAT || fieldType.typeId == Type.TypeID.DOUBLE
        FieldSummary(
          field = field.name,
          transform = field.transform.toString,
          source = context.columns.name(field.sourceId),
          containsNull = summary.containsNull,
          // Only a float or double can be NaN: a writer's false for any other type says nothing.
          containsNaN = Option(summary.containsNaN).filter(_ => floating).map(_.booleanValue),
          lower = Option(summary.lowerBound).map(bound),
          upper = Option(summary.upperBound).map(bound)
        )
      },
      firstRowId = Option(manifest.firstRowId).map(_.longValue),
      encrypted = Option(manifest.keyMetadata).isDefined
    )

  // ---------------------------------------------------------------- schemas, specs, orders

  /** A schema as values: what `describe` shows of it. */
  def schema(schema: Schema): TableSchema =
    def column(field: Types.NestedField): SchemaField =
      val fieldType = field.`type`
      SchemaField(
        id = field.fieldId,
        name = field.name,
        typeName =
          if fieldType.isPrimitiveType then fieldType.toString else fieldType.typeId.toString.toLowerCase(Locale.ROOT),
        required = field.isRequired,
        initialDefault = Option(field.initialDefault).map(defaultText(fieldType, _)),
        writeDefault = Option(field.writeDefault).map(defaultText(fieldType, _)),
        doc = Option(field.doc),
        children = if fieldType.isNestedType then fieldType.asNestedType.fields.asScala.toList.map(column) else Nil
      )
    TableSchema(
      schema.schemaId,
      schema.columns.asScala.toList.map(column),
      schema.identifierFieldNames.asScala.toList.sorted
    )

  /** A spec as values, its source columns named by `nameOf` – every schema's names, so a column
    * dropped since is still named.
    */
  def spec(spec: PartitionSpec, nameOf: Int => String): TableSpec =
    TableSpec(
      spec.specId,
      spec.fields.asScala.toList.map(field =>
        SpecField(field.fieldId, field.name, field.transform.toString, nameOf(field.sourceId))
      )
    )

  /** `day(event_ts), identity(country)`, or `unpartitioned`: a spec in a line. */
  def specText(context: TableContext, spec: PartitionSpec): String =
    val fields = Decode.spec(spec, context.columns.name)
    if fields.isUnpartitioned then "unpartitioned" else fields.text

  /** A sort order as values: the column itself for an identity transform, else the transform of it. */
  def order(order: SortOrder, nameOf: Int => String): TableOrder =
    TableOrder(
      order.orderId,
      order.fields.asScala.toList.map { field =>
        val source = nameOf(field.sourceId)
        OrderField(
          term = if field.transform.isIdentity then source else s"${field.transform.toString}($source)",
          direction =
            if field.direction == SortDirection.ASC then OrderField.Direction.Asc else OrderField.Direction.Desc,
          nulls = if field.nullOrder == NullOrder.NULLS_FIRST then OrderField.Nulls.First else OrderField.Nulls.Last
        )
      }
    )

  /** The current schema's columns by field id: what a statistics blob names its columns by. */
  def columns(table: Table): List[ColumnHint] =
    val schema = table.schema
    val names = TypeUtil.indexNameById(schema.asStruct).asScala
    TypeUtil.indexById(schema.asStruct).asScala.toList.sortBy(_._1.intValue).map { (id, field) =>
      ColumnHint(Some(id.intValue), None, names(id), field.`type`.toString)
    }

  // ---------------------------------------------------------------- values

  /** A column's default as Iceberg prints a value of its type, or its own text where that fails. */
  def defaultText(fieldType: Type, value: Any): String =
    Try(Transforms.identity[Any]().toHumanString(fieldType, value)).getOrElse(value.toString)

  /** A bound spelled as [[Bounds]] spells a value of its type – as a Parquet footer's and an ORC
    * tail's are, so a file's Check tab reads across: bytes in hex, where Iceberg prints base64; a
    * time to the second; a timestamp with a zone in UTC, ending `Z`; a decimal plain. Anything
    * else as Iceberg prints it.
    *
    * Falls back to the size for a type whose bounds are not single values – a `variant`'s are a
    * serialized map of its own – rather than failing the whole file over one cell.
    */
  def human(fieldType: Type, buffer: ByteBuffer): String =
    Try {
      val value = Conversions.fromByteBuffer[Any](fieldType, buffer.duplicate)
      (fieldType, value) match
        case (_, bytes: ByteBuffer) => Bounds.hex(ByteBuffers.toByteArray(bytes))
        case (_: Types.TimeType, micros: java.lang.Long) => Bounds.time(LocalTime.ofNanoOfDay(micros * 1000))
        case (t: Types.TimestampType, micros: java.lang.Long) =>
          moment(t.shouldAdjustToUTC, DateTimeUtil.timestamptzFromMicros(micros).toInstant)
        case (t: Types.TimestampNanoType, nanos: java.lang.Long) =>
          moment(t.shouldAdjustToUTC, DateTimeUtil.timestamptzFromNanos(nanos).toInstant)
        case (_, decimal: java.math.BigDecimal) => Bounds.decimal(decimal)
        case _ => Transforms.identity[Any]().toHumanString(fieldType, value)
    }.getOrElse(s"${buffer.remaining} bytes")

  private def moment(withZone: Boolean, instant: Instant): String =
    if withZone then Bounds.instant(instant) else Bounds.timestamp(LocalDateTime.ofInstant(instant, ZoneOffset.UTC))
