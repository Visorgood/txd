// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{CatalogEntry, CatalogRef, ColumnHint, Failure, FailureException, Storage, TableName}
import org.apache.avro.Schema as AvroSchema
import org.apache.avro.file.DataFileStream
import org.apache.avro.generic.{GenericDatumReader, GenericRecord}
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.catalog.{Catalog, Namespace, SupportsNamespaces, TableIdentifier}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.puffin.Puffin
import org.apache.iceberg.rest.RESTCatalog
import org.apache.iceberg.transforms.{Transform, Transforms}
import org.apache.iceberg.types.{Conversions, Type, TypeUtil}
import org.apache.iceberg.expressions.{Expression, Expressions, ManifestEvaluator}
import org.apache.iceberg.util.{ContentFileUtil, PartitionSet, SnapshotUtil, ThreadPools}
import org.apache.iceberg.{
  ContentFile,
  DataFile,
  DeleteFile,
  FileContent,
  HasTableOperations,
  ManifestContent,
  ManifestFile,
  ManifestFiles,
  ManifestReader,
  PartitionData,
  PartitionSpec,
  ReachableFileUtil,
  Schema,
  Snapshot,
  SnapshotChanges,
  SnapshotRef,
  SortOrder,
  StructLike,
  Table,
  TableMetadata
}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.nio.{ByteBuffer, ByteOrder}
import java.time.{Duration, Instant}
import java.util.Locale
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.{Try, Using}

/** The boundary with the Iceberg Java API.
  *
  * Everything that reaches into Iceberg lives here; the rest of the module works with the values
  * in `Model.scala`. Functions take the narrowest Iceberg interface they actually use, so the
  * Hadoop and REST catalogs share every read below — only the two constructors differ, and which
  * one runs is the connector's choice (`Catalogs.scala`), not a branch here.
  */
object Iceberg:

  /** What both catalog kinds are: the intersection every read below is written against. */
  type Client = Catalog & SupportsNamespaces & AutoCloseable

  /** Opens `ref` with the default connectors: for fixtures and tests, which need no strategy. */
  def open(ref: CatalogRef): Client = IcebergConnector.default(ref).client(ref)

  /** No Hadoop `Configuration` here: everything the read commands need from a REST catalog
    * comes over HTTP. `loadTable` carries the table's metadata inline in the response, so
    * `describe`, `snapshots` and `refs` never open `metadata.json`, let alone a manifest.
    *
    * Files and footers do read storage. Each table gets its own FileIO, built from the catalog's
    * properties plus the `config` the catalog sent with that table — where vended keys arrive.
    * That FileIO is `ResolvingFileIO` unless the catalog names another, and it picks by scheme
    * when the first file is read: `S3FileIO` from iceberg-aws for `s3://`.
    *
    * `properties` are Iceberg's own catalog properties — `uri`, `warehouse`, `token`, `header.*`
    * — as the reference carries them, with whatever the connector's strategies add.
    */
  def rest(properties: Map[String, String]): RESTCatalog =
    val catalog = new RESTCatalog()
    catalog.initialize("rest", properties.asJava)
    catalog

  def hadoop(properties: Map[String, String]): HadoopCatalog =
    val warehouse = properties.getOrElse(CatalogRef.Warehouse, "")
    // Checked here rather than left to surface from a listing: Iceberg reports a missing
    // directory as "Namespace does not exist: " with an empty name, which names nothing.
    if !warehouse.contains("://") && !Files.isDirectory(Path.of(warehouse)) then throw WarehouseMissing(warehouse)
    val catalog = new HadoopCatalog()
    catalog.setConf(new Configuration())
    catalog.initialize("local", properties.asJava)
    catalog

  /** The tool's namespace as Iceberg's: level for level, nothing split or joined. */
  def namespace(namespace: io.github.visorgood.txd.Namespace): Namespace = Namespace.of(namespace.levels*)

  def identifier(table: TableName): TableIdentifier = TableIdentifier.of(namespace(table.namespace), table.name)

  private def nameOf(id: TableIdentifier): TableName =
    TableName(io.github.visorgood.txd.Namespace(id.namespace.levels.toList), id.name)

  // ---------------------------------------------------------------- R1: ls

  /** What sits directly inside `ns` — one level only, like `ls` itself.
    *
    * Sorted because the catalog returns filesystem order, so which rows `--limit` keeps would
    * otherwise vary between runs.
    */
  def list(catalog: Catalog & SupportsNamespaces, ns: Namespace): List[CatalogEntry] =
    val namespaces = catalog
      .listNamespaces(ns)
      .asScala
      .toList
      .map(child => CatalogEntry.NamespaceEntry(io.github.visorgood.txd.Namespace(child.levels.toList)))

    // Neither catalog has tables at the root. HadoopCatalog rejects listTables there — in its
    // layout a table lives inside a namespace directory — and the REST client refuses an empty
    // namespace before sending anything, since the spec has no route for one.
    val tables =
      if ns.isEmpty then Nil
      else
        catalog
          .listTables(ns)
          .asScala
          .toList
          .map(id => CatalogEntry.TableEntry(nameOf(id)))

    (namespaces ::: tables).sortBy(entry => (entry.ordinal, entry.fullName))

  // ------------------------------------------------------- R2 + R3: describe

  /** What `metadata.json` holds, much of which `Table` itself does not expose: every
    * catalog-loaded table implements HasTableOperations to reach it.
    */
  private def metadataOf(table: Table): TableMetadata = table match
    case withOperations: HasTableOperations => withOperations.operations.current
    case other => throw IllegalStateException(s"${other.getClass.getName} does not expose TableMetadata")

  private def layoutOf(table: Table): TableLayout =
    val metadata = metadataOf(table)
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
      encryptionKeys = Option(metadata.encryptionKeys).fold(Nil)(_.asScala.toList).map { key =>
        EncryptionKeyRow(key.keyId, Option(key.encryptedById))
      },
      current = Option(table.currentSnapshot).map { snapshot =>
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

  def describe(catalog: Catalog, id: TableIdentifier): TableDescription =
    describe(catalog.loadTable(id), id.toString)

  def describe(table: Table, name: String): TableDescription =
    TableDescription(
      name = name,
      layout = layoutOf(table),
      schema = table.schema,
      spec = table.spec,
      sortOrder = table.sortOrder,
      properties = table.properties.asScala.toMap
    )

  // -------------------------------------------------------------- R5: refs

  /** Branches and tags, `main` first, then the rest of the branches, then the tags. */
  def refs(catalog: Catalog, id: TableIdentifier): List[RefRow] = refs(catalog.loadTable(id))

  def refs(table: Table): List[RefRow] =
    table.refs.asScala.toList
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
      // preference of ours — it is the one every other ref is measured against.
      .sortBy(row => (row.kind.ordinal, if row.name == SnapshotRef.MAIN_BRANCH then 0 else 1, row.name))

  // --------------------------------------------------------- R4: snapshots

  /** The whole history, newest first. Everything comes from `metadata.json`. */
  def snapshots(catalog: Catalog, id: TableIdentifier): List[SnapshotRow] = snapshots(catalog.loadTable(id))

  def snapshots(table: Table): List[SnapshotRow] =
    val refs = refsBySnapshot(table)
    table.snapshots.asScala.toList
      .map(snapshotRow(_, refs))
      .sortBy(row => (row.timestampMs, row.sequenceNumber))
      .reverse

  /** A snapshot does not know which refs point at it, so the table's ref map is inverted once. */
  private def refsBySnapshot(table: Table): Map[Long, List[String]] =
    table.refs.asScala.toList
      .groupMap((_, ref) => ref.snapshotId)((name, _) => name)
      .view
      .mapValues(_.sorted)
      .toMap

  private def snapshotRow(snapshot: Snapshot, refs: Map[Long, List[String]]): SnapshotRow =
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

  /** One snapshot in full: every summary key, what it added and removed, and its manifests.
    *
    * The changed files come from the manifests the snapshot itself wrote — Iceberg reads only
    * those — and the manifest list from the snapshot's own file, one read each.
    */
  def snapshot(table: Table, snapshotId: Long): SnapshotDetail =
    val snapshot = Option(table.snapshot(snapshotId))
      .getOrElse(
        throw FailureException(Failure.Corrupt(table.name, s"no snapshot $snapshotId in its metadata: expired"))
      )
    val columns = ColumnIndex(table)
    val changes = SnapshotChanges.builderFor(table).snapshot(snapshot).build()
    // Without metrics: the changes are listed, not checked, and a compaction changes every file.
    def rows(files: java.lang.Iterable[? <: ContentFile[?]]) =
      files.asScala.toVector.map(fileRow(table, columns, _))
    SnapshotDetail(
      row = snapshotRow(snapshot, refsBySnapshot(table)),
      schemaId = Option(snapshot.schemaId).map(_.intValue),
      manifestList = Option(snapshot.manifestListLocation),
      keyId = Option(snapshot.keyId),
      summary = snapshot.summary.asScala.toList.sorted,
      firstRowId = Option(snapshot.firstRowId).map(_.longValue),
      addedRows = Option(snapshot.addedRows).map(_.longValue),
      addedData = rows(changes.addedDataFiles),
      removedData = rows(changes.removedDataFiles),
      addedDeletes = rows(changes.addedDeleteFiles),
      removedDeletes = rows(changes.removedDeleteFiles),
      manifests = snapshot.allManifests(table.io).asScala.toVector.map(manifestRow(table, columns, _))
    )

  // ------------------------------------------------------------ manifests

  /** The current snapshot's manifest list, or nothing for a table never written to. */
  def manifests(table: Table): Option[ManifestList] =
    Option(table.currentSnapshot).map { snapshot =>
      val columns = ColumnIndex(table)
      ManifestList(
        snapshotId = snapshot.snapshotId,
        location = Option(snapshot.manifestListLocation),
        manifests = snapshot.allManifests(table.io).asScala.toVector.map(manifestRow(table, columns, _))
      )
    }

  private def manifestRow(table: Table, columns: ColumnIndex, manifest: ManifestFile): ManifestRow =
    val spec = Option(table.specs.get(manifest.partitionSpecId))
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
      // A summary's bounds are values of the partition field's own type: a day is a date.
      partitions = fields.zip(types).zip(summaries).map { case ((field, partitionField), summary) =>
        FieldSummary(
          field = field.name,
          transform = field.transform.toString,
          source = columns.name(field.sourceId),
          containsNull = summary.containsNull,
          containsNaN = Option(summary.containsNaN).map(_.booleanValue),
          lower = Option(summary.lowerBound).map(human(partitionField.`type`, _)),
          upper = Option(summary.upperBound).map(human(partitionField.`type`, _))
        )
      },
      firstRowId = Option(manifest.firstRowId).map(_.longValue),
      encrypted = manifest.keyMetadata != null
    )

  /** Every entry of one manifest of the current snapshot, tombstones included, with its status.
    *
    * Iceberg's reader yields the live files and keeps the entries themselves to itself, so the
    * manifest is also read as the Avro file it is, by the field names the spec gives: `status`,
    * `snapshot_id`, `sequence_number`, `data_file`. A null snapshot or sequence number is
    * inherited from the manifest, as the spec says to read it: a commit leaves them out for the
    * files it adds.
    */
  /** The column-metric fields of a manifest's `data_file`, which an entry's listing never shows. */
  private val MetricFields =
    Set("column_sizes", "value_counts", "null_value_counts", "nan_value_counts", "lower_bounds", "upper_bounds")

  /** A manifest's Avro schema without the column metrics: the schema to read it with, so Avro
    * skips their bytes instead of building maps of them. Records keep their names, which is how
    * Avro matches a reader's schema to the writer's.
    */
  private def withoutMetrics(entry: AvroSchema): AvroSchema =
    def record(like: AvroSchema, fields: List[AvroSchema.Field]) =
      AvroSchema.createRecord(like.getName, like.getDoc, like.getNamespace, like.isError, fields.asJava)
    def copy(field: AvroSchema.Field, schema: AvroSchema) = AvroSchema.Field(field, schema)
    record(
      entry,
      entry.getFields.asScala.toList.map { field =>
        if field.name != "data_file" || field.schema.getType != AvroSchema.Type.RECORD then copy(field, field.schema)
        else
          val file = field.schema
          copy(
            field,
            record(file, file.getFields.asScala.toList.filterNot(f => MetricFields(f.name)).map(f => copy(f, f.schema)))
          )
      }
    )

  def manifestEntries(table: Table, path: String): Vector[ManifestEntryRow] =
    val columns = ColumnIndex(table)
    val manifest = Option(table.currentSnapshot).toList
      .flatMap(_.allManifests(table.io).asScala)
      .find(_.path == path)
      .getOrElse(throw FailureException(Failure.Corrupt(table.name, s"no manifest $path in its current snapshot")))
    // Both reads leave the column metrics out: decoding them is most of a manifest's cost, and
    // the entries are listed, not checked.
    val live =
      if manifest.content == ManifestContent.DELETES then
        Using.resource(ManifestFiles.readDeleteManifest(manifest, table.io, table.specs).select(Light))(
          _.asScala.toVector.map(fileRow(table, columns, _))
        )
      else
        Using.resource(ManifestFiles.read(manifest, table.io, table.specs).select(Light))(
          _.asScala.toVector.map(fileRow(table, columns, _))
        )
    // An encrypted manifest is not plain Avro: its live files are all there is to show.
    if manifest.keyMetadata != null then
      live.map { row =>
        ManifestEntryRow(
          status = ManifestEntryRow.Status.Live,
          snapshotId = None,
          dataSequenceNumber = row.dataSequenceNumber,
          fileSequenceNumber = row.fileSequenceNumber,
          path = row.path,
          content = row.content,
          records = Some(row.recordCount),
          size = Some(row.fileSizeInBytes),
          file = Some(row)
        )
      }
    else
      val byPath = live.map(row => row.path -> row).toMap
      val reader = GenericDatumReader[GenericRecord]()
      Using.resource(DataFileStream(table.io.newInputFile(manifest.path, manifest.length).newStream(), reader)) {
        stream =>
          reader.setExpected(withoutMetrics(stream.getSchema))
          stream.iterator.asScala.toVector.map { entry =>
            val file = entry.get("data_file").asInstanceOf[GenericRecord]
            val status = long(entry, "status") match
              case Some(0) => ManifestEntryRow.Status.Existing
              case Some(1) => ManifestEntryRow.Status.Added
              case Some(2) => ManifestEntryRow.Status.Deleted
              case other => ManifestEntryRow.Status.Unknown(other)
            val added = status == ManifestEntryRow.Status.Added
            val filePath = file.get("file_path").toString
            val content = long(file, "content") match
              case Some(1) =>
                if file.get("file_format").toString.equalsIgnoreCase("puffin") then Content.DeletionVector
                else Content.PositionDeletes
              case Some(2) => Content.EqualityDeletes
              case _ => Content.Data
            ManifestEntryRow(
              status = status,
              snapshotId = long(entry, "snapshot_id").orElse(Option(manifest.snapshotId).map(_.longValue)),
              dataSequenceNumber = long(entry, "sequence_number").orElse(Option.when(added)(manifest.sequenceNumber)),
              fileSequenceNumber =
                long(entry, "file_sequence_number").orElse(Option.when(added)(manifest.sequenceNumber)),
              path = filePath,
              content = content,
              records = long(file, "record_count"),
              size = long(file, "file_size_in_bytes"),
              file = if status == ManifestEntryRow.Status.Deleted then None else byPath.get(filePath)
            )
          }
      }

  /** A numeric field of an Avro record, absent when the schema has no such field — a v1 manifest
    * has no sequence numbers — or when its value is null.
    */
  private def long(record: GenericRecord, name: String): Option[Long] =
    Option(record.getSchema.getField(name))
      .flatMap(_ => Option(record.get(name)))
      .collect { case n: java.lang.Number => n.longValue }

  /** A column's default as Iceberg prints a value of its type, or its own text where that fails. */
  def defaultText(fieldType: Type, value: Any): String =
    Try(Transforms.identity[Any]().toHumanString(fieldType, value)).getOrElse(value.toString)

  // ------------------------------------------------------------ metadata.json

  /** Everything `metadata.json` keeps of the table's past. No read beyond the one already made. */
  def history(table: Table): MetadataHistory =
    val metadata = metadataOf(table)
    val columns = ColumnIndex(table)
    val log = metadata.snapshotLog.asScala.toList
    def exists(id: Long) = table.snapshot(id) != null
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
        .map(spec => VersionRow(spec.specId, specText(spec, columns), spec.specId == metadata.defaultSpecId)),
      sortOrders = metadata.sortOrders.asScala.toList
        .sortBy(_.orderId)
        .map(order =>
          VersionRow(order.orderId, orderText(order, columns), order.orderId == metadata.defaultSortOrderId)
        ),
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

  private def orderText(order: SortOrder, columns: ColumnIndex): String =
    if order.isUnsorted then "unsorted"
    else
      order.fields.asScala
        .map { field =>
          val source = columns.name(field.sourceId)
          val term = if field.transform.isIdentity then source else s"${field.transform.toString}($source)"
          s"$term ${field.direction.toString.toLowerCase(Locale.ROOT)} ${field.nullOrder.toString.toLowerCase(Locale.ROOT).replace('_', ' ')}"
        }
        .mkString(", ")

  /** The current schema's columns by field id: what a statistics blob names its columns by. */
  def columns(table: Table): List[ColumnHint] =
    val schema = table.schema
    val names = TypeUtil.indexNameById(schema.asStruct).asScala
    TypeUtil.indexById(schema.asStruct).asScala.toList.sortBy(_._1.intValue).map { (id, field) =>
      ColumnHint(Some(id.intValue), None, names(id), field.`type`.toString)
    }

  // ------------------------------------------------------------ Puffin

  /** A Puffin file's footer, read through the tool's [[Storage]] with iceberg-core's own reader.
    *
    * The last twelve bytes are read first and checked, as Parquet's are: a file that is not
    * Puffin is reported as such, not as whatever the JSON parser would make of its tail.
    */
  def puffin(storage: Storage, path: String, size: Option[Long]): PuffinFooter =
    val length = size.getOrElse(storage.length(path))
    val (footerSize, compressed) = puffinTail(storage, path, length)
    Using.resource(
      Puffin.read(StorageInputFile(storage, path, Some(length))).withFileSize(length).withFooterSize(footerSize).build()
    ) { reader =>
      val metadata = reader.fileMetadata
      PuffinFooter(
        fileSize = length,
        footerSize = footerSize,
        footerCompressed = compressed,
        properties = metadata.properties.asScala.toMap,
        blobs = metadata.blobs.asScala.toVector.zipWithIndex.map { (blob, i) =>
          PuffinBlob(
            ordinal = i,
            kind = blob.`type`,
            fields = blob.inputFields.asScala.toList.map(_.intValue),
            snapshotId = blob.snapshotId,
            sequenceNumber = blob.sequenceNumber,
            offset = blob.offset,
            length = blob.length,
            compression = Option(blob.compressionCodec),
            properties = blob.properties.asScala.toMap
          )
        }
      )
    }

  /** The footer's size and whether its payload is compressed, from the file's last twelve bytes:
    * the payload's size (four bytes, little-endian), the flags (four bytes, the first bit of the
    * first being "compressed"), the magic `PFA1`. The footer is the payload with a magic before
    * it and those twelve bytes after.
    */
  private def puffinTail(storage: Storage, path: String, length: Long): (Long, Boolean) =
    def corrupt(detail: String) = FailureException(Failure.Corrupt(path, detail))
    if length < 20 then throw corrupt(s"${length.toString} bytes: too short for a Puffin file")
    Using.resource(storage.open(path)) { stream =>
      stream.seek(length - 12)
      val tail = stream.readNBytes(12)
      val magic = new String(tail, 8, 4, StandardCharsets.US_ASCII)
      if magic != "PFA1" then
        throw corrupt(s"not a Puffin file: it ends in ${magic.map(c => if c.isControl then '.' else c)}, not PFA1")
      val payload = ByteBuffer.wrap(tail, 0, 4).order(ByteOrder.LITTLE_ENDIAN).getInt & 0xffffffffL
      (payload + 16, (tail(4) & 1) != 0)
    }

  // ------------------------------------------------------------ storage (R16)

  /** The table's location as storage lists it, against every file the metadata names.
    *
    * Named: the current `metadata.json` and the earlier ones its log keeps, every snapshot's
    * manifest list and manifests, every file those manifests list, statistics files — what
    * Iceberg's own orphan-file action counts as reachable. A path is matched by its path alone,
    * and its scheme and authority compared after: `s3a://` and `s3://` name one file, and taking
    * them for two would make every live file an orphan.
    */
  def storageReport(table: Table, storage: Storage, now: Instant, olderThan: Duration): StorageReport =
    val io = table.io
    val metadata = metadataOf(table)
    val named = mutable.LinkedHashMap.empty[String, String]
    def name(kind: String)(path: String): Unit = if path != null then named.getOrElseUpdate(path, kind): Unit
    name("metadata")(metadata.metadataFileLocation)
    ReachableFileUtil.metadataFileLocations(table, false).asScala.foreach(name("metadata"))
    ReachableFileUtil.manifestListLocations(table).asScala.foreach(name("manifest list"))
    metadata.partitionStatisticsFiles.asScala.map(_.path).foreach(name("partition statistics"))
    ReachableFileUtil.statisticsFilesLocations(table).asScala.foreach(name("statistics"))
    // Every manifest list, then every manifest, read in the worker pool: a table with a long
    // history has hundreds of each, and they were read one after another. Named in order after.
    val manifests =
      inWorkerPool(table.snapshots.asScala.toVector)(_.allManifests(io).asScala.toVector).flatten.distinctBy(_.path)
    manifests.foreach(manifest => name("manifest")(manifest.path))
    val listedBy = inWorkerPool(manifests) { manifest =>
      if manifest.content == ManifestContent.DELETES then
        Using.resource(ManifestFiles.readDeleteManifest(manifest, io, table.specs).select(Light))(
          _.asScala.toVector.map(file => "deletes" -> file.location)
        )
      else Using.resource(ManifestFiles.readPaths(manifest, io, table.specs))(_.asScala.toVector.map("data" -> _))
    }
    listedBy.foreach(_.foreach((kind, path) => name(kind)(path)))
    val root = StorageLocation(table.location)
    val prefix = root.path.stripSuffix("/") + "/"
    val listed = storage
      .list(table.location.stripSuffix("/") + "/")
      .map(info => StoredFile(info.path, info.size, info.modified.map(_.toEpochMilli)))
      .toVector
    val listedPaths = listed.map(file => StorageLocation(file.path).path).toSet
    // Only a Hadoop table has one, so it is named when present and not missing when absent.
    val hint = ReachableFileUtil.versionHintLocation(table)
    val byPath = named.toVector.map((path, kind) => StorageLocation(path).path -> NamedFile(kind, path)).toMap ++
      Option(StorageLocation(hint).path).filter(listedPaths).map(_ -> NamedFile("version hint", hint))
    val cutoff = now.minus(olderThan).toEpochMilli

    val matched = listed.map { file =>
      val at = StorageLocation(file.path)
      file -> byPath.get(at.path).map(found => found -> StorageLocation(found.path).sameStore(at))
    }
    val referenced = matched.collect { case (file, Some((_, true))) => file }
    val unnamed = matched.collect { case (file, None) => file }
    StorageReport(
      location = table.location,
      olderThanMs = olderThan.toMillis,
      checkedAtMs = now.toEpochMilli,
      listed = listed.size,
      listedBytes = listed.map(_.size).sum,
      referenced = referenced.size,
      referencedBytes = referenced.map(_.size).sum,
      orphans = unnamed.filter(_.modifiedMs.forall(_ < cutoff)).sortBy(_.path),
      recent = unnamed.filter(_.modifiedMs.exists(_ >= cutoff)).sortBy(_.path),
      missing = byPath.toVector
        .collect { case (path, file) if path.startsWith(prefix) && !listedPaths(path) => file }
        .sortBy(file => (file.kind, file.path)),
      outside = byPath.toVector.collect { case (path, file) if !path.startsWith(prefix) => file }.sortBy(_.path),
      mismatched = matched.collect { case (file, Some((found, false))) => file -> found }
    )

  /** A file's location taken apart, so two spellings of one file compare equal.
    *
    * `/tmp/wh/t`, `file:/tmp/wh/t` and `file:///tmp/wh/t` are one local file; `s3a://` and `s3n://`
    * are Hadoop's names for `s3://`.
    */
  private[iceberg] final case class StorageLocation(scheme: String, authority: String, path: String):
    def sameStore(other: StorageLocation): Boolean = scheme == other.scheme && authority == other.authority

  private[iceberg] object StorageLocation:
    /** Compiled once: a storage scan makes a location of every file it lists. */
    private val Slashes = java.util.regex.Pattern.compile("/{2,}")

    def apply(location: String): StorageLocation =
      val (scheme, rest) =
        if location.startsWith("file:") then ("file", location.stripPrefix("file:").replaceFirst("^//", ""))
        else
          val at = location.indexOf("://")
          if at > 0 then (location.take(at).toLowerCase(Locale.ROOT), location.drop(at + 1))
          else ("file", location)
      val (authority, path) =
        if scheme == "file" then ("", rest)
        else
          val withoutSlashes = rest.stripPrefix("//")
          val end = withoutSlashes.indexOf('/')
          if end < 0 then (withoutSlashes, "/") else (withoutSlashes.take(end), withoutSlashes.drop(end))
      val normalised = if scheme == "s3a" || scheme == "s3n" then "s3" else scheme
      new StorageLocation(
        normalised,
        authority,
        if path.contains("//") then Slashes.matcher(path).replaceAll("/") else path
      )

  // ------------------------------------------------------ R6 + R7: files, partitions

  /** The current snapshot's partitions, summed up, with Iceberg's matching of deletes to data
    * files (decision 6).
    *
    * Two reads, neither with column metrics — decoding them is most of what reading a manifest
    * costs. Scan planning yields each data file with the delete files that apply to it, which is
    * not worth re-deriving; it runs over the manifests in Iceberg's worker pool. The delete
    * manifests are then read on their own, because planning only mentions a delete file that
    * applies to something, and one that applies to nothing is exactly what a reader of this table
    * should see. Each file is added to its partition's sums and dropped.
    */
  def partitions(table: Table): PartitionIndex =
    val columns = ColumnIndex(table)
    val specs = table.specs.asScala.toMap.map((specId, spec) => specId.intValue -> specText(spec, columns))
    Option(table.currentSnapshot) match
      case None => PartitionIndex(None, specs, Vector.empty, Map.empty)
      case Some(snapshot) =>
        val sums = mutable.HashMap.empty[PartitionKey, Sum]
        def sumOf(file: ContentFile[?]): Sum =
          val spec = table.specs.get(file.specId)
          sums.getOrElseUpdate(keyOf(spec, file.partition), Sum(spec, file.partition, columns))
        val deletesOf = Map.newBuilder[String, List[String]]
        Using.resource(table.newScan().planFiles()) { tasks =>
          tasks.forEach { task =>
            sumOf(task.file).add(task.file)
            if !task.deletes.isEmpty then deletesOf += task.file.location -> task.deletes.asScala.toList.map(_.location)
          }
        }
        snapshot.deleteManifests(table.io).forEach { manifest =>
          Using.resource(ManifestFiles.readDeleteManifest(manifest, table.io, table.specs).select(Light))(
            _.forEach(file => sumOf(file).add(file))
          )
        }
        PartitionIndex(
          snapshotId = Some(snapshot.snapshotId),
          specs = specs,
          partitions = sums.values.map(_.summary).toVector.sortBy(p => (p.key.specId, p.label)),
          deletesOf = deletesOf.result()
        )

  /** One partition's sums, added to file by file. Its values are read once, from the first file. */
  private final class Sum(spec: PartitionSpec, tuple: StructLike, columns: ColumnIndex):
    private val (key, values) = partitionOf(spec, tuple, columns)
    private var data, positional, dvs, equality = 0
    private var records, bytes, positionDeletes, equalityDeletes = 0L

    def add(file: ContentFile[?]): Unit = file.content match
      case FileContent.DATA =>
        data += 1
        records += file.recordCount
        bytes += file.fileSizeInBytes
      case FileContent.EQUALITY_DELETES =>
        equality += 1
        equalityDeletes += file.recordCount
      case _ =>
        file match
          case delete: DeleteFile if ContentFileUtil.isDV(delete) => dvs += 1
          case _ => positional += 1
        positionDeletes += file.recordCount

    def summary: PartitionSummary =
      PartitionSummary(
        key,
        values,
        data,
        records,
        bytes,
        positional,
        dvs,
        equality,
        positionDeletes,
        equalityDeletes
      )

  /** Every column of a manifest entry's file but the column metrics: what planning reads. */
  private val Light: java.util.List[String] =
    (List(
      DataFile.CONTENT,
      DataFile.FILE_PATH,
      DataFile.FILE_FORMAT,
      DataFile.RECORD_COUNT,
      DataFile.FILE_SIZE,
      DataFile.KEY_METADATA,
      DataFile.SPLIT_OFFSETS,
      DataFile.EQUALITY_IDS,
      DataFile.SORT_ORDER_ID,
      DataFile.FIRST_ROW_ID,
      DataFile.REFERENCED_DATA_FILE,
      DataFile.CONTENT_OFFSET,
      DataFile.CONTENT_SIZE
    ).map(_.name) :+ DataFile.PARTITION_NAME).asJava

  /** One partition's live files, data and deletes, without their column metrics.
    *
    * Only the manifests that can hold it are read: those written under its spec whose partition
    * bounds include its values — Iceberg's own pruning, the way a query with a filter on the
    * partition is planned. A table appended to in small batches has manifests that each span
    * every partition, and then none can be skipped; they are read in the worker pool. Each entry
    * is matched to the partition by its tuple, so the pruning only decides how much is read.
    */
  def partitionFiles(table: Table, key: PartitionKey): PartitionFiles =
    val columns = ColumnIndex(table)
    val files = Option(table.currentSnapshot).fold(Vector.empty[FileRow]) { snapshot =>
      val spec = table.specs.get(key.specId)
      val wanted = candidates(table, snapshot, spec, key.tuple)
      inWorkerPool(wanted) { manifest =>
        Using.resource(reader(table, manifest, spec, key.tuple).select(Light))(
          _.iterator.asScala.toVector.map(fileRow(table, columns, _, Some(manifest.path)))
        )
      }.flatten
    }
    PartitionFiles(key, files.sortBy(file => (file.content.isDelete, file.path)))

  /** One file's column metrics, from the manifest that lists it: read when it is selected.
    *
    * A manifest is Avro, read entry by entry; the read stops at the file and keeps nothing of
    * the entries before it. Kept per file, not per manifest: that would make the next file of
    * the same manifest free, but hold the metrics of every file it lists — tens of thousands, in
    * a partition of a hundred thousand files.
    */
  def fileMetrics(
      table: Table,
      manifestPath: String,
      key: PartitionKey,
      path: String
  ): List[ColumnMetrics] =
    val columns = ColumnIndex(table)
    val spec = table.specs.get(key.specId)
    Option(table.currentSnapshot)
      .flatMap(_.allManifests(table.io).asScala.find(_.path == manifestPath))
      .flatMap { manifest =>
        Using.resource(reader(table, manifest, spec, key.tuple))(
          _.iterator.asScala.find(_.location == path).map(metricsOf(_, columns))
        )
      }
      .getOrElse(Nil)

  /** The current snapshot's manifests that can hold a partition: written under its spec, with
    * partition bounds that include its values. All of that spec's, if its values cannot be put
    * into a filter.
    */
  private def candidates(table: Table, snapshot: Snapshot, spec: PartitionSpec, tuple: PartitionTuple) =
    val ofSpec = snapshot.allManifests(table.io).asScala.toVector.filter(_.partitionSpecId == spec.specId)
    Try(ManifestEvaluator.forPartitionFilter(partitionFilter(spec, tuple), spec, true))
      .fold(_ => ofSpec, evaluator => ofSpec.filter(evaluator.eval))

  /** Each of the partition's fields equal to its value, or null. */
  private def partitionFilter(spec: PartitionSpec, tuple: PartitionTuple): Expression =
    spec.fields.asScala.toList.zip(tuple.values).foldLeft[Expression](Expressions.alwaysTrue()) {
      case (filter, (field, value)) =>
        Expressions.and(
          filter,
          if value == null then Expressions.isNull[Any](field.name) else Expressions.equal[Any](field.name, value)
        )
    }

  /** A manifest's live entries that are in the partition: matched by tuple, as Iceberg matches. */
  private def reader(table: Table, manifest: ManifestFile, spec: PartitionSpec, tuple: PartitionTuple) =
    val partition = PartitionData(spec.partitionType)
    tuple.values.zipWithIndex.foreach((value, i) => partition.set(i, value))
    val only = PartitionSet.create(table.specs)
    only.add(spec.specId, partition): Unit
    val opened: ManifestReader[? <: ContentFile[?]] =
      if manifest.content == ManifestContent.DELETES then
        ManifestFiles.readDeleteManifest(manifest, table.io, table.specs)
      else ManifestFiles.read(manifest, table.io, table.specs)
    opened.filterPartitions(only)

  /** `f` over every item in Iceberg's worker pool, in order. Interrupting the caller cancels
    * every item still running, which is how a load moved away from stops.
    */
  private def inWorkerPool[A, B](items: Vector[A])(f: A => B): Vector[B] =
    if items.size < 2 then items.map(f)
    else
      val tasks = items.map(item => (() => f(item)): java.util.concurrent.Callable[B])
      ThreadPools.getWorkerPool.invokeAll(tasks.asJava).asScala.toVector.map { future =>
        try future.get
        catch case failed: java.util.concurrent.ExecutionException => throw failed.getCause
      }

  /** `day(event_ts), identity(country)`, as `describe` prints a spec's fields. */
  private def specText(spec: PartitionSpec, columns: ColumnIndex): String =
    if spec.isUnpartitioned then "unpartitioned"
    else
      spec.fields.asScala.map(field => s"${field.transform.toString}(${columns.name(field.sourceId)})").mkString(", ")

  /** A file as a manifest lists it, without its column metrics: those are read on their own, for
    * the one file selected (`fileMetrics`).
    */
  private def fileRow(
      table: Table,
      columns: ColumnIndex,
      file: ContentFile[?],
      manifest: Option[String] = None
  ): FileRow =
    val spec = table.specs.get(file.specId)
    val (key, values) = partitionOf(spec, file.partition, columns)
    val delete = file match
      case deleteFile: DeleteFile => Some(deleteFile)
      case _ => None
    FileRow(
      content = file.content match
        case FileContent.DATA => Content.Data
        case FileContent.EQUALITY_DELETES => Content.EqualityDeletes
        case FileContent.POSITION_DELETES =>
          if delete.exists(ContentFileUtil.isDV) then Content.DeletionVector else Content.PositionDeletes
        // The enum also names manifests (`DATA_MANIFEST`, `DELETE_MANIFEST`); no scan yields one.
        case other => throw IllegalStateException(s"not a content file: ${other.name}")
      ,
      path = file.location,
      format = file.format.toString.toLowerCase(Locale.ROOT),
      partition = key,
      partitionValues = values,
      recordCount = file.recordCount,
      fileSizeInBytes = file.fileSizeInBytes,
      columns = Nil,
      encrypted = file.keyMetadata != null,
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

  /** A partition's key: its spec, and its values copied out of the struct — a reader reuses the
    * one it hands out for the next file, strings as Avro's mutable `Utf8` included.
    */
  private def keyOf(spec: PartitionSpec, tuple: StructLike): PartitionKey =
    PartitionKey(
      spec.specId,
      PartitionTuple(spec.javaClasses.toVector.zipWithIndex.map { (javaClass, i) =>
        tuple.get(i, javaClass.asInstanceOf[Class[Any]]) match
          case text: CharSequence => text.toString
          case bytes: ByteBuffer => ByteBuffer.wrap(org.apache.iceberg.util.ByteBuffers.toByteArray(bytes))
          case other => other
      })
    )

  /** A partition's key, and its values spelled out field by field. */
  private def partitionOf(spec: PartitionSpec, tuple: StructLike, columns: ColumnIndex) =
    val types = spec.partitionType.fields.asScala
    val classes = spec.javaClasses
    val values = spec.fields.asScala.toList.zipWithIndex.map { (field, i) =>
      // A Transform's value type is only known at runtime; `partitionToPath` does the same cast.
      val transform = field.transform.asInstanceOf[Transform[Any, Any]]
      val value = tuple.get(i, classes(i).asInstanceOf[Class[Any]])
      PartitionValue(
        field.name,
        field.transform.toString,
        columns.name(field.sourceId),
        transform.toHumanString(types(i).`type`, value)
      )
    }
    keyOf(spec, tuple) -> values

  /** One entry per column the file has any metric for, in field-id order. */
  private def metricsOf(file: ContentFile[?], columns: ColumnIndex): List[ColumnMetrics] =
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

  /** A bound as Iceberg prints a value of its type: timestamps as timestamps, binary as base64.
    *
    * Falls back to the size for a type whose bounds are not single values — a `variant`'s are a
    * serialized map of its own — rather than failing the whole file over one cell.
    */
  private def human(fieldType: Type, buffer: ByteBuffer): String =
    Try(
      Transforms.identity[Any]().toHumanString(fieldType, Conversions.fromByteBuffer[Any](fieldType, buffer.duplicate))
    )
      .getOrElse(s"${buffer.remaining} bytes")

  /** Names and types by field id, across every schema the table has had.
    *
    * A file keeps the field ids it was written with, so a column renamed since is found under
    * its new name and one dropped since is found in an older schema — which is why the lookup
    * is by id and never by name.
    */
  private final class ColumnIndex(table: Table):
    private val schemas = table.schemas.asScala.values.toList.sortBy(_.schemaId) :+ table.schema
    private val fields = schemas.flatMap(schema => TypeUtil.indexById(schema.asStruct).asScala).toMap
    private val names = schemas.flatMap(schema => TypeUtil.indexNameById(schema.asStruct).asScala).toMap
    private val current = table.schema

    def name(fieldId: Int): String = names.getOrElse(Integer.valueOf(fieldId), s"#$fieldId")
    def typeOf(fieldId: Int): Option[Type] = fields.get(Integer.valueOf(fieldId)).map(_.`type`)
    def isDropped(fieldId: Int): Boolean = current.findField(fieldId) == null
