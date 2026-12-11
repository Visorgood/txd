// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{CatalogEntry, CatalogRef, TableName}
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.catalog.{Catalog, Namespace, SupportsNamespaces, TableIdentifier}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.rest.RESTCatalog
import org.apache.iceberg.transforms.{Transform, Transforms}
import org.apache.iceberg.types.{Conversions, Type, TypeUtil}
import org.apache.iceberg.util.ContentFileUtil
import org.apache.iceberg.{
  ContentFile,
  DeleteFile,
  FileContent,
  HasTableOperations,
  ManifestFiles,
  PartitionSpec,
  SnapshotRef,
  StructLike,
  Table
}

import java.nio.ByteBuffer
import java.nio.file.{Files, Path}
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

  private def layoutOf(table: Table): TableLayout =
    // formatVersion, uuid and lastUpdatedMillis live on TableMetadata, which `Table` itself does
    // not expose; every catalog-loaded table implements HasTableOperations to reach it.
    val metadata = table match
      case withOperations: HasTableOperations => withOperations.operations.current
      case other =>
        throw IllegalStateException(s"${other.getClass.getName} does not expose TableMetadata")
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
    // A snapshot does not know which refs point at it, so invert the table's ref map once.
    val refsBySnapshot = table.refs.asScala.toList
      .groupMap((_, ref) => ref.snapshotId)((name, _) => name)
      .view
      .mapValues(_.sorted)
      .toMap

    table.snapshots.asScala.toList
      .map { snapshot =>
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
          refs = refsBySnapshot.getOrElse(snapshot.snapshotId, Nil)
        )
      }
      .sortBy(row => (row.timestampMs, row.sequenceNumber))
      .reverse

  // ------------------------------------------------------ R6 + R7: files, partitions

  /** Every live content file of the current snapshot, with its metrics.
    *
    * Two reads. Scan planning yields each data file with the delete files that apply to it —
    * Iceberg's own matching, by partition, sequence number and referenced file, which is not
    * worth re-deriving. The delete manifests are then read on their own, because planning only
    * mentions a delete file that applies to something, and one that applies to nothing is
    * exactly what a reader of this table should see.
    *
    * Everything is held in memory, column metrics included: fine for thousands of files, not
    * for millions. Reading manifest by manifest, on demand, is the fix when it is needed.
    */
  def files(catalog: Catalog, id: TableIdentifier): TableFiles = files(catalog.loadTable(id))

  def files(table: Table): TableFiles =
    val columns = ColumnIndex(table)
    val specs = table.specs.asScala.toMap.map((specId, spec) => specId.intValue -> specText(spec, columns))
    Option(table.currentSnapshot) match
      case None => TableFiles(None, specs, Vector.empty, Map.empty)
      case Some(snapshot) =>
        val planned = Using.resource(table.newScan().includeColumnStats().planFiles()) { tasks =>
          // Converted while iterating: what a reader yields is only guaranteed until the next
          // element, and our own values hold no reference back into Iceberg.
          tasks.asScala.toVector.map(task =>
            fileRow(table, columns, task.file) -> task.deletes.asScala.toList.map(_.location)
          )
        }
        val deletes = snapshot.deleteManifests(table.io).asScala.toVector.flatMap { manifest =>
          Using.resource(ManifestFiles.readDeleteManifest(manifest, table.io, table.specs)) {
            _.asScala.toVector.map(fileRow(table, columns, _))
          }
        }
        TableFiles(
          snapshotId = Some(snapshot.snapshotId),
          specs = specs,
          files = planned.map(_._1) ++ deletes,
          deletesOf = planned.collect { case (file, applied) if applied.nonEmpty => file.path -> applied }.toMap
        )

  /** `day(event_ts), identity(country)`, as `describe` prints a spec's fields. */
  private def specText(spec: PartitionSpec, columns: ColumnIndex): String =
    if spec.isUnpartitioned then "unpartitioned"
    else
      spec.fields.asScala.map(field => s"${field.transform.toString}(${columns.name(field.sourceId)})").mkString(", ")

  private def fileRow(table: Table, columns: ColumnIndex, file: ContentFile[?]): FileRow =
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
      format = file.format.toString.toLowerCase,
      partition = key,
      partitionValues = values,
      recordCount = file.recordCount,
      fileSizeInBytes = file.fileSizeInBytes,
      columns = metricsOf(file, columns),
      encrypted = file.keyMetadata != null,
      splitOffsets = Option(file.splitOffsets).map(_.asScala.toList.map(_.longValue)).getOrElse(Nil),
      equalityIds = Option(file.equalityFieldIds).map(_.asScala.toList.map(_.intValue)).getOrElse(Nil),
      sortOrderId = Option(file.sortOrderId).map(_.intValue),
      dataSequenceNumber = Option(file.dataSequenceNumber).map(_.longValue),
      fileSequenceNumber = Option(file.fileSequenceNumber).map(_.longValue),
      firstRowId = Option(file.firstRowId).map(_.longValue),
      referencedDataFile = delete.flatMap(file => Option(file.referencedDataFile)),
      contentOffset = delete.flatMap(file => Option(file.contentOffset)).map(_.longValue),
      contentSizeInBytes = delete.flatMap(file => Option(file.contentSizeInBytes)).map(_.longValue)
    )

  /** The partition tuple, keyed by Iceberg's path and spelled out field by field. */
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
    PartitionKey(spec.specId, spec.partitionToPath(tuple)) -> values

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
