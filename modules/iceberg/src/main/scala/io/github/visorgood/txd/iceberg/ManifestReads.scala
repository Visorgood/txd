// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{Failure, FailureException}
import org.apache.avro.Schema as AvroSchema
import org.apache.avro.file.DataFileStream
import org.apache.avro.generic.{GenericDatumReader, GenericRecord}
import org.apache.iceberg.{
  ContentFile,
  DataFile,
  ManifestContent,
  ManifestFile,
  ManifestFiles,
  ManifestReader,
  SnapshotChanges
}

import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Manifest lists and manifests: what a snapshot wrote, and what one manifest says of each file.
  * I/O: each read opens a file of the table's.
  */
object ManifestReads:

  /** Every column of a manifest entry's file but the column metrics: what is read when a file is
    * listed, not checked. Decoding the metrics is most of what reading a manifest costs.
    */
  private[iceberg] val Light: java.util.List[String] =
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

  /** A manifest's reader: of data files or of delete files, as the manifest says it holds. */
  private[iceberg] def open(context: TableContext, manifest: ManifestFile): ManifestReader[? <: ContentFile[?]] =
    if manifest.content == ManifestContent.DELETES then
      ManifestFiles.readDeleteManifest(manifest, context.io, context.specs)
    else ManifestFiles.read(manifest, context.io, context.specs)

  /** The current snapshot's manifest list, or nothing for a table never written to. */
  def current(context: TableContext): Option[ManifestList] =
    context.current.map { snapshot =>
      ManifestList(
        snapshotId = snapshot.snapshotId,
        location = Option(snapshot.manifestListLocation),
        manifests = snapshot.allManifests(context.io).asScala.toVector.map(Decode.manifest(context, _))
      )
    }

  /** One snapshot in full: every summary key, what it added and removed, and its manifests.
    *
    * The changed files come from the manifests the snapshot itself wrote, through Iceberg's
    * `SnapshotChanges` – which reads each of them whole: after a commit that merged manifests,
    * every merged one. The manifest list is the snapshot's own file.
    */
  def snapshot(context: TableContext, snapshotId: Long): SnapshotDetail =
    val table = context.table
    val snapshot = Option(table.snapshot(snapshotId))
      .getOrElse(
        throw FailureException(Failure.Corrupt(table.name, s"no snapshot $snapshotId in its metadata: expired"))
      )
    val changes = SnapshotChanges.builderFor(table).snapshot(snapshot).build()
    def rows(files: java.lang.Iterable[? <: ContentFile[?]]) = files.asScala.toVector.map(Decode.file(context, _))
    SnapshotDetail(
      row = Decode.snapshot(snapshot, MetadataReads.refsBySnapshot(context)),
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
      manifests = snapshot.allManifests(context.io).asScala.toVector.map(Decode.manifest(context, _))
    )

  /** Every entry of one manifest of the current snapshot, tombstones included, with its status.
    *
    * Iceberg's reader yields the live files and keeps the entries themselves to itself – its
    * `entries()` is package-private – so the manifest is also read as the Avro file it is
    * ([[AvroEntries]]). Both reads leave the column metrics out.
    */
  def entries(context: TableContext, path: String): Vector[ManifestEntryRow] =
    val manifest = context.current.toList
      .flatMap(_.allManifests(context.io).asScala)
      .find(_.path == path)
      .getOrElse(throw FailureException(Failure.Corrupt(context.name, s"no manifest $path in its current snapshot")))
    val live = Using.resource(open(context, manifest).select(Light))(_.asScala.toVector.map(Decode.file(context, _)))
    // An encrypted manifest is not plain Avro: its live files are all there is to show.
    if Option(manifest.keyMetadata).isDefined then
      live.map { row =>
        ManifestEntryRow(
          status = ManifestEntryRow.Status.Live,
          snapshotId = None,
          dataSequenceNumber = row.dataSequenceNumber,
          fileSequenceNumber = row.fileSequenceNumber,
          path = row.path,
          content = row.content,
          records = Some(row.recordCount),
          size = Some(row.size),
          file = Some(row)
        )
      }
    else AvroEntries.read(context, manifest, live.map(row => row.ref -> row).toMap)

  /** A manifest read as the Avro file it is, by the field names the spec gives: `status`,
    * `snapshot_id`, `sequence_number`, `data_file`. A null snapshot or sequence number is
    * inherited from the manifest, as the spec says to read it: a commit leaves them out for the
    * files it adds.
    */
  private object AvroEntries:

    /** The column-metric fields of a manifest's `data_file`, which an entry's listing never shows. */
    private val MetricFields =
      Set("column_sizes", "value_counts", "null_value_counts", "nan_value_counts", "lower_bounds", "upper_bounds")

    /** `live` is by [[FileRow.ref]]: the deletion vectors of one Puffin file are entries of their own. */
    def read(context: TableContext, manifest: ManifestFile, live: Map[String, FileRow]): Vector[ManifestEntryRow] =
      val reader = GenericDatumReader[GenericRecord]()
      Using.resource(DataFileStream(context.io.newInputFile(manifest.path, manifest.length).newStream(), reader)) {
        stream =>
          reader.setExpected(withoutMetrics(stream.getSchema))
          stream.iterator.asScala.toVector.map(entry(manifest, live, _))
      }

    private def entry(manifest: ManifestFile, live: Map[String, FileRow], entry: GenericRecord): ManifestEntryRow =
      val file = entry.get("data_file").asInstanceOf[GenericRecord]
      val status = long(entry, "status") match
        case Some(0) => ManifestEntryRow.Status.Existing
        case Some(1) => ManifestEntryRow.Status.Added
        case Some(2) => ManifestEntryRow.Status.Deleted
        case other => ManifestEntryRow.Status.Unknown(other)
      val added = status == ManifestEntryRow.Status.Added
      val path = file.get("file_path").toString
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
        fileSequenceNumber = long(entry, "file_sequence_number").orElse(Option.when(added)(manifest.sequenceNumber)),
        path = path,
        content = content,
        records = long(file, "record_count"),
        // A deletion vector is its blob, not the Puffin file that holds it and others.
        size = Option
          .when(content == Content.DeletionVector)(long(file, "content_size_in_bytes"))
          .flatten
          .orElse(long(file, "file_size_in_bytes")),
        file =
          if status == ManifestEntryRow.Status.Deleted then None
          else live.get(FileRow.ref(path, long(file, "content_offset")))
      )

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
              record(
                file,
                file.getFields.asScala.toList.filterNot(f => MetricFields(f.name)).map(f => copy(f, f.schema))
              )
            )
        }
      )

    /** A numeric field of an Avro record, absent when the schema has no such field – a v1
      * manifest has no sequence numbers – or when its value is null.
      */
    private def long(record: GenericRecord, name: String): Option[Long] =
      Option(record.getSchema.getField(name))
        .flatMap(_ => Option(record.get(name)))
        .collect { case n: java.lang.Number => n.longValue }
