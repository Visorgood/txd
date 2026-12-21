// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{Failure, FailureException}
import org.apache.iceberg.io.FileIO
import org.apache.iceberg.types.{Type, TypeUtil}
import org.apache.iceberg.util.ThreadPools
import org.apache.iceberg.{HasTableOperations, MetadataColumns, PartitionSpec, Snapshot, Table, TableMetadata}

import java.util.concurrent.ExecutorService
import scala.jdk.CollectionConverters.*

/** One opened table, and what every read of it shares: its metadata, every schema's columns by
  * field id, its specs, and the pool its manifests are read in.
  *
  * Built once per table ([[IcebergTable.context]]), not once per read: the column index walks
  * every schema the table has had, and a table with hundreds of them paid for that on every file
  * selected. The environment the reads take explicitly, as the nodes take their loads – the
  * Reader pattern, with the reader passed by hand.
  *
  * Pure: everything here is derived from metadata already in memory. The table is the catalog's
  * snapshot of it, which nothing refreshes; a table reloaded is a new context.
  */
final class TableContext(val table: Table, val pool: ExecutorService = ThreadPools.getWorkerPool):

  /** What `metadata.json` holds, much of which `Table` itself does not expose. Every table a
    * catalog loads reaches it through its operations.
    */
  lazy val metadata: TableMetadata = table match
    case withOperations: HasTableOperations => withOperations.operations.current
    case other =>
      throw FailureException(
        Failure.Unsupported("Iceberg table class", other.getClass.getName, List("a table with table operations"))
      )

  lazy val columns: ColumnIndex = ColumnIndex(table)

  /** The newest metadata file of the table's directory, when the table was opened at an older
    * one by its path.
    */
  lazy val newerMetadata: Option[String] = table match
    case withOperations: HasTableOperations =>
      withOperations.operations match
        case pinned: IcebergPath.PinnedOperations => pinned.newer
        case _ => None
    case _ => None

  def name: String = table.name
  def io: FileIO = table.io
  def specs: java.util.Map[Integer, PartitionSpec] = table.specs
  def spec(id: Int): PartitionSpec = table.specs.get(id)
  def current: Option[Snapshot] = Option(table.currentSnapshot)

/** Names and types by field id, across every schema the table has had.
  *
  * A file keeps the field ids it was written with, so a column renamed since is found under its
  * new name and one dropped since is found in an older schema – which is why the lookup is by id
  * and never by name.
  */
private[iceberg] final class ColumnIndex(table: Table):
  private val schemas = table.schemas.asScala.values.toList.sortBy(_.schemaId) :+ table.schema
  // The columns no schema lists that files still keep metrics for: a position-delete file's
  // `file_path` and `pos`, and v3's row lineage.
  private val reserved = List(
    MetadataColumns.DELETE_FILE_PATH,
    MetadataColumns.DELETE_FILE_POS,
    MetadataColumns.ROW_ID,
    MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER
  ).map(field => Integer.valueOf(field.fieldId) -> field).toMap
  private val fields =
    reserved ++ schemas.flatMap(schema => TypeUtil.indexById(schema.asStruct).asScala).toMap
  private val names =
    reserved.view.mapValues(_.name).toMap ++ schemas.flatMap(schema => TypeUtil.indexNameById(schema.asStruct).asScala)
  private val current = table.schema

  def name(fieldId: Int): String = names.getOrElse(Integer.valueOf(fieldId), s"#$fieldId")
  def typeOf(fieldId: Int): Option[Type] = fields.get(Integer.valueOf(fieldId)).map(_.`type`)
  def isDropped(fieldId: Int): Boolean =
    !reserved.contains(Integer.valueOf(fieldId)) && Option(current.findField(fieldId)).isEmpty
