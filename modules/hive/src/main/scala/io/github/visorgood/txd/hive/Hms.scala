// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.hive

import org.apache.thrift.protocol.{
  TBinaryProtocol,
  TField,
  TList,
  TMessage,
  TMessageType,
  TProtocol,
  TProtocolUtil,
  TStruct,
  TType
}
import org.apache.thrift.transport.TSocket
import org.apache.thrift.{TApplicationException, TConfiguration}

import java.net.URI
import java.util.Locale

/** A table as the metastore describes it: the little of Hive's `Table` struct txd reads.
  *
  * `parameters` is where every table format that registers in the metastore keeps its own: an
  * Iceberg table its `table_type` and the `metadata_location` of its current version.
  */
final case class HmsTable(
    database: String,
    name: String,
    /** Hive's own: `EXTERNAL_TABLE`, `MANAGED_TABLE`, `VIRTUAL_VIEW`. */
    tableType: Option[String],
    /** The storage descriptor's: the table's directory. */
    location: Option[String],
    parameters: Map[String, String]
):
  /** `iceberg` where the table is Iceberg's, by its `table_type`, as Iceberg's own `HiveCatalog`
    * tells; otherwise the Spark provider that wrote it (`delta`, `parquet`, …), or `hive`.
    */
  def format: String =
    if parameters.get(HmsTable.TableType).exists(_.equalsIgnoreCase(HmsTable.Iceberg)) then "iceberg"
    else parameters.get(HmsTable.Provider).map(_.toLowerCase(Locale.ROOT)).getOrElse("hive")

  def metadataLocation: Option[String] = parameters.get(HmsTable.MetadataLocation).filter(_.nonEmpty)

object HmsTable:
  // Iceberg's `BaseMetastoreTableOperations`: the keys its catalogs for Hive write and read.
  val TableType = "table_type"
  val Iceberg = "ICEBERG"
  val MetadataLocation = "metadata_location"
  // Spark's `HiveExternalCatalog`: the data source a table written by Spark is read with.
  val Provider = "spark.sql.sources.provider"

/** What the metastore threw, by the exception its API declares: `MetaException`,
  * `NoSuchObjectException`, `UnknownDBException`, `InvalidOperationException`.
  */
final class HmsException(val kind: String, message: String) extends RuntimeException(s"$kind: $message")

/** The calls of Hive Metastore's Thrift API that txd makes, written by hand over Thrift's binary
  * protocol: databases, the tables in one, and tables by name. Nothing that writes.
  *
  * By hand, not Hive's generated client, because the API changed under it: Hive 2.3 added
  * `get_table_req` and `get_table_objects_by_name_req`, and Hive 4 dropped the calls they replace,
  * `get_table` and `get_table_objects_by_name`. Hive's client of one version calls one set, and so
  * reaches only the metastores of its side of the change – Iceberg builds against 2.3.10, which
  * calls the old ones. This client calls the new ones, and the old where the metastore does not
  * know them (`TApplicationException.UNKNOWN_METHOD`), so one client reads every metastore from
  * 2.x to 4.x.
  *
  * Of each struct only what txd reads is decoded; every other field is skipped by its type, as
  * Thrift lets a reader do, so fields added by later versions cost nothing. One connection, one
  * call at a time: a Thrift socket is not shared between threads, so [[HiveConnection]] calls it
  * under a lock.
  */
final class HmsClient private (socket: TSocket) extends AutoCloseable:
  private val protocol: TProtocol = TBinaryProtocol(socket)
  private var sequence = 0
  // Set by the first call the metastore does not know: it is older than Hive 2.3.
  private var legacy = false

  def databases(): List[String] =
    call("get_all_databases", HmsClient.Throws.Meta)(_ => ())(readStrings)

  def tableNames(database: String): List[String] =
    call("get_all_tables", HmsClient.Throws.Meta)(writeString(_, 1, database))(readStrings)

  /** One table, or none where the metastore has no such table. */
  def table(database: String, name: String): Option[HmsTable] =
    try
      Some(
        fallingBack(
          call("get_table_req", HmsClient.Throws.Table)(request(_) { p =>
            writeString(p, 1, database)
            writeString(p, 2, name)
          })(p => only(p, 1)(readTable)),
          call("get_table", HmsClient.Throws.Table) { p =>
            writeString(p, 1, database)
            writeString(p, 2, name)
          }(readTable)
        )
      )
    catch case missing: HmsException if missing.kind == "NoSuchObjectException" => None

  /** The tables of these names in a database, in batches the metastore answers in one call each.
    * A name it has no table of is left out.
    */
  def tables(database: String, names: List[String]): List[HmsTable] =
    names.grouped(HmsClient.Batch).toList.flatMap { batch =>
      fallingBack(
        call("get_table_objects_by_name_req", HmsClient.Throws.Tables)(request(_) { p =>
          writeString(p, 1, database)
          writeStrings(p, 2, batch)
        })(p => only(p, 1)(readList(_)(readTable))),
        call("get_table_objects_by_name", HmsClient.Throws.Tables) { p =>
          writeString(p, 1, database)
          writeStrings(p, 2, batch)
        }(readList(_)(readTable))
      )
    }

  def close(): Unit = socket.close()

  /** The call Hive 2.3 and later know; the one it replaced on a metastore that does not. */
  private def fallingBack[A](current: => A, old: => A): A =
    if legacy then old
    else
      try current
      catch
        case unknown: TApplicationException if unknown.getType == TApplicationException.UNKNOWN_METHOD =>
          legacy = true
          old

  /** One call: its arguments written as the struct `<method>_args`, the reply read as the struct
    * `<method>_result` – the value in field 0, or one of the exceptions the call declares, by
    * field id.
    */
  private def call[A](method: String, throws: Map[Short, String])(args: TProtocol => Unit)(value: TProtocol => A): A =
    sequence += 1
    protocol.writeMessageBegin(TMessage(method, TMessageType.CALL, sequence))
    protocol.writeStructBegin(TStruct(s"${method}_args"))
    args(protocol)
    protocol.writeFieldStop()
    protocol.writeStructEnd()
    protocol.writeMessageEnd()
    protocol.getTransport.flush()

    val reply = protocol.readMessageBegin()
    if reply.`type` == TMessageType.EXCEPTION then
      val failed = TApplicationException.readFrom(protocol)
      protocol.readMessageEnd()
      throw failed
    if reply.seqid != sequence then
      throw TApplicationException(TApplicationException.BAD_SEQUENCE_ID, s"$method: reply out of sequence")
    var result: Option[A] = None
    var failure: Option[HmsException] = None
    readStruct(protocol) {
      case (0, _) => result = Some(value(protocol))
      case (id, TType.STRUCT) if throws.contains(id) =>
        failure = Some(HmsException(throws(id), only(protocol, 1)(_.readString())))
    }
    protocol.readMessageEnd()
    failure.foreach(throw _)
    result.getOrElse(throw TApplicationException(TApplicationException.MISSING_RESULT, s"$method: no result"))

  /** A `GetTableRequest` or `GetTablesRequest`, the one argument of the `_req` calls. */
  private def request(p: TProtocol)(fields: TProtocol => Unit): Unit =
    p.writeFieldBegin(TField("req", TType.STRUCT, 1))
    p.writeStructBegin(TStruct("request"))
    fields(p)
    p.writeFieldStop()
    p.writeStructEnd()
    p.writeFieldEnd()

  private def writeString(p: TProtocol, id: Short, value: String): Unit =
    p.writeFieldBegin(TField("", TType.STRING, id))
    p.writeString(value)
    p.writeFieldEnd()

  private def writeStrings(p: TProtocol, id: Short, values: List[String]): Unit =
    p.writeFieldBegin(TField("", TType.LIST, id))
    p.writeListBegin(TList(TType.STRING, values.size))
    values.foreach(p.writeString)
    p.writeListEnd()
    p.writeFieldEnd()

  private def readTable(p: TProtocol): HmsTable =
    var database, name = ""
    var tableType, location = Option.empty[String]
    var parameters = Map.empty[String, String]
    readStruct(p) {
      case (1, TType.STRING) => name = p.readString()
      case (2, TType.STRING) => database = p.readString()
      case (7, TType.STRUCT) => location = Some(only(p, 2)(_.readString()))
      case (9, TType.MAP) => parameters = readStringMap(p)
      case (12, TType.STRING) => tableType = Some(p.readString())
    }
    HmsTable(database, name, tableType, location.filter(_.nonEmpty), parameters)

  private def readStrings(p: TProtocol): List[String] = readList(p)(_.readString())

  private def readList[A](p: TProtocol)(element: TProtocol => A): List[A] =
    val list = p.readListBegin()
    val values = List.fill(list.size)(element(p))
    p.readListEnd()
    values

  private def readStringMap(p: TProtocol): Map[String, String] =
    val map = p.readMapBegin()
    val entries = List.fill(map.size)(p.readString() -> p.readString())
    p.readMapEnd()
    entries.toMap

  /** A struct, each field handed to `field` by its id and type where it takes it, skipped where not. */
  private def readStruct(p: TProtocol)(field: PartialFunction[(Short, Byte), Unit]): Unit =
    p.readStructBegin()
    var next = p.readFieldBegin()
    while next.`type` != TType.STOP do
      val key = (next.id, next.`type`)
      if field.isDefinedAt(key) then field(key) else TProtocolUtil.skip(p, next.`type`)
      p.readFieldEnd()
      next = p.readFieldBegin()
    p.readStructEnd()

  /** One field of a struct, by its id, and the rest skipped. */
  private def only[A](p: TProtocol, id: Short)(read: TProtocol => A): A =
    var value = Option.empty[A]
    readStruct(p) { case (`id`, _) => value = Some(read(p)) }
    value.getOrElse(throw TApplicationException(TApplicationException.MISSING_RESULT, s"field ${id.toString} missing"))

object HmsClient:

  /** Tables asked for by name in one call: Hive's own client asks for 300 at most. */
  val Batch = 100

  /** The exceptions each call declares, by the field id of its result struct. */
  private object Throws:
    val Meta: Map[Short, String] = Map((1: Short) -> "MetaException")
    val Table: Map[Short, String] = Meta + ((2: Short) -> "NoSuchObjectException")
    val Tables: Map[Short, String] =
      Meta + ((2: Short) -> "InvalidOperationException") + ((3: Short) -> "UnknownDBException")

  /** Connected to one metastore at `thrift://host:port`, over a plain socket. */
  def connect(uri: URI, connectMillis: Int, readMillis: Int): HmsClient =
    val socket =
      TSocket(TConfiguration(), uri.getHost, if uri.getPort < 0 then 9083 else uri.getPort, readMillis, connectMillis)
    socket.open()
    HmsClient(socket)
