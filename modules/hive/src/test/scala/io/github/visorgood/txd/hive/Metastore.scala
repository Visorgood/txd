// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.hive

import org.apache.hadoop.hive.metastore.api.{
  AlreadyExistsException,
  GetTableResult,
  GetTablesResult,
  NoSuchObjectException,
  SerDeInfo,
  StorageDescriptor,
  ThriftHiveMetastore,
  Table as HiveTable
}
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
import org.apache.thrift.server.{TServer, TThreadPoolServer}
import org.apache.thrift.transport.{TServerSocket, TSocket}
import org.apache.thrift.{TApplicationException, TProcessor}

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.net.URI
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/** A Hive Metastore in the JVM, for tests: Hive 4.1's own generated server – its `Processor`,
  * its structs on the wire – over a handful of tables, so the client is checked against Hive's
  * code rather than more of its own.
  *
  * `legacy` stands in for a metastore older than Hive 2.3: it does not know the `_req` calls, and
  * answers the old ones, as Hive 2.1 does – by hand here, since Hive 4's classes no longer have
  * them, but with Hive's own `Table` struct written on the wire.
  */
final class Metastore private (server: TServer, socket: Metastore.Socket):
  val calls: ConcurrentLinkedQueue[String] = ConcurrentLinkedQueue()
  def port: Int = socket.getServerSocket.getLocalPort
  def uri: URI = URI.create(s"thrift://localhost:${port.toString}")
  def called: List[String] = calls.asScala.toList

  /** Its connections closed, as a metastore that restarted has them: it listens on. */
  def dropConnections(): Unit = socket.accepted.forEach(_.close())

  /** The connections it has taken so far. */
  def connections: Int = socket.accepted.size

  /** Gone, as a metastore that stopped is: its connections closed with it. */
  def close(): Unit =
    server.stop()
    socket.close()
    socket.accepted.forEach(_.close())

object Metastore:

  /** A metastore with nothing in it, on a port, until stopped: for trying txd by hand without
    * Docker. `Register` fills it.
    *
    * {{{
    * sbt "hive/Test/runMain io.github.visorgood.txd.hive.Metastore 9083"
    * }}}
    */
  def main(args: Array[String]): Unit =
    val started = start(Nil, Nil, port = args.headOption.fold(9083)(_.toInt))
    println(s"a metastore at ${started.uri.toString}, until stopped")
    Thread.currentThread.join()

  /** A server socket that keeps what it accepted, so stopping can close it. */
  final class Socket(port: Int) extends TServerSocket(port):
    val accepted: ConcurrentLinkedQueue[TSocket] = ConcurrentLinkedQueue()
    override def accept(): TSocket =
      val socket = super.accept()
      accepted.add(socket)
      socket

  /** A table as Hive itself would hand it over: an Iceberg one when given a metadata location. */
  def table(database: String, name: String, location: String, parameters: Map[String, String] = Map.empty): HiveTable =
    val table = HiveTable()
    table.setDbName(database)
    table.setTableName(name)
    table.setTableType("EXTERNAL_TABLE")
    table.setOwner("hive")
    // As Iceberg's own catalog for Hive describes a table's storage: no columns of Hive's, and
    // formats that read nothing – Iceberg's metadata is the table, not the directory.
    val sd = StorageDescriptor()
    sd.setLocation(location)
    sd.setCols(java.util.List.of())
    sd.setInputFormat("org.apache.hadoop.mapred.FileInputFormat")
    sd.setOutputFormat("org.apache.hadoop.mapred.FileOutputFormat")
    sd.setSerdeInfo(SerDeInfo(null, "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", java.util.Map.of()))
    table.setSd(sd)
    table.setParameters(parameters.asJava)
    table

  def iceberg(database: String, name: String, location: String, metadata: String): HiveTable =
    table(
      database,
      name,
      location,
      Map("table_type" -> "ICEBERG", "metadata_location" -> metadata, "EXTERNAL" -> "TRUE")
    )

  def start(databases: List[String], tables: List[HiveTable], legacy: Boolean = false, port: Int = 0): Metastore =
    val socket = Socket(port)
    var started: Metastore = null
    def record(name: String): Unit = started.calls.add(name): Unit
    val processor = if legacy then Legacy(databases, tables, record) else current(databases, tables, record)
    val server = TThreadPoolServer(
      TThreadPoolServer.Args(socket).processor(processor).protocolFactory(TBinaryProtocol.Factory())
    )
    started = Metastore(server, socket)
    val thread = Thread(() => server.serve(), "fake-metastore")
    thread.setDaemon(true)
    thread.start()
    while !server.isServing do Thread.sleep(5)
    started

  /** Hive 4.1's generated processor, over an `Iface` made of the four calls a reader makes; any
    * other is a call this metastore does not serve.
    */
  private def current(initial: List[String], registered: List[HiveTable], record: String => Unit): TProcessor =
    // What `create_database` and `create_table` add to, for the stand's `Register` and its test.
    var databases = initial
    var tables = registered
    def named(database: String, name: String) = tables.find(t => t.getDbName == database && t.getTableName == name)
    val handler = new InvocationHandler:
      def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = synchronized[AnyRef] {
        record(method.getName)
        method.getName match
          case "create_database" =>
            val database = args(0).asInstanceOf[org.apache.hadoop.hive.metastore.api.Database].getName
            if databases.contains(database) then throw AlreadyExistsException(s"Database $database already exists")
            databases = databases :+ database
            null
          case "create_table" =>
            val table = args(0).asInstanceOf[HiveTable]
            if named(table.getDbName, table.getTableName).isDefined then throw AlreadyExistsException("Table exists")
            tables = tables :+ table
            null
          case "get_all_databases" => databases.asJava
          case "get_all_tables" =>
            val database = args(0).asInstanceOf[String]
            tables.filter(_.getDbName == database).map(_.getTableName).asJava
          case "get_table_req" =>
            val request = args(0).asInstanceOf[org.apache.hadoop.hive.metastore.api.GetTableRequest]
            named(request.getDbName, request.getTblName)
              .map(GetTableResult(_))
              .getOrElse(throw NoSuchObjectException(s"${request.getDbName}.${request.getTblName} table not found"))
          case "get_table_objects_by_name_req" =>
            val request = args(0).asInstanceOf[org.apache.hadoop.hive.metastore.api.GetTablesRequest]
            GetTablesResult(request.getTblNames.asScala.toList.flatMap(named(request.getDbName, _)).asJava)
          case other => throw TApplicationException(TApplicationException.UNKNOWN_METHOD, s"not served here: $other")
      }
    val iface = Proxy
      .newProxyInstance(getClass.getClassLoader, Array(classOf[ThriftHiveMetastore.Iface]), handler)
      .asInstanceOf[ThriftHiveMetastore.Iface]
    ThriftHiveMetastore.Processor(iface)

  /** A metastore older than Hive 2.3: `Invalid method name` for the `_req` calls, as Thrift's own
    * processor answers a call it does not know, and the old calls answered.
    */
  private final class Legacy(databases: List[String], tables: List[HiveTable], record: String => Unit)
      extends TProcessor:
    def process(in: TProtocol, out: TProtocol): Unit =
      val message = in.readMessageBegin()
      record(message.name)
      def reply(value: TProtocol => Unit): Unit =
        out.writeMessageBegin(TMessage(message.name, TMessageType.REPLY, message.seqid))
        out.writeStructBegin(TStruct("result"))
        value(out)
        out.writeFieldStop()
        out.writeStructEnd()
        out.writeMessageEnd()
        out.getTransport.flush()
      def strings(id: Short, values: List[String])(p: TProtocol): Unit =
        p.writeFieldBegin(TField("success", TType.LIST, id))
        p.writeListBegin(TList(TType.STRING, values.size))
        values.foreach(p.writeString)
        p.writeListEnd()
        p.writeFieldEnd()
      val args = readArgs(in)
      in.readMessageEnd()
      message.name match
        case "get_all_databases" => reply(strings(0, databases))
        case "get_all_tables" => reply(strings(0, tables.filter(_.getDbName == args(1)).map(_.getTableName)))
        case "get_table" =>
          tables.find(t => t.getDbName == args(1) && t.getTableName == args(2)) match
            case Some(table) =>
              reply { p =>
                p.writeFieldBegin(TField("success", TType.STRUCT, 0))
                table.write(p)
                p.writeFieldEnd()
              }
            case None =>
              reply { p =>
                p.writeFieldBegin(TField("o2", TType.STRUCT, 2))
                NoSuchObjectException("table not found").write(p)
                p.writeFieldEnd()
              }
        case "get_table_objects_by_name" =>
          val names = args(2).split(',').toSet
          val found = tables.filter(t => t.getDbName == args(1) && names(t.getTableName))
          reply { p =>
            p.writeFieldBegin(TField("success", TType.LIST, 0))
            p.writeListBegin(TList(TType.STRUCT, found.size))
            found.foreach(_.write(p))
            p.writeListEnd()
            p.writeFieldEnd()
          }
        case unknown =>
          val failed = TApplicationException(TApplicationException.UNKNOWN_METHOD, s"Invalid method name: '$unknown'")
          out.writeMessageBegin(TMessage(unknown, TMessageType.EXCEPTION, message.seqid))
          failed.write(out)
          out.writeMessageEnd()
          out.getTransport.flush()

    /** The arguments, by field id: strings as they are, a list of strings joined by commas. */
    private def readArgs(in: TProtocol): Map[Short, String] =
      in.readStructBegin()
      var fields = Map.empty[Short, String]
      var field = in.readFieldBegin()
      while field.`type` != TType.STOP do
        field.`type` match
          case TType.STRING => fields += field.id -> in.readString()
          case TType.LIST =>
            val list = in.readListBegin()
            fields += field.id -> List.fill(list.size)(in.readString()).mkString(",")
            in.readListEnd()
          case other => TProtocolUtil.skip(in, other)
        in.readFieldEnd()
        field = in.readFieldBegin()
      in.readStructEnd()
      fields
