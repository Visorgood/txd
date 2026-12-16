// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.hive

import io.github.visorgood.txd.*
import org.apache.thrift.TApplicationException
import org.apache.thrift.transport.TTransportException

import java.net.URI
import java.util.Locale
import scala.util.control.NonFatal

/** Hive Metastore behind the catalog axis: a metastore at `thrift://host:port`.
  *
  * A catalog of many formats – Hive's own tables, Iceberg's, Delta's – each keeping in the table's
  * parameters what its readers need. This one hands over where an Iceberg table's current version
  * is, its `metadata_location`, and the table's format opens it from there, as for a table found
  * by its path: nothing here knows Iceberg beyond the two parameters its catalogs for Hive write.
  *
  * Its properties, as Iceberg's and PyIceberg's catalogs for Hive name them:
  *   - `uri`: the metastore, or several, comma-separated, tried in order;
  *   - `list-all-tables`: `true` to list every table, not only Iceberg's. A table of a format this
  *     build does not read is then listed, and opening it says so.
  *
  * No authentication: a metastore that asks for Kerberos (SASL) closes the connection on the
  * first call, and the failure says it may be that.
  */
object HiveConnector extends CatalogConnector:
  val name = "hive"
  val ListAllTables = "list-all-tables"

  /** Connecting waits this long for an answer; a call, this long for its reply. */
  val ConnectMillis = 10_000
  val ReadMillis = 60_000

  def accepts(ref: CatalogRef): Boolean = ref.uri.exists(_.startsWith("thrift://"))

  def connect(ref: CatalogRef): CatalogConnection =
    settings(ref).fold(
      failure => throw FailureException(failure),
      (uris, listAll) => HiveConnection(ref, uris, listAll)
    )

  /** The metastores to try and whether to list every table; or everything wrong with them. */
  def settings(ref: CatalogRef): Either[Failure, (List[URI], Boolean)] =
    val uris = ref.uri.toList.flatMap(_.split(',').map(_.trim).filter(_.nonEmpty))
    val wrongUris = uris.filterNot(u => u.startsWith("thrift://") && hostOf(u).isDefined)
    val listAll = ref.get(ListAllTables).map(_.toLowerCase(Locale.ROOT))
    val problems =
      (if uris.isEmpty then List(s"${CatalogRef.Uri} is missing: a metastore is thrift://host:port") else Nil) ++
        wrongUris.map(u => s"${CatalogRef.Uri} $u is not thrift://host:port") ++
        listAll.filterNot(Set("true", "false")).map(v => s"$ListAllTables is true or false, not $v")
    if problems.nonEmpty then Left(Failure.Misconfigured(s"catalog ${ref.label}", problems))
    else Right((uris.map(URI.create), listAll.contains("true")))

  private def hostOf(uri: String): Option[String] =
    try Option(URI.create(uri).getHost)
    catch case NonFatal(_) => None

/** A metastore, connected to: its databases are the namespaces, one level deep.
  *
  * One connection, which a call that finds it broken – the metastore restarted, or closed it as
  * idle – opens again once, at the first metastore that answers. Calls take turns on it.
  */
final class HiveConnection(val ref: CatalogRef, uris: List[URI], listAll: Boolean) extends CatalogConnection:
  private var client: HmsClient = HiveConnection.open(uris)

  def list(namespace: Namespace): List[CatalogEntry] = namespace.levels match
    case Nil => calling(_.databases()).map(db => CatalogEntry.NamespaceEntry(Namespace(List(db)))).sortBy(_.fullName)
    case List(database) =>
      val names = calling(_.tableNames(database))
      if names.isEmpty && !calling(_.databases()).contains(database) then
        throw FailureException(Failure.NamespaceNotFound(namespace.toString, ref))
      // Iceberg's own catalog for Hive lists only Iceberg's tables, by default, the same way:
      // the names first, then the tables themselves, a batch per call, to tell them apart.
      val shown =
        if listAll then names else calling(_.tables(database, names)).filter(_.format == "iceberg").map(_.name)
      shown.sorted.map(name => CatalogEntry.TableEntry(TableName(namespace, name)))
    case _ => throw FailureException(Failure.NamespaceNotFound(namespace.toString, ref))

  def resolve(table: TableName): TableRef =
    val found = table.namespace.levels match
      case List(database) => calling(_.table(database, table.name))
      case _ => None
    found.fold(throw FailureException(Failure.TableNotFound(table.toString, ref))) { read =>
      read.format match
        case "iceberg" =>
          val metadata = read.metadataLocation.getOrElse(
            throw FailureException(
              Failure.Corrupt(
                s"table ${table.toString}",
                s"the metastore has it as Iceberg's, with no ${HmsTable.MetadataLocation}"
              )
            )
          )
          LocatedTableRef(table, "iceberg", metadata)
        // Opened by its format, if this build has it: otherwise the session says which it has.
        case other => LocatedTableRef(table, other, read.location.getOrElse(""))
    }

  def close(): Unit = synchronized(client.close())

  private def calling[A](call: HmsClient => A): A = synchronized {
    try call(client)
    catch
      case _: TTransportException =>
        client.close()
        client = HiveConnection.open(uris)
        call(client)
  }

object HiveConnection:

  /** The first metastore that takes the connection; the last one's failure, if none does. */
  def open(uris: List[URI]): HmsClient =
    var failure = Option.empty[TTransportException]
    uris.iterator
      .flatMap { uri =>
        try Some(HmsClient.connect(uri, HiveConnector.ConnectMillis, HiveConnector.ReadMillis))
        catch
          case failed: TTransportException =>
            failure = Some(failed)
            None
      }
      .nextOption()
      .getOrElse(throw failure.getOrElse(TTransportException("no metastore to connect to")))

/** What a metastore's client throws, in the user's terms.
  *
  * A connection refused or a host not found is the JDK's, under Thrift's, and [[JvmFailures]]
  * says so; what is left is the metastore's own.
  */
object HiveFailures extends FailureTranslation:
  def recognise(context: FailureContext): PartialFunction[Throwable, Failure] =
    case closed: TTransportException if closed.getType == TTransportException.END_OF_FILE =>
      Failure.CatalogUnreachable(
        context.catalog.location,
        "the metastore closed the connection: it may ask for Kerberos (SASL), which txd does not do yet"
      )
    case refused: HmsException => Failure.Unexpected("answer from the metastore", refused.getMessage)
    case unknown: TApplicationException if unknown.getType == TApplicationException.UNKNOWN_METHOD =>
      Failure.Unsupported("metastore", Option(unknown.getMessage).getOrElse("unknown call"), List("Hive 2.x to 4.x"))
