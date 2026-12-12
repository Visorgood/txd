// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import org.apache.iceberg.Table

/** An Iceberg catalog library behind the catalog axis: the factory for an [[IcebergConnection]].
  *
  * The kinds differ only in how the Iceberg client is built (a Factory Method, [[client]]);
  * listing and resolving are shared, because Iceberg's `Catalog` interface already is.
  */
sealed trait IcebergConnector extends CatalogConnector:

  /** The Iceberg client itself, for the commands that read Iceberg directly. */
  def client(ref: CatalogRef): Iceberg.Client

  def connect(ref: CatalogRef): CatalogConnection = IcebergConnection(ref, client(ref))

object IcebergConnector:

  /** Both kinds, with the default strategies. Between them they accept every reference. */
  val defaults: List[IcebergConnector] = List(HadoopConnector, RestConnector())

  def default(ref: CatalogRef): IcebergConnector =
    defaults
      .find(_.accepts(ref))
      .getOrElse(throw FailureException(Failure.Unsupported("catalog type", ref.location, defaults.map(_.name))))

/** A directory of tables and no server: Iceberg's `HadoopCatalog`. Takes a warehouse with no
  * server: a path, or a directory on HDFS or an object store.
  */
object HadoopConnector extends IcebergConnector:
  val name = "hadoop"
  def accepts(ref: CatalogRef): Boolean = ref.uri.isEmpty && ref.warehouse.isDefined
  def client(ref: CatalogRef): Iceberg.Client = Iceberg.hadoop(ref.properties)

/** Any server that speaks the Iceberg REST spec: Lakekeeper, Polaris, Gravitino, Nessie, …
  * Takes a reference with an `http` or `https` URI.
  *
  * Two strategies, both of which end up as properties of Iceberg's client: how it gets into the
  * catalog ([[CatalogAuth]]), and how it asks for the table's files ([[AccessDelegation]]). The
  * reference's own properties come last, so a `-p token=…` on the command line wins over both.
  */
final case class RestConnector(delegation: AccessDelegation = VendedCredentials, auth: CatalogAuth = Anonymous)
    extends IcebergConnector:
  val name = "rest"
  def accepts(ref: CatalogRef): Boolean = ref.uri.exists(uri => uri.startsWith("http://") || uri.startsWith("https://"))
  def client(ref: CatalogRef): Iceberg.Client = Iceberg.rest(auth.properties ++ delegation.properties ++ ref.properties)

object RestConnector:
  /** A property named `header.<name>` is sent as that HTTP header on every request
    * (`RESTUtil.configHeaders`).
    */
  val AccessDelegation = "header.X-Iceberg-Access-Delegation"

/** No credentials: a catalog that lets anyone in, like a local Lakekeeper.
  *
  * The others — an OAuth2 token or client credentials, a bearer token, AWS SigV4 — are the same
  * trait with more properties, and come with connection profiles.
  */
case object Anonymous extends CatalogAuth:
  def properties: Map[String, String] = Map.empty

/** The catalog hands out short-lived keys scoped to the table, with each `loadTable`.
  *
  * A catalog serves metadata; manifests and data files are read by the client, straight from
  * object storage, with credentials from somewhere. The REST spec lets the client ask the catalog
  * to arrange that, through the `X-Iceberg-Access-Delegation` header, in one of two ways — or the
  * client brings keys of its own, and asks for nothing. Of the three, this one is built:
  *
  *   - `vended-credentials`: the catalog hands out keys with each table;
  *   - `remote-signing`: the catalog signs every storage request, and its keys never leave it;
  *   - client-managed: keys from the client's own environment, nothing delegated.
  *
  * Iceberg's Java client sends no delegation header by default. Without one, Lakekeeper chooses
  * for the client — vended credentials if the warehouse can mint them, remote signing if not;
  * other catalogs may vend nothing. Asking explicitly makes the choice ours, and the same against
  * every catalog. A local warehouse needs none of this.
  */
case object VendedCredentials extends AccessDelegation:
  def properties: Map[String, String] = Map(RestConnector.AccessDelegation -> "vended-credentials")

/** A connection to an Iceberg catalog: listing and resolving through Iceberg's own client. */
final class IcebergConnection(val ref: CatalogRef, val client: Iceberg.Client) extends CatalogConnection:

  def list(namespace: Namespace): List[CatalogEntry] = Iceberg.list(client, Iceberg.namespace(namespace))

  def resolve(table: TableName): TableRef = IcebergTableRef(table, client.loadTable(Iceberg.identifier(table)))

  def close(): Unit = client.close()

/** An Iceberg table as its catalog loaded it, kept so that opening it does not ask again.
  *
  * Only an Iceberg catalog makes one. A catalog that serves several formats — Unity, Glue, a
  * path with no catalog — will hand over a metadata location instead, and [[IcebergFormat]] will
  * load the table from that itself.
  */
final case class IcebergTableRef(name: TableName, table: Table) extends TableRef:
  def format: String = IcebergFormat.name
  def location: String = table.location
  override def preopened(session: Session): Option[TableReader] = Some(IcebergTable(this, session))
