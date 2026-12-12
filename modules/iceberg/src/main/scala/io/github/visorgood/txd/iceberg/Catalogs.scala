// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import org.apache.iceberg.Table
import org.apache.iceberg.rest.auth.{AuthProperties, OAuth2Properties}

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
  val defaults: List[IcebergConnector] = List(HadoopConnector, RestConnector)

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
  def client(ref: CatalogRef): Iceberg.Client = Iceberg.hadoop(ref.forClient)

/** Any server that speaks the Iceberg REST spec: Lakekeeper, Polaris, Gravitino, Nessie, …
  * Takes a reference with an `http` or `https` URI.
  *
  * Two strategies, both chosen by the reference's properties and both ending up as properties of
  * Iceberg's client: how it gets into the catalog ([[RestAuth]]), and how it asks for the table's
  * files ([[RestAccess]]). Both are checked before anything is sent, so a property left out is
  * named rather than answered with a 401. The reference's own properties come last, so a
  * `-p token-exchange-enabled=true` on the command line wins over what a strategy sets.
  */
object RestConnector extends IcebergConnector:
  val name = "rest"
  def accepts(ref: CatalogRef): Boolean = ref.uri.exists(uri => uri.startsWith("http://") || uri.startsWith("https://"))

  /** How `ref` gets in, and how it reaches the files; or what is wrong with how it says so. */
  def strategies(ref: CatalogRef): Either[Failure, (RestAuth, RestAccess)] =
    for
      auth <- RestAuth.of(ref)
      access <- RestAccess.of(ref)
    yield (auth, access)

  /** What Iceberg's client is opened with: what the strategies say, then the reference's own. */
  def properties(ref: CatalogRef): Either[Failure, Map[String, String]] =
    strategies(ref).map((auth, access) => auth.properties ++ access.properties ++ ref.forClient)

  def client(ref: CatalogRef): Iceberg.Client =
    properties(ref).fold(failure => throw FailureException(failure), Iceberg.rest)

  /** A property named `header.<name>` is sent as that HTTP header on every request
    * (`RESTUtil.configHeaders`).
    */
  val AccessDelegation = "header.X-Iceberg-Access-Delegation"

/** How a REST catalog lets the client in: one of the managers Iceberg 1.12 has behind
  * `rest.auth.type`.
  *
  * Chosen the way Iceberg itself chooses when `rest.auth.type` is not set – a `credential` or a
  * `token` means OAuth2, nothing means none – so a configuration that works in Spark or PyIceberg
  * works here unchanged. What a strategy adds is the type, said out loud, and the one default
  * Iceberg gets wrong for most servers ([[RestAuth.ClientCredentials]]). The rest of the work is Iceberg's:
  * a strategy only names what to send.
  *
  * Google's manager is in iceberg-gcp, which this build does not have; SigV4's is in iceberg-aws,
  * which the `aws` module brings, and Iceberg loads it by class name.
  */
enum RestAuth(val name: String) extends CatalogAuth:

  /** No credentials: a catalog that lets anyone in, like a local Lakekeeper. */
  case Anonymous extends RestAuth(AuthProperties.AUTH_TYPE_NONE)

  /** A user name and a password, on every request (`rest.auth.basic.username`, `.password`). */
  case Basic extends RestAuth(AuthProperties.AUTH_TYPE_BASIC)

  /** A token got elsewhere, sent as `Authorization: Bearer` (`token`). Nothing renews it: when it
    * expires, the catalog answers 401 until the tool is started with a new one.
    */
  case BearerToken extends RestAuth(AuthProperties.AUTH_TYPE_OAUTH2)

  /** OAuth2 client credentials – `credential` is `client_id:client_secret` – exchanged at
    * `oauth2-server-uri` for a token, which Iceberg renews before it expires.
    *
    * Renewed by asking for a new one with the same credentials. Iceberg's default is token exchange
    * (RFC 8693) instead, which most identity providers do not allow a client unless told to –
    * Keycloak among them – and then the session dies with its first token, minutes in. So this
    * strategy turns exchange off; `-p token-exchange-enabled=true` turns it back on.
    */
  case ClientCredentials extends RestAuth(AuthProperties.AUTH_TYPE_OAUTH2)

  /** AWS SigV4: every request signed with the client's AWS keys, as Glue's and S3 Tables' REST
    * endpoints require. `rest.signing-name` says which service (`glue`, `s3tables`), and
    * `rest.signing-region` which region.
    */
  case SigV4 extends RestAuth(AuthProperties.AUTH_TYPE_SIGV4)

  def properties: Map[String, String] = this match
    case ClientCredentials => Map(AuthProperties.AUTH_TYPE -> name, OAuth2Properties.TOKEN_EXCHANGE_ENABLED -> "false")
    case _ => Map(AuthProperties.AUTH_TYPE -> name)

  /** The properties this strategy cannot do without that `ref` does not have. */
  def missing(ref: CatalogRef): List[String] = this match
    case Basic => List(AuthProperties.BASIC_USERNAME, AuthProperties.BASIC_PASSWORD).filterNot(ref.properties.contains)
    case _ => Nil

object RestAuth:

  /** Every type this build can use, as `rest.auth.type` names it. */
  val names: List[String] = values.toList.map(_.name).distinct

  def of(ref: CatalogRef): Either[Failure, RestAuth] =
    val has = ref.properties.contains
    val chosen: Either[Failure, RestAuth] = ref.get(AuthProperties.AUTH_TYPE) match
      case None | Some(AuthProperties.AUTH_TYPE_OAUTH2) if has(OAuth2Properties.CREDENTIAL) => Right(ClientCredentials)
      case None | Some(AuthProperties.AUTH_TYPE_OAUTH2) if has(OAuth2Properties.TOKEN) => Right(BearerToken)
      case Some(AuthProperties.AUTH_TYPE_OAUTH2) =>
        Left(misconfigured(ref, List(s"oauth2 needs ${OAuth2Properties.TOKEN} or ${OAuth2Properties.CREDENTIAL}")))
      case None | Some(AuthProperties.AUTH_TYPE_NONE) => Right(Anonymous)
      case Some(AuthProperties.AUTH_TYPE_BASIC) => Right(Basic)
      case Some(AuthProperties.AUTH_TYPE_SIGV4) => Right(SigV4)
      case Some(other) => Left(Failure.Unsupported(AuthProperties.AUTH_TYPE, other, names))
    chosen.flatMap { auth =>
      auth.missing(ref) match
        case Nil => Right(auth)
        case keys => Left(misconfigured(ref, keys.map(key => s"${auth.name} needs $key")))
    }

  private def misconfigured(ref: CatalogRef, problems: List[String]) =
    Failure.Misconfigured(s"catalog ${ref.label}", problems)

/** How the client asks a REST catalog for a table's files, as the reference's `access` says.
  *
  * A catalog serves metadata; manifests and data files are read by the client, straight from
  * object storage, with credentials from somewhere. The REST spec lets the client ask the catalog
  * to arrange that, through the `X-Iceberg-Access-Delegation` header – keys vended with each
  * table, or every request signed by the catalog – or the client brings keys of its own and asks
  * for nothing. Remote signing is not built yet (docs/architecture.md, decision 4).
  */
enum RestAccess(val name: String) extends AccessDelegation:

  /** The catalog hands out short-lived keys scoped to the table, with each `loadTable`. The default.
    *
    * Iceberg's Java client sends no delegation header by default, and then the catalog chooses:
    * Lakekeeper vends if the warehouse can mint keys and signs if not; other catalogs may vend
    * nothing. Asking makes the choice ours, and the same against every catalog.
    *
    * Keys expire – Lakekeeper's after an hour, by default. Where the catalog sends, with the keys,
    * when they expire and the route that renews them (`s3.session-token-expires-at-ms`,
    * `client.refresh-credentials-endpoint`: Lakekeeper since 0.11, Polaris), Iceberg's S3 client
    * asks that route for new ones before they do, authenticated as the catalog is. Where it does
    * not, the keys expire under the session, and loading the table again (`r` on it) brings new
    * ones.
    */
  case VendedCredentials extends RestAccess("vended-credentials")

  /** The client's own keys – the AWS SDK's default chain, or `s3.access-key-id` and the rest in the
    * properties – and no header. For a catalog that vends nothing: Glue's REST endpoint without
    * Lake Formation, Nessie, a Polaris catalog without vending. A catalog that vends unasked –
    * Lakekeeper does – is not stopped by this: Iceberg uses the keys a table comes with first.
    */
  case ClientKeys extends RestAccess("client-keys")

  def properties: Map[String, String] = this match
    case VendedCredentials => Map(RestConnector.AccessDelegation -> name)
    case ClientKeys => Map.empty

object RestAccess:

  /** Every way this build can reach the files, as `access` names it. */
  val names: List[String] = values.toList.map(_.name)

  def of(ref: CatalogRef): Either[Failure, RestAccess] = ref.access match
    case None => Right(VendedCredentials)
    case Some(named) => values.find(_.name == named).toRight(Failure.Unsupported(CatalogRef.Access, named, names))

/** A connection to an Iceberg catalog: listing and resolving through Iceberg's own client. */
final class IcebergConnection(val ref: CatalogRef, val client: Iceberg.Client) extends CatalogConnection:

  def list(namespace: Namespace): List[CatalogEntry] = Iceberg.list(client, Iceberg.namespace(namespace))

  def resolve(table: TableName): TableRef = IcebergTableRef(table, client.loadTable(Iceberg.identifier(table)))

  def close(): Unit = client.close()

/** An Iceberg table as its catalog loaded it, kept so that opening it does not ask again.
  *
  * Only an Iceberg catalog makes one. A catalog that serves several formats – Unity, Glue, a
  * path with no catalog – will hand over a metadata location instead, and [[IcebergFormat]] will
  * load the table from that itself.
  */
final case class IcebergTableRef(name: TableName, table: Table) extends TableRef:
  def format: String = IcebergFormat.name
  def location: String = table.location
  override def preopened(session: Session): Option[TableReader] = Some(IcebergTable(this, session))
