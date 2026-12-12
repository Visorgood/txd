// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.iceberg.catalog.{Catalog, Namespace, SupportsNamespaces, TableIdentifier}
import org.apache.iceberg.exceptions.{NoSuchNamespaceException, NoSuchTableException}
import org.apache.iceberg.io.{FileIO, InputFile, OutputFile}
import org.apache.iceberg.rest.RESTCatalogProperties.SnapshotMode
import org.apache.iceberg.rest.credentials.ImmutableCredential
import org.apache.iceberg.rest.responses.{
  ConfigResponse,
  ConfigResponseParser,
  ErrorResponse,
  ErrorResponseParser,
  ImmutableLoadCredentialsResponse,
  LoadCredentialsResponseParser,
  LoadTableResponse,
  LoadTableResponseParser
}
import org.apache.iceberg.rest.{CatalogHandlers, RESTUtil}

import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Path
import java.util.Base64
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/** A REST catalog in front of a [[Warehouse]], serving only the routes the CLI reads.
  *
  * Four routes of the REST spec – config, list namespaces, list tables, load table – answered
  * by Iceberg's own `CatalogHandlers` over a backend catalog: the `HadoopCatalog` of a
  * [[Warehouse]], or any other. The client under test is the real `RESTCatalog` making real HTTP
  * requests; only this end of the wire is ours.
  *
  * It imitates Lakekeeper where the CLI can tell the difference: a warehouse is chosen by name
  * through `/v1/config?warehouse=`, the answer carries a `prefix` that the client puts into
  * every later path, and an unknown name gets the same 404 Lakekeeper sends.
  *
  * Any other route is a 501, so a command that starts calling something this does not serve
  * fails loudly rather than passing against a server that ignored the request.
  *
  * A [[RestCatalog.Guard]] makes it ask for credentials, the way a hosted catalog does: a user
  * and password, a bearer token, tokens it issues itself for client credentials, or a SigV4
  * signature. A request without them gets the 401 a catalog sends.
  */
final class RestCatalog private (
    server: HttpServer,
    backend: RestCatalog.Backend,
    val warehouse: String,
    /** The `X-Iceberg-Access-Delegation` header of every `loadTable`, empty where none was sent. */
    val delegations: ConcurrentLinkedQueue[String],
    /** Every request, in order: the method, the path, and its `Authorization` header. */
    val requests: ConcurrentLinkedQueue[RestCatalog.Request],
    /** The `grant_type` of every request for a token, in order. */
    val grants: ConcurrentLinkedQueue[String]
) extends AutoCloseable:

  /** What a user passes as `<catalog>`: the server root, like Lakekeeper's `/catalog`. */
  val uri: String = s"http://127.0.0.1:${server.getAddress.getPort}/catalog"

  /** This catalog as the CLI addresses it. */
  def ref: CatalogRef = CatalogRef.at(uri, Some(warehouse))

  def close(): Unit =
    server.stop(0)
    backend.close()

object RestCatalog:

  type Backend = Catalog & SupportsNamespaces & AutoCloseable

  /** What the server tells a client about reaching the tables' files. */
  enum Storage:
    /** `io-impl` is [[NoStorage]]: any file the client opens fails, naming it. */
    case Refused

    /** No FileIO is imposed, and this `config` goes out with every table: vended keys, say. */
    case Vended(config: Map[String, String])

    /** As Lakekeeper vends since 0.11: `config` with the table, and keys as a storage credential for
      * everything under `prefix` – `vended`, with when they expire and the route that renews them
      * – which that route answers with `renewed`.
      */
    case Renewable(
        config: Map[String, String],
        prefix: String,
        vended: Map[String, String],
        renewed: Map[String, String]
    )

  /** What the server asks of a client before it answers. */
  enum Guard:
    case Open
    case Basic(user: String, password: String)
    case Bearer(token: String)

    /** Client credentials, exchanged at `oauth/tokens` for tokens that live `lifetimeSeconds`; a
      * token exchange (RFC 8693) is refused, as an identity provider that has not been told to
      * allow it refuses it.
      */
    case Tokens(clientId: String, secret: String, lifetimeSeconds: Long)

    /** An AWS SigV4 signature for `service`: the scope in the `Authorization` header is checked,
      * not the HMAC, as [[S3Server]] does.
      */
    case Signed(service: String)

  final case class Request(method: String, path: String, authorization: Option[String])

  /** Serves the warehouse in `dir` under the name `warehouse`, on a free port. */
  def start(dir: Path, warehouse: String, guard: Guard = Guard.Open): RestCatalog =
    serve(Warehouse.open(dir), warehouse, Storage.Refused, guard)

  /** Serves `backend` under the name `warehouse`, on a free port, and closes it when closed. */
  def serve(backend: Backend, warehouse: String, storage: Storage, guard: Guard = Guard.Open): RestCatalog =
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    val delegations = ConcurrentLinkedQueue[String]()
    val requests = ConcurrentLinkedQueue[Request]()
    val issued = ConcurrentHashMap[String, java.lang.Long]()
    val grants = ConcurrentLinkedQueue[String]()
    val base = s"http://127.0.0.1:${server.getAddress.getPort}/catalog"
    server.createContext(
      "/catalog",
      (exchange: HttpExchange) =>
        val authorization = Option(exchange.getRequestHeaders.getFirst("Authorization"))
        requests.add(Request(exchange.getRequestMethod, exchange.getRequestURI.getPath, authorization))
        val reply = exchange.getRequestURI.getPath match
          case "/catalog/oauth/tokens" => token(guard, issued, grants, exchange)
          case _ if !admitted(guard, issued, authorization) =>
            error(401, "NotAuthorizedException", "Not authorized: missing or invalid credentials")
          case _ => route(backend, warehouse, storage, base, delegations, exchange)
        respond(exchange, reply)
    )
    server.start()
    new RestCatalog(server, backend, warehouse, delegations, requests, grants)

  private def admitted(guard: Guard, issued: ConcurrentHashMap[String, java.lang.Long], authorization: Option[String]) =
    guard match
      case Guard.Open => true
      case Guard.Basic(user, password) =>
        authorization.contains("Basic " + Base64.getEncoder.encodeToString(s"$user:$password".getBytes(UTF_8)))
      case Guard.Bearer(token) => authorization.contains(s"Bearer $token")
      case Guard.Tokens(_, _, _) =>
        authorization.filter(_.startsWith("Bearer ")).map(_.stripPrefix("Bearer ")).exists { token =>
          Option(issued.get(token)).exists(expires => System.currentTimeMillis < expires)
        }
      case Guard.Signed(service) =>
        authorization.exists(header =>
          header.startsWith("AWS4-HMAC-SHA256 ") && header.matches(
            s".*Credential=[^/]+/\\d{8}/[^/]+/$service/aws4_request.*"
          )
        )

  /** The token endpoint: client credentials in the form or in a Basic header, a JWT-shaped token
    * back – Iceberg reads a token's expiry from its `exp` claim when it renews one.
    */
  private def token(
      guard: Guard,
      issued: ConcurrentHashMap[String, java.lang.Long],
      grants: ConcurrentLinkedQueue[String],
      exchange: HttpExchange
  ): Reply =
    guard match
      case Guard.Tokens(clientId, secret, lifetime) =>
        val form = parameters(String(exchange.getRequestBody.readAllBytes, UTF_8))
        grants.add(form.getOrElse("grant_type", ""))
        val basic = Option(exchange.getRequestHeaders.getFirst("Authorization"))
          .filter(_.startsWith("Basic "))
          .map(header => String(Base64.getDecoder.decode(header.stripPrefix("Basic ")), UTF_8))
        val presented = basic.orElse(for id <- form.get("client_id"); key <- form.get("client_secret")
        yield s"$id:$key")
        if form.get("grant_type").contains("client_credentials") && presented.contains(s"$clientId:$secret") then
          val expires = System.currentTimeMillis + lifetime * 1000
          val token = jwt(expires / 1000, issued.size)
          issued.put(token, expires)
          Reply(
            200,
            s"""{"access_token":"$token","token_type":"bearer","expires_in":$lifetime,""" +
              """"issued_token_type":"urn:ietf:params:oauth:token-type:access_token"}"""
          )
        else Reply(400, """{"error":"unauthorized_client","error_description":"this grant is not allowed"}""")
      case _ => error(501, "NotImplemented", "this catalog issues no tokens")

  private def jwt(expiresAtSeconds: Long, serial: Int): String =
    val encoder = Base64.getUrlEncoder.withoutPadding
    def part(json: String) = encoder.encodeToString(json.getBytes(UTF_8))
    s"${part("""{"alg":"none"}""")}.${part(s"""{"exp":$expiresAtSeconds,"jti":"$serial"}""")}.signature"

  private final case class Reply(status: Int, body: String)

  private def route(
      backend: Backend,
      warehouse: String,
      storage: Storage,
      base: String,
      delegations: ConcurrentLinkedQueue[String],
      exchange: HttpExchange
  ): Reply =
    val uri = exchange.getRequestURI
    // Raw, not decoded: the levels of a namespace are joined by an encoded %1F, and decoding the
    // whole path first would turn that back into a character `split` cannot tell from a level.
    val path = uri.getRawPath.split('/').toList.drop(2) // "" and "catalog"
    val query = parameters(uri.getRawQuery)
    try
      (exchange.getRequestMethod, path) match
        case ("GET", List("v1", "config")) =>
          if query.get("warehouse").contains(warehouse) then
            val io = storage match
              case Storage.Refused => Map("io-impl" -> classOf[NoStorage].getName)
              case _ => Map.empty
            val config = ConfigResponse.builder().withOverrides((Map("prefix" -> warehouse) ++ io).asJava).build()
            Reply(200, ConfigResponseParser.toJson(config))
          else
            // Lakekeeper's own wording and type; the client maps a 404 here, and only here, to
            // NoSuchWarehouseException.
            error(404, "NoSuchWarehouseException", s"A warehouse '${query.getOrElse("warehouse", "")}' does not exist")

        case ("GET", List("v1", `warehouse`, "namespaces")) =>
          val parent = query.get("parent").fold(Namespace.empty)(RESTUtil.namespaceFromQueryParam)
          Reply(200, namespacesJson(CatalogHandlers.listNamespaces(backend, parent).namespaces.asScala.toList))

        case ("GET", List("v1", `warehouse`, "namespaces", namespace, "tables")) =>
          val identifiers = CatalogHandlers.listTables(backend, namespaceOf(namespace)).identifiers.asScala.toList
          Reply(200, tablesJson(identifiers))

        case ("GET", List("v1", `warehouse`, "namespaces", namespace, "tables", table)) =>
          val id = TableIdentifier.of(namespaceOf(namespace), RESTUtil.decodePathSegment(table))
          delegations.add(Option(exchange.getRequestHeaders.getFirst("X-Iceberg-Access-Delegation")).getOrElse(""))
          val loaded = CatalogHandlers.loadTable(backend, id, SnapshotMode.ALL)
          val answer = storage match
            case Storage.Refused => loaded
            case Storage.Vended(config) =>
              LoadTableResponse.builder().withTableMetadata(loaded.tableMetadata).addAllConfig(config.asJava).build()
            case Storage.Renewable(config, prefix, vended, _) =>
              val renewal = s"$base/v1/$warehouse/namespaces/$namespace/tables/$table/credentials"
              val keys = vended + ("client.refresh-credentials-endpoint" -> renewal)
              LoadTableResponse
                .builder()
                .withTableMetadata(loaded.tableMetadata)
                .addAllConfig(config.asJava)
                .addCredential(ImmutableCredential.builder().prefix(prefix).config(keys.asJava).build())
                .build()
          Reply(200, LoadTableResponseParser.toJson(answer))

        case ("GET", List("v1", `warehouse`, "namespaces", _, "tables", _, "credentials")) =>
          storage match
            case Storage.Renewable(_, prefix, _, renewed) =>
              val credential = ImmutableCredential.builder().prefix(prefix).config(renewed.asJava).build()
              val response = ImmutableLoadCredentialsResponse.builder().addCredentials(credential).build()
              Reply(200, LoadCredentialsResponseParser.toJson(response))
            case _ => error(501, "NotImplemented", "this catalog renews no credentials")

        case (method, _) =>
          error(501, "NotImplemented", s"this test server does not serve $method ${uri.getPath}")
    catch
      // The types the client's error handlers look for, so it rethrows what HadoopCatalog threw.
      case missing: NoSuchTableException => error(404, "NoSuchTableException", missing.getMessage)
      case missing: NoSuchNamespaceException => error(404, "NoSuchNamespaceException", missing.getMessage)
      case NonFatal(other) => error(500, other.getClass.getSimpleName, String.valueOf(other.getMessage))

  private def respond(exchange: HttpExchange, reply: Reply): Unit =
    val bytes = reply.body.getBytes(UTF_8)
    exchange.getResponseHeaders.set("Content-Type", "application/json")
    exchange.sendResponseHeaders(reply.status, bytes.length.toLong)
    Using.resource(exchange.getResponseBody)(_.write(bytes))

  private def error(status: Int, kind: String, message: String): Reply =
    val response = ErrorResponse.builder().responseCode(status).withType(kind).withMessage(message).build()
    Reply(status, ErrorResponseParser.toJson(response))

  private def parameters(rawQuery: String | Null): Map[String, String] =
    Option(rawQuery).toList
      .flatMap(_.split('&'))
      .map(_.split("=", 2))
      .collect { case Array(key, value) => URLDecoder.decode(key, UTF_8) -> URLDecoder.decode(value, UTF_8) }
      .toMap

  private def namespaceOf(segment: String): Namespace =
    RESTUtil.decodeNamespaceAsPathSegment(segment, "%1F")

  // The two list responses have no public parser in iceberg-core, and their wire format is
  // small enough to write out. The names in `Warehouse` need no escaping beyond quotes.
  private def namespacesJson(namespaces: List[Namespace]): String =
    namespaces.map(levelsJson).mkString("""{"namespaces":[""", ",", "]}")

  private def tablesJson(identifiers: List[TableIdentifier]): String =
    identifiers
      .map(id => s"""{"namespace":${levelsJson(id.namespace)},"name":${quoted(id.name)}}""")
      .mkString("""{"identifiers":[""", ",", "]}")

  private def levelsJson(namespace: Namespace): String = namespace.levels.map(quoted).mkString("[", ",", "]")

  private def quoted(text: String): String = "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

/** A FileIO that refuses every file, so a test can prove a command never opens one.
  *
  * [[RestCatalog]] hands it to the client as the catalog's `io-impl`. A REST catalog sends a
  * table's metadata inline in the response to `loadTable`, so `describe`, `snapshots` and `refs`
  * have no reason to touch storage; if one of them ever starts to – reading a manifest list,
  * say – the test running it fails with the path it tried, instead of quietly passing because
  * the files happened to be on local disk.
  *
  * Public with a no-argument constructor because Iceberg instantiates it by class name.
  */
final class NoStorage extends FileIO:
  def newInputFile(path: String): InputFile = refuse(path)
  def newOutputFile(path: String): OutputFile = refuse(path)
  def deleteFile(path: String): Unit = refuse(path)

  private def refuse(path: String): Nothing =
    throw UnsupportedOperationException(s"a read command touched storage: $path")
