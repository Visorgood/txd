// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.exceptions.{NoSuchNamespaceException, NoSuchTableException}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.io.{FileIO, InputFile, OutputFile}
import org.apache.iceberg.rest.RESTCatalogProperties.SnapshotMode
import org.apache.iceberg.rest.responses.{
  ConfigResponse,
  ConfigResponseParser,
  ErrorResponse,
  ErrorResponseParser,
  LoadTableResponseParser
}
import org.apache.iceberg.rest.{CatalogHandlers, RESTUtil}

import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/** A REST catalog in front of a [[Warehouse]], serving only the routes the CLI reads.
  *
  * Four routes of the REST spec — config, list namespaces, list tables, load table — answered
  * by Iceberg's own `CatalogHandlers` over a `HadoopCatalog`. The client under test is the real
  * `RESTCatalog` making real HTTP requests; only this end of the wire is ours.
  *
  * It imitates Lakekeeper where the CLI can tell the difference: a warehouse is chosen by name
  * through `/v1/config?warehouse=`, the answer carries a `prefix` that the client puts into
  * every later path, and an unknown name gets the same 404 Lakekeeper sends.
  *
  * Any other route is a 501, so a command that starts calling something this does not serve
  * fails loudly rather than passing against a server that ignored the request.
  */
final class RestCatalog private (server: HttpServer, backend: HadoopCatalog, val warehouse: String)
    extends AutoCloseable:

  /** What a user passes as `<catalog>`: the server root, like Lakekeeper's `/catalog`. */
  val uri: String = s"http://127.0.0.1:${server.getAddress.getPort}/catalog"

  /** This catalog as the CLI addresses it. */
  def ref: CatalogRef = CatalogRef(uri, Some(warehouse))

  def close(): Unit =
    server.stop(0)
    backend.close()

object RestCatalog:

  /** Serves the warehouse in `dir` under the name `warehouse`, on a free port. */
  def start(dir: Path, warehouse: String): RestCatalog =
    val backend = Warehouse.open(dir)
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/catalog", (exchange: HttpExchange) => respond(exchange, route(backend, warehouse, exchange)))
    server.start()
    new RestCatalog(server, backend, warehouse)

  private final case class Reply(status: Int, body: String)

  private def route(backend: HadoopCatalog, warehouse: String, exchange: HttpExchange): Reply =
    val uri = exchange.getRequestURI
    // Raw, not decoded: the levels of a namespace are joined by an encoded %1F, and decoding the
    // whole path first would turn that back into a character `split` cannot tell from a level.
    val path = uri.getRawPath.split('/').toList.drop(2) // "" and "catalog"
    val query = parameters(uri.getRawQuery)
    try
      (exchange.getRequestMethod, path) match
        case ("GET", List("v1", "config")) =>
          if query.get("warehouse").contains(warehouse) then
            val config = ConfigResponse
              .builder()
              .withOverrides(Map("prefix" -> warehouse, "io-impl" -> classOf[NoStorage].getName).asJava)
              .build()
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
          Reply(200, LoadTableResponseParser.toJson(CatalogHandlers.loadTable(backend, id, SnapshotMode.ALL)))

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
  * have no reason to touch storage; if one of them ever starts to — reading a manifest list,
  * say — the test running it fails with the path it tried, instead of quietly passing because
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
