// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.iceberg.inmemory.InMemoryFileIO

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.time.format.DateTimeFormatter
import java.time.{ZoneOffset, ZonedDateTime}
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** An S3 endpoint for tests, serving what Iceberg's `InMemoryFileIO` holds.
  *
  * Only what `S3FileIO` reads with: `HEAD` for an object's length, `GET` for the whole object or
  * a byte range, and `ListObjectsV2` for the objects under a prefix – what finds a table with no
  * catalog. Path-style addressing, `/<bucket>/<key>`, as MinIO and its forks are reached.
  * The objects are the ones a catalog wrote through `InMemoryFileIO` under `s3://` locations –
  * that FileIO keeps every file in one static map – so a table written there is readable here by
  * a real `S3FileIO`, over real HTTP, with the AWS SDK doing everything it does against S3.
  *
  * It checks who is asking, not the signature: the access key in the SigV4 `Authorization`
  * header and the session token must be the ones it was started with, or the answer is S3's own
  * 403. That is enough to prove which keys the client used; verifying the HMAC would prove the
  * SDK can sign, which is not in question here.
  */
final class S3Server private (server: HttpServer, keys: S3Server.Keys):

  /** Every request seen, in order. */
  val requests: ConcurrentLinkedQueue[S3Server.Request] = ConcurrentLinkedQueue()

  val endpoint: String = s"http://127.0.0.1:${server.getAddress.getPort}"

  /** What a client needs to reach this server rather than AWS, as for MinIO. */
  def reach: Map[String, String] =
    Map("s3.endpoint" -> endpoint, "s3.path-style-access" -> "true", "client.region" -> "us-east-1")

  def close(): Unit = server.stop(0)

  private val files = InMemoryFileIO()

  private[txd] def handle(exchange: HttpExchange): Unit =
    val headers = exchange.getRequestHeaders
    val path = exchange.getRequestURI.getPath.stripPrefix("/")
    val request = S3Server.Request(
      method = exchange.getRequestMethod,
      path = path,
      accessKeyId = Option(headers.getFirst("Authorization")).flatMap(S3Server.accessKeyOf),
      sessionToken = Option(headers.getFirst("x-amz-security-token")),
      range = Option(headers.getFirst("Range"))
    )
    requests.add(request)
    val location = s"s3://$path"
    val head = request.method == "HEAD"
    val query = S3Server.queryOf(exchange.getRequestURI.getRawQuery)
    if !request.accessKeyId.contains(keys.accessKeyId) || !request.sessionToken.contains(keys.sessionToken) then
      error(exchange, 403, "AccessDenied", "Access Denied", head)
    else if query.get("list-type").contains("2") then
      list(exchange, path.stripSuffix("/"), query.getOrElse("prefix", ""))
    else if !files.fileExists(location) then
      error(exchange, 404, "NoSuchKey", "The specified key does not exist.", head)
    else
      val bytes = Using.resource(files.newInputFile(location).newStream())(_.readAllBytes)
      val out = exchange.getResponseHeaders
      out.set("Last-Modified", DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now(ZoneOffset.UTC)))
      out.set("ETag", "\"" + Integer.toHexString(java.util.Arrays.hashCode(bytes)) + "\"")
      out.set("Accept-Ranges", "bytes")
      out.set("Content-Type", "application/octet-stream")
      if head then
        // The JDK server sends no body for HEAD; the length has to be stated by hand.
        out.set("Content-Length", bytes.length.toString)
        exchange.sendResponseHeaders(200, -1)
        exchange.close()
      else
        request.range.flatMap(S3Server.rangeOf(_, bytes.length)) match
          case None => send(exchange, 200, bytes)
          case Some((from, to)) =>
            out.set("Content-Range", s"bytes $from-$to/${bytes.length}")
            send(exchange, 206, bytes.slice(from.toInt, to.toInt + 1))

  /** One page holding every key: nothing here has a thousand objects under one prefix. */
  private def list(exchange: HttpExchange, bucket: String, prefix: String): Unit =
    val modified = DateTimeFormatter.ISO_INSTANT.format(java.time.Instant.now)
    val contents = S3Server.stored
      .filter((location, _) => location.startsWith(s"s3://$bucket/$prefix"))
      .toList
      .sortBy(_._1)
      .map { (location, bytes) =>
        val key = location.stripPrefix(s"s3://$bucket/")
        s"<Contents><Key>${S3Server.xml(key)}</Key><LastModified>$modified</LastModified>" +
          s"<ETag>&quot;${Integer.toHexString(java.util.Arrays.hashCode(bytes))}&quot;</ETag>" +
          s"<Size>${bytes.length}</Size><StorageClass>STANDARD</StorageClass></Contents>"
      }
    val body =
      s"""<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">""" +
        s"<Name>$bucket</Name><Prefix>${S3Server.xml(prefix)}</Prefix><KeyCount>${contents.size}</KeyCount>" +
        s"<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>${contents.mkString}</ListBucketResult>"
    exchange.getResponseHeaders.set("Content-Type", "application/xml")
    send(exchange, 200, body.getBytes(UTF_8))

  private def error(exchange: HttpExchange, status: Int, code: String, message: String, head: Boolean): Unit =
    exchange.getResponseHeaders.set("Content-Type", "application/xml")
    if head then
      exchange.sendResponseHeaders(status, -1)
      exchange.close()
    else
      val body =
        s"""<?xml version="1.0" encoding="UTF-8"?><Error><Code>$code</Code><Message>$message</Message></Error>"""
      send(exchange, status, body.getBytes(UTF_8))

  private def send(exchange: HttpExchange, status: Int, bytes: Array[Byte]): Unit =
    exchange.sendResponseHeaders(status, if bytes.isEmpty then -1 else bytes.length.toLong)
    Using.resource(exchange.getResponseBody)(_.write(bytes))

object S3Server:

  final case class Keys(accessKeyId: String, secretAccessKey: String, sessionToken: String):

    /** As a storage credential carries them, with when they expire. */
    def credential(expiresAt: Long): Map[String, String] = Map(
      "s3.access-key-id" -> accessKeyId,
      "s3.secret-access-key" -> secretAccessKey,
      "s3.session-token" -> sessionToken,
      "s3.session-token-expires-at-ms" -> expiresAt.toString
    )

    /** As a REST catalog vends them in a table's `config`, with what a client needs to reach MinIO. */
    def vendedFor(server: S3Server): Map[String, String] = Map(
      "s3.access-key-id" -> accessKeyId,
      "s3.secret-access-key" -> secretAccessKey,
      "s3.session-token" -> sessionToken
    ) ++ server.reach

  final case class Request(
      method: String,
      path: String,
      accessKeyId: Option[String],
      sessionToken: Option[String],
      range: Option[String]
  )

  def start(keys: Keys): S3Server =
    val http = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    val server = new S3Server(http, keys)
    http.createContext("/", exchange => server.handle(exchange))
    http.start()
    server

  /** `AWS4-HMAC-SHA256 Credential=<key>/<date>/<region>/s3/aws4_request, …` → `<key>`. */
  private def accessKeyOf(authorization: String): Option[String] =
    "Credential=([^/,]+)/".r.findFirstMatchIn(authorization).map(_.group(1))

  /** `bytes=a-b`, `bytes=a-` and `bytes=-n`, as inclusive offsets clipped to the object. */
  private[txd] def rangeOf(header: String, length: Int): Option[(Long, Long)] =
    "bytes=(\\d*)-(\\d*)".r.findFirstMatchIn(header).flatMap { m =>
      (m.group(1).toLongOption, m.group(2).toLongOption) match
        case (Some(from), Some(to)) => Some(from -> to.min(length - 1L))
        case (Some(from), None) => Some(from -> (length - 1L))
        case (None, Some(last)) => Some((length - last).max(0L) -> (length - 1L))
        case (None, None) => None
    }

  extension (requests: ConcurrentLinkedQueue[Request]) def all: List[Request] = requests.asScala.toList

  /** Every file `InMemoryFileIO` holds, by location. It has no way to list them, so its one map is
    * read directly: a private field of a library class, acceptable in a test fixture only.
    */
  private def stored: Map[String, Array[Byte]] =
    val field = classOf[InMemoryFileIO].getDeclaredField("IN_MEMORY_FILES")
    field.setAccessible(true)
    field.get(null).asInstanceOf[java.util.Map[String, Array[Byte]]].asScala.toMap

  private def queryOf(raw: String): Map[String, String] =
    Option(raw).toList
      .flatMap(_.split('&'))
      .map(_.split("=", 2))
      .map(parts => decode(parts(0)) -> parts.lift(1).fold("")(decode))
      .toMap

  private def decode(text: String) = java.net.URLDecoder.decode(text, UTF_8)

  private def xml(text: String) = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
