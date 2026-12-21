// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Render.lines
import io.github.visorgood.txd.iceberg.{RestCatalog, Warehouse, WarehouseMissing}
import org.apache.iceberg.exceptions.{
  BadRequestException,
  ForbiddenException,
  NoSuchNamespaceException,
  NoSuchTableException,
  NoSuchWarehouseException,
  NotAuthorizedException,
  NotFoundException
}

import java.io.IOException
import java.net.{ConnectException, UnknownHostException}
import java.nio.file.Path

/** Classification and wording of user-facing errors, with every module's translations in place. */
class FailureSuite extends munit.FunSuite:

  /** A command pointed at a location, run as the command line would run it. */
  private def attempt(invocation: Invocation[CatalogRef]): Either[Failure, Unit] =
    Main.attempt(invocation.map(Target.At(_)))

  /** A filesystem warehouse, which is what most of these cases are about. */
  private def at(location: String) = CatalogRef.at(location)

  private val describing = Invocation.Describe(at("/wh"), Some(TableName.parse("prod.events.clicks")))
  private val listing = Invocation.Ls(at("/wh"), Namespace.parse("prod.events"), 10)

  /** The fixture warehouse, served over HTTP: for the failures only a REST catalog has. */
  private case class Served(dir: Path, server: RestCatalog)

  private val rest = FunFixture[Served](
    setup = _ =>
      val dir = Warehouse.createTemporary()
      Served(dir, RestCatalog.start(dir, "demo"))
    ,
    teardown = served =>
      served.server.close()
      Warehouse.deleteRecursively(served.dir)
  )

  // -- what the invocation knows about itself --------------------------------

  test("every invocation exposes the catalog it was pointed at") {
    val all = List(
      Invocation.Ls(at("/wh"), Namespace.root, 10),
      Invocation.Describe(at("/wh"), Some(TableName.parse("a.b"))),
      Invocation.Snapshots(at("/wh"), Some(TableName.parse("a.b")), 10),
      Invocation.Refs(at("/wh"), Some(TableName.parse("a.b")), 10)
    )
    assertEquals(all.map(_.catalog.location).distinct, List("/wh"))
  }

  test("the subject is the namespace for ls and the table for the rest") {
    assertEquals(listing.subject, "prod.events")
    assertEquals(describing.subject, "prod.events.clicks")
    assertEquals(Invocation.Ls(at("/wh"), Namespace.root, 10).subject, "")
  }

  // -- classification --------------------------------------------------------

  test("a missing table is reported against the name that was asked for") {
    assertEquals(
      Main.failure(new NoSuchTableException("Table does not exist: whatever"), describing),
      Failure.TableNotFound("prod.events.clicks", at("/wh"))
    )
  }

  test("a missing namespace is distinguished from a missing table") {
    assertEquals(
      Main.failure(new NoSuchNamespaceException("Namespace does not exist: "), listing),
      Failure.NamespaceNotFound("prod.events", at("/wh"))
    )
  }

  test("a missing warehouse is caught before Iceberg is asked anything") {
    // The catalog comes from the invocation, not from the exception: `NoSuchWarehouseException`
    // carries no path, and `WarehouseMissing` is only ever thrown for the location just asked
    // for. So the two always agree, and the invocation is the one that knows both kinds.
    val pointed = Invocation.Ls(at("/nope"), Namespace.root, 10)
    assertEquals(
      Main.failure(WarehouseMissing("/nope"), pointed),
      Failure.WarehouseNotFound(at("/nope"))
    )
    assertEquals(
      Main.failure(WarehouseMissing("/nope"), pointed).lines,
      List("error: not a warehouse: /nope", "       no such directory")
    )
  }

  test("storage that fails to read is unreadable storage") {
    assertEquals(Main.failure(new IOException("disk on fire"), describing), Failure.StorageUnreadable("disk on fire"))
  }

  test("an S3 client with no region or no keys of its own says what to set, not every provider it asked") {
    val region = software.amazon.awssdk.core.exception.SdkClientException.create(
      "Unable to load region from any of the providers in the chain DefaultAwsRegionProviderChain@1: [...]"
    )
    assertEquals(
      Main.failure(region, describing),
      Failure.StorageUnreadable("no AWS region: set AWS_REGION, or pass -p client.region=<region>")
    )
    val keys = software.amazon.awssdk.core.exception.SdkClientException.create(
      "Unable to load credentials from any of the providers in the chain AwsCredentialsProviderChain(...)"
    )
    Main.failure(keys, describing) match
      case Failure.StorageUnreadable(detail) => assert(detail.startsWith("no AWS credentials: set AWS_PROFILE"), detail)
      case other => fail(other.toString)
  }

  test("a SigV4 catalog with no keys or region to sign with is the catalog's to fix, not storage's") {
    val glue = Invocation.Ls(CatalogRef.at("https://glue.eu-west-1.amazonaws.com/iceberg"), Namespace.parse("prod"), 10)
    def signing(text: String) =
      val failed = software.amazon.awssdk.core.exception.SdkClientException.create(text)
      failed.setStackTrace(
        Array(
          StackTraceElement("software.amazon.awssdk.auth.credentials.AwsCredentialsProviderChain", "resolve", null, 1),
          StackTraceElement("org.apache.iceberg.aws.RESTSigV4AuthSession", "authenticate", null, 1)
        )
      )
      failed
    val keys = Main.failure(signing("Unable to load credentials from any of the providers in the chain"), glue)
    keys match
      case Failure.Misconfigured(source, List(problem)) =>
        assert(source.startsWith("catalog "), source)
        assert(problem.startsWith("no AWS credentials to sign its requests"), problem)
        assert(problem.contains("rest.access-key-id"), problem)
      case other => fail(other.toString)
    Main.failure(signing("Unable to load region from any of the providers in the chain"), glue) match
      case Failure.Misconfigured(_, List(problem)) => assert(problem.contains("rest.signing-region"), problem)
      case other => fail(other.toString)
  }

  test("a file the metadata names but storage does not have is missing, not unreadable, and named by its path") {
    val failure = Main.failure(new NotFoundException("Failed to open input stream for file: /wh/a.parquet"), describing)
    assertEquals(failure, Failure.FileMissing("/wh/a.parquet"))
    // A manifest read through Iceberg's Avro reader says it its own way.
    assertEquals(
      Main.failure(new NotFoundException("Failed to open file: /wh/m0.avro"), describing),
      Failure.FileMissing("/wh/m0.avro")
    )
    assertEquals(
      failure.lines,
      List(
        "error: the table names a file storage does not have",
        "       /wh/a.parquet",
        "       it was deleted outside the table format, or the table was copied without its data"
      )
    )
  }

  test("keys that have expired are access denied by storage, with how to get new ones, though S3 says 400") {
    val expired = software.amazon.awssdk.services.s3.model.S3Exception
      .builder()
      .statusCode(400)
      .awsErrorDetails(
        software.amazon.awssdk.awscore.exception.AwsErrorDetails
          .builder()
          .errorCode("ExpiredToken")
          .errorMessage("The provided token has expired.")
          .build()
      )
      .build()
    Main.failure(expired, describing) match
      case Failure.AccessDenied("storage", detail) => assert(detail.contains("loading the table again"), detail)
      case other => fail(s"expected access denied by storage, got ${other.toString}")
  }

  test("an identity provider refusing the client is access denied by it, not by the catalog") {
    val tokens = "http://idp.example/realms/lake/protocol/openid-connect/token"
    val rest = CatalogRef.at("http://localhost:8181/catalog", Some("demo")).updated("oauth2-server-uri", tokens)
    val listing = Invocation.Ls(rest, Namespace.root, 10)
    // As Iceberg's OAuth2 client words what Keycloak answers to a wrong secret, and to an unknown client.
    val refusals = List(
      BadRequestException("Malformed request: %s: %s", "unauthorized_client", "Invalid client credentials"),
      NotAuthorizedException("Not authorized: %s: %s", "invalid_client", "Invalid client")
    )
    for error <- refusals do assertEquals(Main.failure(error, listing), Failure.AccessDenied(tokens, error.getMessage))
  }

  test("a scope the identity provider does not grant says how to set one") {
    val rest = CatalogRef(Map("uri" -> "http://localhost:8181/catalog", "warehouse" -> "demo"), Some("lake"))
    val error = BadRequestException("Malformed request: %s: %s", "invalid_scope", "Invalid scopes: catalog")
    Main.failure(error, Invocation.Ls(rest, Namespace.root, 10)) match
      case Failure.Misconfigured("catalog lake", List(said, advice)) =>
        assertEquals(said, error.getMessage)
        assert(advice.contains("Iceberg asks for `catalog`"), advice)
      case other => fail(s"expected a misconfigured scope, got ${other.toString}")
  }

  test("an identity provider that does not answer is named, not the catalog") {
    val tokens = "http://localhost:30080/realms/iceberg/protocol/openid-connect/token"
    val rest = CatalogRef.at("http://localhost:8181/catalog", Some("demo")).updated("oauth2-server-uri", tokens)
    val listing = Invocation.Ls(rest, Namespace.root, 10)
    // As Iceberg's HTTP client words a refused connection: wrapped, with where it tried.
    val toProvider = RuntimeException(ConnectException("Connect to http://localhost:30080 failed: Connection refused"))
    val toCatalog = RuntimeException(ConnectException("Connect to http://localhost:8181 failed: Connection refused"))
    assertEquals(
      Main.failure(toProvider, listing),
      Failure.IdentityProviderUnreachable(tokens, "Connect to http://localhost:30080 failed: Connection refused")
    )
    assertEquals(
      Main.failure(toCatalog, listing),
      Failure.CatalogUnreachable(
        "http://localhost:8181/catalog",
        "Connect to http://localhost:8181 failed: Connection refused"
      )
    )
    val elsewhere = rest.updated("oauth2-server-uri", "https://idp.example.com/token")
    assertEquals(
      Main.failure(UnknownHostException("idp.example.com"), Invocation.Ls(elsewhere, Namespace.root, 10)),
      Failure.IdentityProviderUnreachable("https://idp.example.com/token", "idp.example.com")
    )
  }

  test("a catalog's own 401 is still the catalog's") {
    val rest =
      CatalogRef.at("http://localhost:8181/catalog", Some("demo")).updated("oauth2-server-uri", "http://idp/token")
    val error = NotAuthorizedException("Not authorized: Missing Authorization Header")
    assertEquals(
      Main.failure(error, Invocation.Ls(rest, Namespace.root, 10)),
      Failure.AccessDenied("http://localhost:8181/catalog", error.getMessage)
    )
  }

  test("a catalog refusing the credentials is access denied, whether 401 or 403") {
    val rest = CatalogRef.at("https://catalog.example/api", Some("lake"))
    val describe = Invocation.Describe(rest, Some(TableName.parse("prod.events.clicks")))
    for error <- List(
        new NotAuthorizedException("Not authorized: token expired"),
        new ForbiddenException("Forbidden: no grant")
      )
    do
      Main.failure(error, describe) match
        case Failure.AccessDenied(by, detail) =>
          assertEquals(by, "https://catalog.example/api")
          assertEquals(detail, error.getMessage)
        case other => fail(s"not access denied: ${other.toString}")
    assertEquals(
      Failure.AccessDenied("https://catalog.example/api", "Not authorized: token expired").lines,
      List("error: access denied by https://catalog.example/api", "       Not authorized: token expired")
    )
  }

  test("a corrupt file names the file, and what is wrong with it") {
    assertEquals(
      Failure.Corrupt("s3://lake/t/data/a.parquet", "not a Parquet file: it ends in abcd, not PAR1").lines,
      List(
        "error: cannot make sense of s3://lake/t/data/a.parquet",
        "       not a Parquet file: it ends in abcd, not PAR1"
      )
    )
  }

  test("a wrapped exception is classified by what it wraps") {
    // Hadoop, HTTP clients and thread pools all wrap; the outermost type says nothing.
    val wrapped = new RuntimeException("boom", new NoSuchTableException("Table does not exist"))
    assertEquals(Main.failure(wrapped, describing), Failure.TableNotFound("prod.events.clicks", at("/wh")))
  }

  test("a cyclic cause chain does not hang the classifier") {
    // The JVM refuses self-causation, but a two-step cycle is allowed and does occur.
    val outer = new RuntimeException("outer")
    val inner = new RuntimeException("inner", outer)
    outer.initCause(inner)
    assertEquals(Main.failure(outer, describing), Failure.Unexpected("RuntimeException", "outer"))
  }

  test("anything unrecognised keeps its class name so a bug report can start somewhere") {
    assertEquals(
      Main.failure(new IllegalStateException("no TableMetadata"), describing),
      Failure.Unexpected("IllegalStateException", "no TableMetadata")
    )
  }

  test("a null message does not become the string null") {
    val Failure.Unexpected(_, detail) =
      Main.failure(new RuntimeException(), describing): @unchecked
    assertEquals(detail, "java.lang.RuntimeException")
  }

  // -- wording ---------------------------------------------------------------

  test("a missing table suggests listing the namespace it should have been in") {
    assertEquals(
      Failure.TableNotFound("prod.events.clicks", at("/wh")).lines,
      List(
        "error: table not found: prod.events.clicks",
        "       list what is there: txd ls /wh prod.events"
      )
    )
  }

  test("a top-level namespace suggests listing the warehouse root, with no trailing argument") {
    assertEquals(
      Failure.NamespaceNotFound("prod", at("/wh")).lines.last,
      "       list what is there: txd ls /wh"
    )
  }

  test("parentOf drops the last segment") {
    assertEquals(Failure.parentOf("a.b.c"), "a.b")
    assertEquals(Failure.parentOf("a"), "")
  }

  // -- the whole path, end to end, without a subprocess ----------------------

  test("a failing command yields the failure instead of printing and exiting") {
    val warehouse = Warehouse.createTemporary()
    try
      assertEquals(
        attempt(Invocation.Describe(at(warehouse.toString), Some(TableName.parse("prod.events.nosuch")))),
        Left(Failure.TableNotFound("prod.events.nosuch", at(warehouse.toString)))
      )
      assertEquals(
        attempt(Invocation.Ls(at("/tmp/no-such-warehouse-here"), Namespace.root, 10)),
        Left(Failure.WarehouseNotFound(at("/tmp/no-such-warehouse-here")))
      )
    finally Warehouse.deleteRecursively(warehouse)
  }

  test("a command that works reports no failure") {
    val warehouse = Warehouse.createTemporary()
    try
      assertEquals(
        attempt(Invocation.Refs(at(warehouse.toString), Some(TableName.parse("prod.events.clicks")), 10)),
        Right(())
      )
    finally Warehouse.deleteRecursively(warehouse)
  }

  test("advice for a REST catalog repeats --warehouse, so the command it suggests parses") {
    val rest = CatalogRef.at("http://localhost:8181/catalog", Some("demo"))
    assertEquals(
      Failure.NamespaceNotFound("prod", rest).lines.last,
      "       list what is there: txd ls http://localhost:8181/catalog --warehouse demo"
    )
  }

  test("a refused connection blames the catalog, not storage") {
    val rest = CatalogRef.at("http://localhost:9/catalog", Some("demo"))
    assertEquals(
      Main.failure(new java.net.ConnectException("Connection refused"), Invocation.Ls(rest, Namespace.root, 10)),
      Failure.CatalogUnreachable("http://localhost:9/catalog", "Connection refused")
    )
  }

  test("a warehouse the REST catalog rejects is the same failure, worded for a catalog") {
    val rest = CatalogRef.at("http://localhost:8181/catalog", Some("nosuchwh"))
    val failure = Main.failure(
      new NoSuchWarehouseException("A warehouse 'nosuchwh' does not exist"),
      Invocation.Ls(rest, Namespace.root, 10)
    )
    assertEquals(failure, Failure.WarehouseNotFound(rest))
    assertEquals(
      failure.lines,
      List(
        "error: no such warehouse: nosuchwh",
        "       the catalog at http://localhost:8181/catalog has none by that name"
      )
    )
  }

  // -- against a REST catalog, end to end ------------------------------------

  rest.test("a warehouse the catalog does not have") { served =>
    val wrong = served.server.ref.updated(CatalogRef.Warehouse, "nosuch")
    assertEquals(attempt(Invocation.Ls(wrong, Namespace.root, 10)), Left(Failure.WarehouseNotFound(wrong)))
  }

  rest.test("a table that does not exist") { served =>
    val ref = served.server.ref
    assertEquals(
      attempt(Invocation.Describe(ref, Some(TableName.parse("prod.events.nosuch")))),
      Left(Failure.TableNotFound("prod.events.nosuch", ref))
    )
  }

  rest.test("a namespace that does not exist") { served =>
    val ref = served.server.ref
    assertEquals(
      attempt(Invocation.Ls(ref, Namespace.parse("nowhere"), 10)),
      Left(Failure.NamespaceNotFound("nowhere", ref))
    )
  }

  test("a catalog nobody is listening on") {
    // Port 9 is `discard`, which nothing runs nowadays, so the connection is refused at once.
    val ref = CatalogRef.at("http://127.0.0.1:9/catalog", Some("demo"))
    val result = attempt(Invocation.Ls(ref, Namespace.root, 10))
    assert(clue(result).left.exists(_.isInstanceOf[Failure.CatalogUnreachable]))
  }
