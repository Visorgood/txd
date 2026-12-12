// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.iceberg.*
import io.github.visorgood.txd.iceberg.RestCatalog.Guard
import org.apache.iceberg.catalog.Namespace as IcebergNamespace

import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Getting into a REST catalog that asks for credentials, each kind a hosted catalog asks for.
  *
  * The client is Iceberg's own `RESTCatalog`, as [[RestConnector]] configures it from a
  * reference's properties; the server is [[RestCatalog]] with a [[Guard]], which answers 401 to
  * a request without what it asks for. In `app` because SigV4's manager is iceberg-aws's, which
  * the `aws` module brings.
  */
class AuthSuite extends munit.FunSuite:

  /** One warehouse for the whole suite: every test only reads it, each through a server of its own. */
  private lazy val dir = Warehouse.createTemporary()

  override def afterAll(): Unit = Warehouse.deleteRecursively(dir)

  private def guarded[A](guard: Guard)(body: RestCatalog => A): A =
    val server = RestCatalog.start(dir, "demo", guard)
    try body(server)
    finally server.close()

  private def withProperties(server: RestCatalog, properties: (String, String)*): CatalogRef =
    CatalogRef(server.ref.properties ++ properties)

  /** The namespaces at the root, through the connector, or what went wrong as the user sees it. */
  private def list(ref: CatalogRef): Either[Failure, List[CatalogEntry]] =
    try Right(Using.resource(RestConnector.client(ref))(Iceberg.list(_, IcebergNamespace.empty)))
    catch case error: Exception => Left(Main.failure(error, Invocation.Ls(ref, Namespace.root, 10)))

  private def deniedByCatalog(result: Either[Failure, ?], server: RestCatalog): Unit = result match
    case Left(Failure.AccessDenied(by, detail)) =>
      assertEquals(by, server.uri)
      assert(detail.contains("Not authorized"), detail)
    case other => fail(s"expected access denied by the catalog, got ${other.toString}")

  private val namespaces = List("prod", "staging")

  test("none: a catalog that asks for nothing is listed with nothing") {
    guarded(Guard.Open) { server =>
      assertEquals(list(server.ref).map(_.map(_.fullName)), Right(namespaces))
      assertEquals(server.requests.asScala.toList.flatMap(_.authorization), Nil)
    }
  }

  test("basic: a user and a password; without them, the catalog denies access") {
    guarded(Guard.Basic("reader", "s3cret")) { server =>
      val ref = withProperties(
        server,
        "rest.auth.type" -> "basic",
        "rest.auth.basic.username" -> "reader",
        "rest.auth.basic.password" -> "s3cret"
      )
      assertEquals(list(ref).map(_.map(_.fullName)), Right(namespaces))
      deniedByCatalog(list(server.ref), server)
    }
  }

  test("a bearer token, with no rest.auth.type: a token means oauth2, as Iceberg infers it") {
    guarded(Guard.Bearer("t0ken")) { server =>
      assertEquals(RestAuth.of(withProperties(server, "token" -> "t0ken")), Right(RestAuth.BearerToken))
      assertEquals(list(withProperties(server, "token" -> "t0ken")).map(_.size), Right(2))
      deniedByCatalog(list(withProperties(server, "token" -> "wrong")), server)
    }
  }

  test("client credentials are exchanged for a token at oauth2-server-uri, and the token opens the catalog") {
    guarded(Guard.Tokens("txd", "s3cret", lifetimeSeconds = 60)) { server =>
      val ref = withProperties(
        server,
        "credential" -> "txd:s3cret",
        "oauth2-server-uri" -> s"${server.uri}/oauth/tokens",
        "scope" -> "lakekeeper"
      )
      assertEquals(RestAuth.of(ref), Right(RestAuth.ClientCredentials))
      assertEquals(list(ref).map(_.size), Right(2))
      assertEquals(server.grants.asScala.toList, List("client_credentials"))
      val wrong = ref.updated("credential", "txd:guess")
      list(wrong) match
        case Left(Failure.AccessDenied(_, _)) | Left(Failure.Unexpected(_, _)) => ()
        case other => fail(s"expected the token request to be refused, got ${other.toString}")
    }
  }

  test("a token is renewed before it expires, by asking again with the client credentials") {
    guarded(Guard.Tokens("txd", "s3cret", lifetimeSeconds = 2)) { server =>
      val ref =
        withProperties(server, "credential" -> "txd:s3cret", "oauth2-server-uri" -> s"${server.uri}/oauth/tokens")
      Using.resource(RestConnector.client(ref)) { client =>
        assertEquals(Iceberg.list(client, IcebergNamespace.empty).size, 2)
        // Iceberg renews at nine tenths of a token's life; the first one is dead at two seconds.
        Thread.sleep(2600)
        assertEquals(Iceberg.list(client, IcebergNamespace.empty).size, 2)
      }
      assertEquals(server.grants.asScala.toList.take(2), List("client_credentials", "client_credentials"))
    }
  }

  test("Iceberg's own default renews by token exchange, which a provider that does not allow it refuses") {
    // Why ClientCredentials turns exchange off: Keycloak, unless told otherwise, refuses exactly
    // this request. With real lifetimes the retries end before the token does, and the session
    // dies with it; here the second grant shows the request that would be refused.
    guarded(Guard.Tokens("txd", "s3cret", lifetimeSeconds = 2)) { server =>
      val ref = withProperties(
        server,
        "credential" -> "txd:s3cret",
        "oauth2-server-uri" -> s"${server.uri}/oauth/tokens",
        "token-exchange-enabled" -> "true"
      )
      Using.resource(RestConnector.client(ref)) { client =>
        assertEquals(Iceberg.list(client, IcebergNamespace.empty).size, 2)
        Thread.sleep(2200)
      }
      assertEquals(server.grants.asScala.toList.lift(1), Some("urn:ietf:params:oauth:grant-type:token-exchange"))
    }
  }

  test("sigv4 signs every request for the service rest.signing-name names") {
    guarded(Guard.Signed("glue")) { server =>
      val keys = Seq("rest.access-key-id" -> "AKIDEXAMPLE", "rest.secret-access-key" -> "secret")
      val ref = withProperties(
        server,
        Seq("rest.auth.type" -> "sigv4", "rest.signing-name" -> "glue", "rest.signing-region" -> "eu-west-1") ++ keys*
      )
      assertEquals(list(ref).map(_.size), Right(2))
      val signed = server.requests.asScala.toList.flatMap(_.authorization)
      assert(signed.nonEmpty && signed.forall(_.contains("/eu-west-1/glue/aws4_request")), signed)
      // Signed for another service, the scope is wrong, and the catalog says no.
      deniedByCatalog(list(ref.updated("rest.signing-name", "execute-api")), server)
    }
  }

  test("what a strategy cannot do without is named before anything is sent") {
    guarded(Guard.Open) { server =>
      assertEquals(
        list(withProperties(server, "rest.auth.type" -> "basic", "rest.auth.basic.username" -> "reader")),
        Left(Failure.Misconfigured("catalog demo", List("basic needs rest.auth.basic.password")))
      )
      assertEquals(
        list(withProperties(server, "rest.auth.type" -> "oauth2")),
        Left(Failure.Misconfigured("catalog demo", List("oauth2 needs token or credential")))
      )
      assertEquals(server.requests.asScala.toList, Nil)
    }
  }

  test("an authentication type this build has no manager for is unsupported, and the types it has are named") {
    val ref = CatalogRef.at("http://localhost:1/catalog", Some("demo")).updated("rest.auth.type", "google")
    assertEquals(
      RestAuth.of(ref),
      Left(Failure.Unsupported("rest.auth.type", "google", List("none", "basic", "oauth2", "sigv4")))
    )
  }

  test("access: vended credentials unless said otherwise; client keys ask for nothing; anything else is unsupported") {
    val ref = CatalogRef.at("http://localhost:1/catalog", Some("demo"))
    assertEquals(RestAccess.of(ref), Right(RestAccess.VendedCredentials))
    assertEquals(RestAccess.of(ref.updated("access", "client-keys")).map(_.properties), Right(Map.empty))
    assertEquals(
      RestAccess.of(ref.updated("access", "remote-signing")),
      Left(Failure.Unsupported("access", "remote-signing", List("vended-credentials", "client-keys")))
    )
  }

  test("with client keys no delegation is asked for, and the tool's own key never reaches the client") {
    guarded(Guard.Open) { server =>
      val ref = withProperties(server, "access" -> "client-keys")
      assert(RestConnector.properties(ref).exists(!_.contains("access")), RestConnector.properties(ref).toString)
      Using.resource(RestConnector.client(ref)) { client =>
        val _ = client.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("prod", "events", "clicks"))
      }
      assertEquals(server.delegations.asScala.toList, List(""))
    }
  }
