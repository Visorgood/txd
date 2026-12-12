// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Render.lines
import io.github.visorgood.txd.iceberg.Warehouse

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

/** The catalogs file: what it holds, what it says when it is wrong, and how a name on the command
  * line becomes the catalog a command connects to.
  */
class CatalogsFileSuite extends munit.FunSuite:

  private val path = Path.of("/home/me/.config/txd/catalogs.yaml")

  private def parsed(text: String): CatalogsFile =
    CatalogsFile.parse(path, text).fold(problems => fail(problems.toList.mkString("\n")), identity)

  private def problems(text: String): List[String] =
    CatalogsFile.parse(path, text).fold(_.toList, file => fail(s"expected problems, parsed ${file.toString}"))

  private val example =
    """default: lakekeeper
      |catalogs:
      |  lakekeeper:
      |    uri: http://localhost:8181/catalog
      |    warehouse: demo
      |    credential: ${env:LAKEKEEPER_CREDENTIAL}
      |    oauth2-server-uri: http://localhost:30080/realms/iceberg/protocol/openid-connect/token
      |    scope: lakekeeper
      |  glue:
      |    uri: https://glue.eu-west-1.amazonaws.com/iceberg
      |    warehouse: 012345678901
      |    rest.auth.type: sigv4
      |    rest:
      |      signing-name: glue
      |      signing-region: eu-west-1
      |    token-refresh-enabled: false
      |    access: client-keys
      |""".stripMargin

  test("catalogs by name, each the properties its client takes, values as written") {
    val file = parsed(example)
    assertEquals(file.default, Some("lakekeeper"))
    assertEquals(file.catalogs.keySet, Set("lakekeeper", "glue"))
    val glue = file.catalogs("glue")
    assertEquals(glue.name, Some("glue"))
    assertEquals(
      glue.properties,
      Map(
        "uri" -> "https://glue.eu-west-1.amazonaws.com/iceberg",
        // An account id, not the number 12345678901.
        "warehouse" -> "012345678901",
        "rest.auth.type" -> "sigv4",
        "rest.signing-name" -> "glue",
        "rest.signing-region" -> "eu-west-1",
        "token-refresh-enabled" -> "false",
        "access" -> "client-keys"
      )
    )
    // A reference stays one until a command uses the catalog.
    assertEquals(file.catalogs("lakekeeper").get("credential"), Some("${env:LAKEKEEPER_CREDENTIAL}"))
  }

  test("every problem in the file at once, each with its line") {
    val text =
      """default: nowhere
        |catalog: typo
        |catalogs:
        |  a:
        |    uri: http://x/catalog
        |    uri: http://y/catalog
        |    scope:
        |    endpoints: [one, two]
        |  b: just-a-string
        |""".stripMargin
    assertEquals(
      problems(text),
      List(
        "line 2: unknown key 'catalog': the top has only default: and catalogs:",
        "catalogs.a.uri is given more than once",
        "line 7: catalogs.a.scope has no value",
        "line 8: catalogs.a.endpoints is to be a single value, not a list or a map",
        "line 9: catalogs.b: is to hold the catalog's properties"
      )
    )
  }

  test("a default that names no catalog, a key that is two after joining, and YAML that is not YAML") {
    assertEquals(
      problems("default: nowhere\ncatalogs:\n  a:\n    uri: http://x/catalog\n"),
      List("default: names 'nowhere', which is not among the catalogs")
    )
    assertEquals(
      problems("catalogs:\n  a:\n    s3.endpoint: one\n    s3:\n      endpoint: two\n"),
      List("catalogs.a.s3.endpoint is given more than once")
    )
    val List(broken) = problems("catalogs:\n  a: [unclosed\n"): @unchecked
    assert(broken.startsWith("line 3: "), broken)
    assertEquals(problems(""), List("the file is empty: expected catalogs: and, under it, one catalog or more"))
    assertEquals(problems("catalogs: {}\n"), List("line 1: catalogs: is empty: name one catalog at least"))
  }

  test("the catalog named, else the default, else the only one; otherwise the names there are") {
    val file = parsed(example)
    assertEquals(file.catalog(Some("glue")).map(_.name), Right(Some("glue")))
    assertEquals(file.catalog(None).map(_.name), Right(Some("lakekeeper")))
    assertEquals(
      file.catalog(Some("prod")),
      Left(Failure.Misconfigured(path.toString, List("no catalog 'prod' in it; it has glue, lakekeeper")))
    )
    assertEquals(file.copy(default = None).catalog(None).left.map(_.lines.length), Left(2))
    assertEquals(parsed("catalogs:\n  only:\n    warehouse: /tmp/wh\n").catalog(None).map(_.name), Right(Some("only")))
  }

  test("references are read from the environment and from files; what cannot be read is named, never shown") {
    val secret = Files.createTempFile("txd-secret", ".txt")
    try
      Files.writeString(secret, "from-a-file\n", UTF_8)
      val ref = CatalogRef(
        Map(
          "credential" -> "${env:CLIENT_ID}:${env:CLIENT_SECRET}",
          "token" -> s"$${file:${secret.toString}}",
          "uri" -> "http://localhost:8181/catalog"
        ),
        Some("lake")
      )
      val env = Map("CLIENT_ID" -> "txd", "CLIENT_SECRET" -> "s3cret")
      assertEquals(
        CatalogsFile.expand(ref, env).map(_.properties),
        Right(Map("credential" -> "txd:s3cret", "token" -> "from-a-file", "uri" -> "http://localhost:8181/catalog"))
      )
      assertEquals(
        CatalogsFile.expand(ref.updated("token", "${file:/no/such/file}"), Map("CLIENT_ID" -> "txd")),
        Left(
          Failure.Misconfigured(
            "catalog lake",
            List("credential: environment variable CLIENT_SECRET is not set", "token: cannot read /no/such/file")
          )
        )
      )
    finally Files.delete(secret)
  }

  test("the file is TXD_CONFIG, else under XDG_CONFIG_HOME, else under ~/.config") {
    assertEquals(CatalogsFile.location(Map("TXD_CONFIG" -> "/etc/txd.yaml", "HOME" -> "/h")), Path.of("/etc/txd.yaml"))
    assertEquals(
      CatalogsFile.location(Map("XDG_CONFIG_HOME" -> "/x", "HOME" -> "/h")),
      Path.of("/x/txd/catalogs.yaml")
    )
    assertEquals(CatalogsFile.location(Map("HOME" -> "/h")), Path.of("/h/.config/txd/catalogs.yaml"))
  }

  test("a name becomes the file's catalog, references read, the command line's flags over it") {
    withFile("catalogs:\n  lake:\n    uri: http://localhost:8181/catalog\n    warehouse: demo\n    token: ${env:T}\n") {
      env =>
        val resolved = Main.resolve(Target.Named(Some("lake"), Map("warehouse" -> "other")), env + ("T" -> "abc"))
        assertEquals(
          resolved,
          Right(
            CatalogRef(
              Map("uri" -> "http://localhost:8181/catalog", "warehouse" -> "other", "token" -> "abc"),
              Some("lake")
            )
          )
        )
        // An error's advice names it by name, which brings its credentials back with it.
        assertEquals(
          resolved.map(ref => Failure.NamespaceNotFound("prod.events", ref).lines.last),
          Right("       list what is there: txd ls -c lake prod")
        )
    }
  }

  test("a warehouse that is not there says, for a catalog of the file, that the file is where to fix it") {
    withFile("default: local\ncatalogs:\n  local:\n    warehouse: /no/such/warehouse\n") { env =>
      Main.attempt(Invocation.Explore(Target.Named(None, Map.empty)), env) match
        case Left(failure) =>
          assertEquals(
            failure.lines,
            List(
              "error: not a warehouse: /no/such/warehouse",
              "       no such directory",
              "       it is catalog local's, in the catalogs file"
            )
          )
        case Right(_) => fail("expected the warehouse to be missing")
    }
  }

  test("no location and no catalogs file: what to do, and where the file would be") {
    val env = Map("HOME" -> "/nonexistent-home")
    val file = "/nonexistent-home/.config/txd/catalogs.yaml"
    assertEquals(Main.resolve(Target.Named(None, Map.empty), env), Left(Failure.CatalogNotGiven(None, file)))
    assertEquals(
      Failure.CatalogNotGiven(None, file).lines,
      List(
        "error: no catalog given",
        "       name a location: a warehouse directory, a table's directory or metadata file, a REST catalog's URI",
        s"       or a catalog of the catalogs file with -c; there is none at $file"
      )
    )
    assertEquals(
      Main.resolve(Target.Named(Some("prod"), Map.empty), env).left.map(_.lines),
      Left(List("error: no catalog 'prod': there is no catalogs file", s"       it would be $file"))
    )
    assertEquals(
      Main.resolve(Target.Named(None, Map.empty), Map("TXD_CONFIG" -> "/no/such.yaml")),
      Left(Failure.Misconfigured("/no/such.yaml", List("TXD_CONFIG names it, and there is no such file")))
    )
  }

  test("a command reaches a table through the catalogs file's default") {
    val warehouse = Warehouse.createTemporary()
    try
      withFile(s"default: local\ncatalogs:\n  local:\n    warehouse: ${warehouse.toString}\n") { env =>
        val invocation = Invocation.Describe(Target.Named(None, Map.empty), Some(TableName.parse("prod.events.clicks")))
        assertEquals(Main.attempt(invocation, env), Right(()))
        assertEquals(
          Main.attempt(Invocation.Describe(Target.Named(None, Map.empty), Some(TableName.parse("a.b"))), env),
          Left(Failure.TableNotFound("a.b", CatalogRef(Map("warehouse" -> warehouse.toString), Some("local"))))
        )
      }
    finally Warehouse.deleteRecursively(warehouse)
  }

  /** A catalogs file holding `text`, and an environment that points at it. */
  private def withFile[A](text: String)(body: Map[String, String] => A): A =
    val file = Files.createTempFile("catalogs", ".yaml")
    try
      Files.writeString(file, text, UTF_8)
      body(Map("TXD_CONFIG" -> file.toString))
    finally Files.delete(file)
