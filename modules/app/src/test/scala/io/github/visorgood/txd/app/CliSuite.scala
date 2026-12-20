// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*

/** Parsing is separated from running, so it can be checked without touching a catalog. */
class CliSuite extends munit.FunSuite:

  /** A command line that asks for a command, as the command it asks for. */
  private def parse(args: List[String]): Either[com.monovore.decline.Help, Invocation[Target]] =
    Cli.parse(args).map {
      case Request.Run(invocation) => invocation
      case Request.Version => fail(s"asked for the version: ${args.mkString(" ")}")
      case Request.Demo(_) => fail(s"asked for the demo: ${args.mkString(" ")}")
    }

  test("no arguments at all is the help, not an error") {
    Cli.parse(Nil) match
      case Left(help) =>
        assertEquals(help.errors, Nil)
        assert(help.toString.contains("Interactively explore"), help.toString)
      case Right(request) => fail(s"expected the help, got ${request.toString}")
  }

  test("demo needs no catalog; --at says where to keep it") {
    assertEquals(Cli.parse(List("demo")), Right(Request.Demo(None)))
    assertEquals(Cli.parse(List("demo", "--at", "/tmp/d")), Right(Request.Demo(Some("/tmp/d"))))
    assert(Cli.parse(List("demo", "/tmp/wh")).isLeft)
  }

  test("--version asks for the version, and a build run from its jar knows it") {
    assertEquals(Cli.parse(List("--version")), Right(Request.Version))
    assert(Main.version.nonEmpty)
  }

  /** A filesystem warehouse, which is what most of these cases are about. */
  private def at(location: String): Target = Target.At(CatalogRef.at(location))

  test("a metastore's address needs no --warehouse, a REST catalog's does") {
    assertEquals(
      parse(List("ls", "thrift://metastore:9083", "prod")),
      Right(
        Invocation.Ls(
          Target.At(CatalogRef(CatalogRef.Uri -> "thrift://metastore:9083")),
          Namespace.of("prod"),
          Cli.DefaultLimit
        )
      )
    )
    assert(parse(List("ls", "https://catalog.example.com")).isLeft)
  }

  test("ls takes a warehouse") {
    assertEquals(
      parse(List("ls", "/tmp/wh")),
      Right(Invocation.Ls(at("/tmp/wh"), Namespace.root, Cli.DefaultLimit))
    )
  }

  test("describe takes a warehouse and a table") {
    assertEquals(
      parse(List("describe", "/tmp/wh", "prod.events.clicks")),
      Right(Invocation.Describe(at("/tmp/wh"), Some(TableName.parse("prod.events.clicks"))))
    )
  }

  test("the table is optional: a table's directory or metadata file is one table already (R13)") {
    assertEquals(
      parse(List("describe", "/tmp/wh/prod/events/clicks")),
      Right(Invocation.Describe(at("/tmp/wh/prod/events/clicks"), None))
    )
    assertEquals(
      parse(List("snapshots", "s3://lake/clicks/metadata/v3.metadata.json", "-n", "2")),
      Right(Invocation.Snapshots(at("s3://lake/clicks/metadata/v3.metadata.json"), None, 2))
    )
  }

  test("no location means the catalogs file's default; a location and -c is one catalog too many") {
    assertEquals(parse(List("describe")), Right(Invocation.Describe(Target.Named(None, Map.empty), None)))
    assertEquals(parse(List("explore")), Right(Invocation.Explore(Target.Named(None, Map.empty))))
    for args <- List(List("explore", "/tmp/wh", "-c", "prod"), List("describe", "/tmp/wh", "a.b", "-c", "prod")) do
      val help = parse(args).left.getOrElse(fail(s"expected a failure: ${args.mkString(" ")}"))
      assert(help.errors.exists(_.contains("not both")), help.errors.toString)
  }

  test("with -c, the first positional argument is what comes after the catalog") {
    assertEquals(
      parse(List("describe", "-c", "prod", "prod.events.clicks")),
      Right(Invocation.Describe(Target.Named(Some("prod"), Map.empty), Some(TableName.parse("prod.events.clicks"))))
    )
    assertEquals(
      parse(List("ls", "--catalog", "prod", "prod.events", "-n", "3")),
      Right(Invocation.Ls(Target.Named(Some("prod"), Map.empty), Namespace.parse("prod.events"), 3))
    )
    assertEquals(
      parse(List("explore", "-c", "prod")),
      Right(Invocation.Explore(Target.Named(Some("prod"), Map.empty)))
    )
  }

  test("flags with -c are laid over the named catalog, -p last") {
    assertEquals(
      parse(List("explore", "-c", "prod", "--warehouse", "other", "-p", "scope=x", "-p", "warehouse=last")),
      Right(Invocation.Explore(Target.Named(Some("prod"), Map(CatalogRef.Warehouse -> "last", "scope" -> "x"))))
    )
  }

  test("--warehouse says nothing about a path, which is the warehouse") {
    assertEquals(parse(List("explore", "/tmp/wh", "--warehouse", "demo")), Right(Invocation.Explore(at("/tmp/wh"))))
  }

  test("an unknown subcommand is an error") {
    val help = parse(List("frobnicate")).left.getOrElse(fail("expected a failure"))
    assert(help.errors.nonEmpty, help.toString)
  }

  test("--help is not an error, so it must not exit non-zero; -h is the same") {
    for args <- List(List("--help"), List("-h"), List("explore", "-h")) do
      val help = parse(args).left.getOrElse(fail(s"expected help: ${args.mkString(" ")}"))
      assert(help.errors.isEmpty, help.toString)
  }

  test("the help lists demo and explore first") {
    val help = parse(List("--help")).left.getOrElse(fail("expected help")).toString
    val commands = List("demo", "explore", "ls", "describe").map(name => help.indexOf(s"\n    $name"))
    assert(commands.forall(_ >= 0) && commands == commands.sorted, help)
  }

  test("ls takes an optional namespace and a limit") {
    assertEquals(
      parse(List("ls", "/tmp/wh", "prod.events", "-n", "5")),
      Right(Invocation.Ls(at("/tmp/wh"), Namespace.parse("prod.events"), 5))
    )
  }

  test("snapshots takes a warehouse, a table and a limit") {
    assertEquals(
      parse(List("snapshots", "/tmp/wh", "prod.events.clicks", "-n", "3")),
      Right(Invocation.Snapshots(at("/tmp/wh"), Some(TableName.parse("prod.events.clicks")), 3))
    )
  }

  test("refs takes a warehouse, a table and a limit") {
    assertEquals(
      parse(List("refs", "/tmp/wh", "prod.events.clicks")),
      Right(Invocation.Refs(at("/tmp/wh"), Some(TableName.parse("prod.events.clicks")), Cli.DefaultLimit))
    )
  }

  test("an http location is a REST catalog, and its warehouse comes from a flag") {
    assertEquals(
      parse(List("ls", "http://localhost:8181/catalog", "--warehouse", "demo")),
      Right(
        Invocation.Ls(
          Target.At(CatalogRef.at("http://localhost:8181/catalog", Some("demo"))),
          Namespace.root,
          Cli.DefaultLimit
        )
      )
    )
  }

  test("options and positional arguments mix, so a namespace can follow --warehouse") {
    assertEquals(
      parse(List("ls", "http://localhost:8181/catalog", "--warehouse", "demo", "prod.events")),
      Right(
        Invocation.Ls(
          Target.At(CatalogRef.at("http://localhost:8181/catalog", Some("demo"))),
          Namespace.parse("prod.events"),
          Cli.DefaultLimit
        )
      )
    )
  }

  test("a REST catalog with no --warehouse fails parsing, not the first request") {
    val help = parse(List("ls", "http://localhost:8181/catalog")).left.getOrElse(fail("expected a failure"))
    assert(help.errors.exists(_.contains("--warehouse")), help.errors.toString)
  }

  test("explore takes only a catalog, and a REST one still needs its warehouse") {
    assertEquals(parse(List("explore", "/tmp/wh")), Right(Invocation.Explore(at("/tmp/wh"))))
    val help = parse(List("explore", "http://localhost:8181/catalog")).left.getOrElse(fail("expected a failure"))
    assert(help.errors.exists(_.contains("--warehouse")), help.errors.toString)
  }

  test("a URL names a server and a path a warehouse, as Iceberg's own properties") {
    assertEquals(CatalogRef.at("/tmp/wh"), CatalogRef(CatalogRef.Warehouse -> "/tmp/wh"))
    assertEquals(CatalogRef.at("thrift://metastore:9083"), CatalogRef(CatalogRef.Uri -> "thrift://metastore:9083"))
    assertEquals(
      CatalogRef.at("https://example.test/catalog", Some("w")),
      CatalogRef(CatalogRef.Uri -> "https://example.test/catalog", CatalogRef.Warehouse -> "w")
    )
  }

  test("--type names the connector, and -p passes anything else to the catalog's client") {
    val parsed = parse(
      List("ls", "thrift://metastore:9083", "--type", "hive", "-p", "warehouse=s3://lake/wh", "-p", "token=a=b")
    )
    val expected = CatalogRef(
      CatalogRef.Uri -> "thrift://metastore:9083",
      CatalogRef.Warehouse -> "s3://lake/wh",
      CatalogRef.Type -> "hive",
      "token" -> "a=b"
    )
    assertEquals(parsed.map(_.catalog), Right(Target.At(expected)))
  }

  test("a property that is not key=value is rejected") {
    val Left(help) = parse(List("ls", "/tmp/wh", "-p", "token")): @unchecked
    assert(help.errors.exists(_.contains("expected key=value")), help.errors.toString)
  }

  test("a table name needs a name, not just a namespace") {
    val Left(help) = parse(List("describe", "/tmp/wh", "prod.")): @unchecked
    assert(help.errors.exists(_.contains("not a table name")), help.errors.toString)
  }
