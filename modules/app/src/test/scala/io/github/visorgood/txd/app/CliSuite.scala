// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*

/** Parsing is separated from running, so it can be checked without touching a catalog. */
class CliSuite extends munit.FunSuite:

  /** A filesystem warehouse, which is what most of these cases are about. */
  private def at(location: String) = CatalogRef.at(location)

  test("ls takes a warehouse") {
    assertEquals(
      Cli.parse(List("ls", "/tmp/wh")),
      Right(Invocation.Ls(at("/tmp/wh"), Namespace.root, Cli.DefaultLimit))
    )
  }

  test("describe takes a warehouse and a table") {
    assertEquals(
      Cli.parse(List("describe", "/tmp/wh", "prod.events.clicks")),
      Right(Invocation.Describe(at("/tmp/wh"), Some(TableName.parse("prod.events.clicks"))))
    )
  }

  test("the table is optional: a table's directory or metadata file is one table already (R13)") {
    assertEquals(
      Cli.parse(List("describe", "/tmp/wh/prod/events/clicks")),
      Right(Invocation.Describe(at("/tmp/wh/prod/events/clicks"), None))
    )
    assertEquals(
      Cli.parse(List("snapshots", "s3://lake/clicks/metadata/v3.metadata.json", "-n", "2")),
      Right(Invocation.Snapshots(at("s3://lake/clicks/metadata/v3.metadata.json"), None, 2))
    )
  }

  test("a missing argument is an error, not a crash") {
    val help = Cli.parse(List("describe")).left.getOrElse(fail("expected a failure"))
    assert(help.errors.nonEmpty, help.toString)
  }

  test("an unknown subcommand is an error") {
    val help = Cli.parse(List("frobnicate")).left.getOrElse(fail("expected a failure"))
    assert(help.errors.nonEmpty, help.toString)
  }

  test("--help is not an error, so it must not exit non-zero") {
    val help = Cli.parse(List("--help")).left.getOrElse(fail("expected help"))
    assert(help.errors.isEmpty, help.toString)
  }

  test("ls takes an optional namespace and a limit") {
    assertEquals(
      Cli.parse(List("ls", "/tmp/wh", "prod.events", "-n", "5")),
      Right(Invocation.Ls(at("/tmp/wh"), Namespace.parse("prod.events"), 5))
    )
  }

  test("snapshots takes a warehouse, a table and a limit") {
    assertEquals(
      Cli.parse(List("snapshots", "/tmp/wh", "prod.events.clicks", "-n", "3")),
      Right(Invocation.Snapshots(at("/tmp/wh"), Some(TableName.parse("prod.events.clicks")), 3))
    )
  }

  test("refs takes a warehouse, a table and a limit") {
    assertEquals(
      Cli.parse(List("refs", "/tmp/wh", "prod.events.clicks")),
      Right(Invocation.Refs(at("/tmp/wh"), Some(TableName.parse("prod.events.clicks")), Cli.DefaultLimit))
    )
  }

  test("an http location is a REST catalog, and its warehouse comes from a flag") {
    assertEquals(
      Cli.parse(List("ls", "http://localhost:8181/catalog", "--warehouse", "demo")),
      Right(
        Invocation.Ls(CatalogRef.at("http://localhost:8181/catalog", Some("demo")), Namespace.root, Cli.DefaultLimit)
      )
    )
  }

  test("options and positional arguments mix, so a namespace can follow --warehouse") {
    assertEquals(
      Cli.parse(List("ls", "http://localhost:8181/catalog", "--warehouse", "demo", "prod.events")),
      Right(
        Invocation.Ls(
          CatalogRef.at("http://localhost:8181/catalog", Some("demo")),
          Namespace.parse("prod.events"),
          Cli.DefaultLimit
        )
      )
    )
  }

  test("a REST catalog with no --warehouse fails parsing, not the first request") {
    val help = Cli.parse(List("ls", "http://localhost:8181/catalog")).left.getOrElse(fail("expected a failure"))
    assert(help.errors.exists(_.contains("--warehouse")), help.errors.toString)
  }

  test("explore takes only a catalog, and a REST one still needs its warehouse") {
    assertEquals(Cli.parse(List("explore", "/tmp/wh")), Right(Invocation.Explore(at("/tmp/wh"))))
    val help = Cli.parse(List("explore", "http://localhost:8181/catalog")).left.getOrElse(fail("expected a failure"))
    assert(help.errors.exists(_.contains("--warehouse")), help.errors.toString)
  }

  test("a URL names a server and a path a warehouse, as Iceberg's own properties") {
    assertEquals(at("/tmp/wh"), CatalogRef(CatalogRef.Warehouse -> "/tmp/wh"))
    assertEquals(
      CatalogRef.at("https://example.test/catalog", Some("w")),
      CatalogRef(CatalogRef.Uri -> "https://example.test/catalog", CatalogRef.Warehouse -> "w")
    )
  }

  test("--type names the connector, and -p passes anything else to the catalog's client") {
    val parsed = Cli.parse(
      List("ls", "thrift://metastore:9083", "--type", "hive", "-p", "warehouse=s3://lake/wh", "-p", "token=a=b")
    )
    val expected = CatalogRef(
      CatalogRef.Warehouse -> "s3://lake/wh",
      CatalogRef.Type -> "hive",
      "token" -> "a=b"
    )
    assertEquals(parsed.map(_.catalog), Right(expected))
  }

  test("a property that is not key=value is rejected") {
    val Left(help) = Cli.parse(List("ls", "/tmp/wh", "-p", "token")): @unchecked
    assert(help.errors.exists(_.contains("expected key=value")), help.errors.toString)
  }

  test("a table name needs a name, not just a namespace") {
    val Left(help) = Cli.parse(List("describe", "/tmp/wh", "prod.")): @unchecked
    assert(help.errors.exists(_.contains("not a table name")), help.errors.toString)
  }
