// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*

/** Parsing is separated from running, so it can be checked without touching a catalog. */
class CliSuite extends munit.FunSuite:

  /** A filesystem warehouse, which is what most of these cases are about. */
  private def at(location: String) = CatalogRef(location, None)

  test("ls takes a warehouse") {
    assertEquals(Cli.parse(List("ls", "/tmp/wh")), Right(Invocation.Ls(at("/tmp/wh"), None, Cli.DefaultLimit)))
  }

  test("describe takes a warehouse and a table") {
    assertEquals(
      Cli.parse(List("describe", "/tmp/wh", "prod.events.clicks")),
      Right(Invocation.Describe(at("/tmp/wh"), "prod.events.clicks"))
    )
  }

  test("a missing argument is an error, not a crash") {
    val help = Cli.parse(List("describe", "/tmp/wh")).left.getOrElse(fail("expected a failure"))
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
      Right(Invocation.Ls(at("/tmp/wh"), Some("prod.events"), 5))
    )
  }

  test("snapshots takes a warehouse, a table and a limit") {
    assertEquals(
      Cli.parse(List("snapshots", "/tmp/wh", "prod.events.clicks", "-n", "3")),
      Right(Invocation.Snapshots(at("/tmp/wh"), "prod.events.clicks", 3))
    )
  }

  test("refs takes a warehouse, a table and a limit") {
    assertEquals(
      Cli.parse(List("refs", "/tmp/wh", "prod.events.clicks")),
      Right(Invocation.Refs(at("/tmp/wh"), "prod.events.clicks", Cli.DefaultLimit))
    )
  }

  test("an http location is a REST catalog, and its warehouse comes from a flag") {
    assertEquals(
      Cli.parse(List("ls", "http://localhost:8181/catalog", "--warehouse", "demo")),
      Right(Invocation.Ls(CatalogRef("http://localhost:8181/catalog", Some("demo")), None, Cli.DefaultLimit))
    )
  }

  test("options and positional arguments mix, so a namespace can follow --warehouse") {
    assertEquals(
      Cli.parse(List("ls", "http://localhost:8181/catalog", "--warehouse", "demo", "prod.events")),
      Right(
        Invocation.Ls(CatalogRef("http://localhost:8181/catalog", Some("demo")), Some("prod.events"), Cli.DefaultLimit)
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

  test("the location's scheme is what decides the kind") {
    assertEquals(at("/tmp/wh").isUri, false)
    assertEquals(CatalogRef("https://example.test/catalog", Some("w")).isUri, true)
  }
