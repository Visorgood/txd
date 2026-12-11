// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.Render.lines
import org.apache.iceberg.exceptions.{
  NoSuchNamespaceException,
  NoSuchTableException,
  NoSuchWarehouseException,
  NotFoundException
}

import java.io.IOException

/** Classification and wording of user-facing errors. */
class FailureSuite extends munit.FunSuite:

  /** A filesystem warehouse, which is what most of these cases are about. */
  private def at(location: String) = CatalogRef(location, None)

  private val describing = Invocation.Describe(at("/wh"), "prod.events.clicks")
  private val listing = Invocation.Ls(at("/wh"), Some("prod.events"), 10)

  // -- what the invocation knows about itself --------------------------------

  test("every invocation exposes the catalog it was pointed at") {
    val all = List(
      Invocation.Ls(at("/wh"), None, 10),
      Invocation.Describe(at("/wh"), "a.b"),
      Invocation.Snapshots(at("/wh"), "a.b", 10),
      Invocation.Refs(at("/wh"), "a.b", 10)
    )
    assertEquals(all.map(_.catalog.location).distinct, List("/wh"))
  }

  test("the subject is the namespace for ls and the table for the rest") {
    assertEquals(listing.subject, "prod.events")
    assertEquals(describing.subject, "prod.events.clicks")
    assertEquals(Invocation.Ls(at("/wh"), None, 10).subject, "")
  }

  // -- classification --------------------------------------------------------

  test("a missing table is reported against the name that was asked for") {
    assertEquals(
      Failure.from(new NoSuchTableException("Table does not exist: whatever"), describing),
      Failure.TableNotFound("prod.events.clicks", at("/wh"))
    )
  }

  test("a missing namespace is distinguished from a missing table") {
    assertEquals(
      Failure.from(new NoSuchNamespaceException("Namespace does not exist: "), listing),
      Failure.NamespaceNotFound("prod.events", at("/wh"))
    )
  }

  test("a missing warehouse is caught before Iceberg is asked anything") {
    // The catalog comes from the invocation, not from the exception: `NoSuchWarehouseException`
    // carries no path, and `WarehouseMissing` is only ever thrown for the location just asked
    // for. So the two always agree, and the invocation is the one that knows both kinds.
    val pointed = Invocation.Ls(at("/nope"), None, 10)
    assertEquals(
      Failure.from(WarehouseMissing("/nope"), pointed),
      Failure.WarehouseNotFound(at("/nope"))
    )
    assertEquals(
      Failure.from(WarehouseMissing("/nope"), pointed).lines,
      List("error: not a warehouse: /nope", "       no such directory")
    )
  }

  test("storage problems are grouped, whichever exception carried them") {
    val fromIceberg = Failure.from(new NotFoundException("gone"), describing)
    val fromJava = Failure.from(new IOException("disk on fire"), describing)
    assertEquals(fromIceberg, Failure.StorageUnreadable("gone"))
    assertEquals(fromJava, Failure.StorageUnreadable("disk on fire"))
  }

  test("a wrapped exception is classified by what it wraps") {
    // Hadoop, HTTP clients and thread pools all wrap; the outermost type says nothing.
    val wrapped = new RuntimeException("boom", new NoSuchTableException("Table does not exist"))
    assertEquals(Failure.from(wrapped, describing), Failure.TableNotFound("prod.events.clicks", at("/wh")))
  }

  test("a cyclic cause chain does not hang the classifier") {
    // The JVM refuses self-causation, but a two-step cycle is allowed and does occur.
    val outer = new RuntimeException("outer")
    val inner = new RuntimeException("inner", outer)
    outer.initCause(inner)
    assertEquals(Failure.from(outer, describing), Failure.Unexpected("RuntimeException", "outer"))
  }

  test("anything unrecognised keeps its class name so a bug report can start somewhere") {
    assertEquals(
      Failure.from(new IllegalStateException("no TableMetadata"), describing),
      Failure.Unexpected("IllegalStateException", "no TableMetadata")
    )
  }

  test("a null message does not become the string null") {
    val Failure.Unexpected(_, detail) =
      Failure.from(new RuntimeException(), describing): @unchecked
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
        Main.attempt(Invocation.Describe(at(warehouse.toString), "prod.events.nosuch")),
        Left(Failure.TableNotFound("prod.events.nosuch", at(warehouse.toString)))
      )
      assertEquals(
        Main.attempt(Invocation.Ls(at("/tmp/no-such-warehouse-here"), None, 10)),
        Left(Failure.WarehouseNotFound(at("/tmp/no-such-warehouse-here")))
      )
    finally Warehouse.deleteRecursively(warehouse)
  }

  test("a command that works reports no failure") {
    val warehouse = Warehouse.createTemporary()
    try assertEquals(Main.attempt(Invocation.Refs(at(warehouse.toString), "prod.events.clicks", 10)), Right(()))
    finally Warehouse.deleteRecursively(warehouse)
  }

  test("advice for a REST catalog repeats --warehouse, so the command it suggests parses") {
    val rest = CatalogRef("http://localhost:8181/catalog", Some("demo"))
    assertEquals(
      Failure.NamespaceNotFound("prod", rest).lines.last,
      "       list what is there: txd ls http://localhost:8181/catalog --warehouse demo"
    )
  }

  test("a refused connection blames the catalog, not storage") {
    val rest = CatalogRef("http://localhost:9/catalog", Some("demo"))
    assertEquals(
      Failure.from(new java.net.ConnectException("Connection refused"), Invocation.Ls(rest, None, 10)),
      Failure.CatalogUnreachable("http://localhost:9/catalog", "Connection refused")
    )
  }

  test("a warehouse the REST catalog rejects is the same failure, worded for a catalog") {
    val rest = CatalogRef("http://localhost:8181/catalog", Some("nosuchwh"))
    val failure = Failure.from(
      new NoSuchWarehouseException("A warehouse 'nosuchwh' does not exist"),
      Invocation.Ls(rest, None, 10)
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
