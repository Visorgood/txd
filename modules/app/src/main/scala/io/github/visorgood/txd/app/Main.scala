// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import cats.effect.{IO, Resource}
import io.github.visorgood.txd.*
import io.github.visorgood.txd.Render.lines
import io.github.visorgood.txd.explore.*
import io.github.visorgood.txd.iceberg.{Iceberg, IcebergTable}
import io.github.visorgood.txd.iceberg.IcebergRender.given

import scala.util.{Try, Using}

/** Parses the command line, runs the matching read, prints the result.
  *
  * Reading lives behind the axes, formatting in the `Render` instances; what is left here is the
  * glue, and the registry it is all looked up in ([[Modules]]).
  */
object Main:

  /** Prints at most `limit` rows, then says what was left out.
    *
    * The instance is on `List[A]`, not `A`: a listing is rendered whole so its columns line up.
    */
  private def printLimited[A](rows: List[A], limit: Int)(using Render[List[A]]): Unit =
    val shown = if limit <= 0 then rows else rows.take(limit)
    shown.lines.foreach(println)
    Render.limitNote(rows.size, limit).foreach(println)

  private def run(invocation: Invocation): Unit = invocation match
    case Invocation.Ls(target, namespace, limit) =>
      Using.resource(Modules.registry.connect(target))(catalog => printLimited(catalog.list(namespace), limit))
    case Invocation.Describe(target, table) =>
      iceberg(target, table)(opened => Iceberg.describe(opened.loaded, opened.name).lines.foreach(println))
    case Invocation.Snapshots(target, table, limit) =>
      iceberg(target, table)(opened => printLimited(Iceberg.snapshots(opened.loaded), limit))
    case Invocation.Refs(target, table, limit) =>
      iceberg(target, table)(opened => printLimited(Iceberg.refs(opened.loaded), limit))
    case Invocation.Explore(target) =>
      // The one command that runs on Cats Effect. The rest stay plain Scala until they need
      // concurrency of their own, so the runtime is entered here rather than in `main`.
      val _ = explore(target, Tui.screen).unsafeRunSync()(using cats.effect.unsafe.implicits.global)

  /** Opens the table and hands it over if it is Iceberg's.
    *
    * `describe`, `snapshots` and `refs` print Iceberg's own model, so they read only Iceberg
    * tables; what they become for other formats is decided with those formats.
    */
  private def iceberg(target: CatalogRef, table: String)(read: IcebergTable => Unit): Unit =
    Using.resource(Modules.registry.connect(target)) { catalog =>
      Session(catalog, Modules.registry).open(table) match
        case opened: IcebergTable => read(opened)
        case other => throw UnsupportedOperationException(s"$table is a ${other.ref.format} table, not Iceberg")
    }

  /** `explore`, on whatever screen it is given.
    *
    * The catalog opens before the screen does, so a wrong warehouse or an unreachable catalog is
    * reported on the ordinary terminal rather than flashed on an alternate screen.
    */
  private[txd] def explore(target: CatalogRef, screen: Resource[IO, Screen]): IO[Explorer] =
    Resource
      .fromAutoCloseable(IO.blocking(Modules.registry.connect(target)))
      .flatMap(catalog => screen.map(catalog -> _))
      .use((catalog, screen) => Explore.loop(CatalogRoot(Session(catalog, Modules.registry)), screen))

  /** What went wrong, against what the command was pointed at. */
  private[txd] def failure(error: Throwable, invocation: Invocation): Failure =
    Failure.from(error, FailureContext(invocation.subject, invocation.catalog), Modules.registry.failures)

  /** Runs a command and hands back what went wrong instead of printing it.
    *
    * Separating the decision from the exit makes the whole failure path testable; `Try` catches
    * exactly `NonFatal`, so `OutOfMemoryError` and friends still go uncaught.
    */
  private[txd] def attempt(invocation: Invocation): Either[Failure, Unit] =
    Try(run(invocation)).toEither.left.map(failure(_, invocation))

  def main(args: Array[String]): Unit =
    Cli.parse(args.toList) match
      case Right(invocation) =>
        attempt(invocation).left.foreach { failure =>
          failure.lines.foreach(System.err.println)
          sys.exit(2)
        }
      // decline returns Help for both `--help` and a parse failure; only the latter has errors.
      case Left(help) if help.errors.isEmpty => println(help)
      case Left(help) =>
        System.err.println(help)
        sys.exit(2)
