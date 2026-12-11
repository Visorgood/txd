// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.Render.lines
import org.apache.iceberg.catalog.{Namespace, TableIdentifier}

import scala.util.{Try, Using}

/** Parses the command line, runs the matching read, prints the result.
  *
  * Reading lives in `Iceberg.scala`, formatting in `Render.scala`; what is left here is the glue.
  */
object Main:

  private[txd] def parseNamespace(text: String): Namespace =
    Namespace.of(text.split('.').filter(_.nonEmpty)*)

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
      Using.resource(Iceberg.open(target)) { catalog =>
        printLimited(Iceberg.list(catalog, namespace.fold(Namespace.empty)(parseNamespace)), limit)
      }

    case Invocation.Describe(target, table) =>
      Using.resource(Iceberg.open(target)) { catalog =>
        Iceberg.describe(catalog, TableIdentifier.parse(table)).lines.foreach(println)
      }

    case Invocation.Snapshots(target, table, limit) =>
      Using.resource(Iceberg.open(target)) { catalog =>
        printLimited(Iceberg.snapshots(catalog, TableIdentifier.parse(table)), limit)
      }

    case Invocation.Refs(target, table, limit) =>
      Using.resource(Iceberg.open(target)) { catalog =>
        printLimited(Iceberg.refs(catalog, TableIdentifier.parse(table)), limit)
      }

    case Invocation.Explore(target) =>
      // The one command that runs on Cats Effect. The rest stay plain Scala until they need
      // concurrency of their own, so the runtime is entered here rather than in `main`.
      val _ = Explore.run(target).unsafeRunSync()(using cats.effect.unsafe.implicits.global)

  /** Runs a command and hands back what went wrong instead of printing it.
    *
    * Separating the decision from the exit makes the whole failure path testable; `Try` catches
    * exactly `NonFatal`, so `OutOfMemoryError` and friends still go uncaught.
    */
  private[txd] def attempt(invocation: Invocation): Either[Failure, Unit] =
    Try(run(invocation)).toEither.left.map(Failure.from(_, invocation))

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
