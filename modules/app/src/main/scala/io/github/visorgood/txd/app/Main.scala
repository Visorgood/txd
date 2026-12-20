// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import cats.effect.{IO, Resource}
import io.github.visorgood.txd.*
import io.github.visorgood.txd.Render.lines
import io.github.visorgood.txd.explore.*

import scala.annotation.tailrec
import scala.util.{Try, Using}

/** Parses the command line, runs the matching read, prints the result.
  *
  * Reading lives behind the axes and the tree; a table is printed as the TUI shows it, from the
  * same nodes and tabs, so a format writes its panels once and the CLI knows no format. What is
  * left here is the glue, and the registry it is all looked up in ([[Modules]]).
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

  private def run(invocation: Invocation[CatalogRef]): Unit = invocation match
    case Invocation.Ls(ref, namespace, limit) =>
      Using.resource(Modules.registry.connect(ref))(catalog => printLimited(catalog.list(namespace), limit))
    case Invocation.Describe(ref, table) => print(ref)(session => show(session, named(session, table), None, 0))
    case Invocation.Snapshots(ref, table, limit) =>
      print(ref)(session => show(session, named(session, table), Some("snapshots"), limit))
    case Invocation.Refs(ref, table, limit) =>
      print(ref)(session => show(session, named(session, table), Some("refs"), limit))
    case Invocation.Explore(ref) =>
      // The one command that runs on Cats Effect. The rest stay plain Scala until they need
      // concurrency of their own, so the runtime is entered here rather than in `main`.
      val _ = explore(ref, Tui.screen).unsafeRunSync()(using cats.effect.unsafe.implicits.global)

  /** A table, or a part of it its format names – `snapshots`, `refs` – printed as the TUI shows it.
    *
    * A command names a part by the label of a node right below the table, so a format's commands
    * carry its own names (docs/architecture.md, decision 8), and a table whose format has no such
    * part says so.
    */
  private[txd] def show(session: Session, table: TableName, part: Option[String], limit: Int): List[String] =
    val root = TableNode(session, table)
    val loads = read(root, Loads.empty)
    val (node, all) = part.fold((root: Node, loads)) { label =>
      val child = root.children(loads).find(_.label(loads) == label).getOrElse {
        val format = loads.loaded(Opened(session, table)).fold("unknown")(_.ref.format)
        throw FailureException(Failure.NotInFormat(label, format, table.toString, session.ref))
      }
      (child, read(child, loads))
    }
    View.text(Panel(node.title(all), node.tabs(all)), limit)

  /** The table named, or the one a catalog holds when it is a single table: a path (R13). */
  private[txd] def named(session: Session, table: Option[TableName]): TableName =
    table.getOrElse(session.catalog.list(Namespace.root) match
      case List(CatalogEntry.TableEntry(only)) => only
      case _ => throw FailureException(Failure.TableNotNamed(session.ref)))

  private def print(target: CatalogRef)(lines: Session => List[String]): Unit =
    Using.Manager { use =>
      val catalog = use(Modules.registry.connect(target))
      lines(use(Session(catalog, Modules.registry))).foreach(println)
    }.get

  /** Every load `node` needs, run here, one after another, until it needs nothing more – a table
    * opens first, and only then says what its panel reads. Whatever a load throws is thrown on,
    * so a failure is reported as any other command's.
    */
  @tailrec private def read(node: Node, loads: Loads): Loads =
    node.needs(loads).filterNot(loads.contains) match
      case Nil => loads
      case missing => read(node, missing.foldLeft(loads)(fetched(_, _)))

  private def fetched[A](loads: Loads, source: Source[A]): Loads =
    loads.updated(source, Loadable.Loaded(source.fetch()))

  /** `explore`, on whatever screen it is given.
    *
    * The catalog opens before the screen does, so a wrong warehouse or an unreachable catalog is
    * reported on the ordinary terminal rather than flashed on an alternate screen. Released the
    * other way round: the terminal is given back first, then the session's stores and the
    * catalog are closed – which ends any read still waiting on them.
    */
  private[txd] def explore(target: CatalogRef, screen: Resource[IO, Screen]): IO[Explorer] =
    Resource
      .fromAutoCloseable(IO.blocking(Modules.registry.connect(target)))
      .flatMap(catalog => Resource.fromAutoCloseable(IO(Session(catalog, Modules.registry))))
      .flatMap(session => screen.map(session -> _))
      .use((session, screen) => Explore.loop(CatalogRoot(session), screen))

  /** What went wrong, against what the command was pointed at. */
  private[txd] def failure(error: Throwable, invocation: Invocation[CatalogRef]): Failure =
    Failure.from(error, FailureContext(invocation.subject, invocation.catalog), Modules.registry.failures)

  /** The catalog the command line names, as a reference to connect to.
    *
    * A location is one already. A name is looked up in the catalogs file, its references are read
    * from the environment and from files, and the command line's flags are laid over it: in that
    * order, so `-p` wins, and a value typed on the command line is never taken for a reference.
    */
  private[txd] def resolve(target: Target, env: Map[String, String]): Either[Failure, CatalogRef] =
    target match
      case Target.At(ref) => Right(ref)
      case Target.Named(name, overrides) =>
        CatalogsFile.load(env).flatMap { file =>
          // `-c demo` is the demo, unless the file has a catalog of its own by that name.
          if name.contains(Demo.Name) && !file.exists(_.catalogs.contains(Demo.Name)) then
            Demo.catalog(env).map(ref => ref.copy(properties = ref.properties ++ overrides))
          else
            for
              found <- file.toRight(Failure.CatalogNotGiven(name, CatalogsFile.location(env).toString))
              ref <- found.catalog(name)
              expanded <- CatalogsFile.expand(ref, env)
            yield expanded.copy(properties = expanded.properties ++ overrides)
        }

  /** Runs a command and hands back what went wrong instead of printing it.
    *
    * Separating the decision from the exit makes the whole failure path testable; `Try` catches
    * exactly `NonFatal`, so `OutOfMemoryError` and friends still go uncaught.
    */
  private[txd] def attempt(invocation: Invocation[Target], env: Map[String, String] = sys.env): Either[Failure, Unit] =
    resolve(invocation.catalog, env).flatMap { ref =>
      val resolved = invocation.map(_ => ref)
      Try(run(resolved)).toEither.left.map(failure(_, resolved))
    }

  /** This build's version: the git tag it was built from (sbt-dynver), as sbt writes it into the
    * jar's manifest. Read from there rather than generated into a source file, which needs no
    * plugin; run from classes rather than a jar – `sbt run`, some tests – there is no manifest.
    */
  val version: String =
    Option(getClass.getPackage).flatMap(found => Option(found.getImplementationVersion)).getOrElse("unknown")

  def main(args: Array[String]): Unit =
    Cli.parse(args.toList) match
      case Right(Request.Version) => println(s"${Txd.ProgramName} $version")
      case Right(Request.Demo(at)) =>
        val dir = at.fold(Demo.location(sys.env))(java.nio.file.Path.of(_)).toAbsolutePath.normalize
        val making = () =>
          println(s"Making a demo warehouse in ${dir.toString}: one table, lake.pageviews, three months of it …")
        Demo.ensure(dir, making = making) match
          case Left(problem) =>
            System.err.println(s"cannot make the demo: $problem")
            sys.exit(2)
          case Right(found) =>
            found match
              case Demo.Found.Made(seconds) =>
                val again =
                  if at.isEmpty then "txd demo, or txd explore -c demo"
                  else s"txd demo --at ${dir.toString}, or txd explore ${dir.toString}"
                println(s"Made in $seconds s, and kept: $again opens it again.")
              case Demo.Found.Kept => ()
            attempt(Invocation.Explore(Target.At(CatalogRef.at(dir.toString, None)))).left.foreach { failure =>
              failure.lines.foreach(System.err.println)
              sys.exit(2)
            }
      case Right(Request.Run(invocation)) =>
        attempt(invocation).left.foreach { failure =>
          failure.lines.foreach(System.err.println)
          sys.exit(2)
        }
      // decline returns Help for both `--help` and a parse failure; only the latter has errors.
      case Left(help) if help.errors.isEmpty => println(help)
      case Left(help) =>
        System.err.println(help)
        sys.exit(2)
