// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import cats.data.{Validated, ValidatedNel}
import cats.syntax.all.*
import com.monovore.decline.{Command as DeclineCommand, Help, Opts}
import io.github.visorgood.txd.iceberg.RestConnector
import io.github.visorgood.txd.{CatalogRef, Namespace, TableName, Txd}

/** Where a command's catalog comes from, as the command line says it: a location, or a name in the
  * catalogs file – or nothing, for the file's default.
  *
  * Not yet a `CatalogRef`: a name is turned into one by reading a file and the environment
  * (`Main.resolve`), and parsing reads neither, so that it stays a function of the arguments.
  */
enum Target:
  /** A location typed out – a directory, a URI, a metadata file – with its flags and `-p`. */
  case At(ref: CatalogRef)

  /** A catalog of the catalogs file, or its default when `name` is empty; `--warehouse`, `--type`
    * and `-p` are laid over its properties for this run.
    */
  case Named(name: Option[String], overrides: Map[String, String])

/** What the command line asks for: a command to run, the demo, or the version. */
enum Request:
  case Run(invocation: Invocation[Target])

  /** `txd demo`: a warehouse of its own to explore, in `at` or where the demo is kept. */
  case Demo(at: Option[String])
  case Version

/** A parsed command line. Kept separate from running it so parsing can be tested on its own.
  *
  * Generic in what it names the catalog by: the command line gives a [[Target]], and a command runs
  * against a `CatalogRef`. `map` turns one into the other and leaves the rest as it was – the
  * case, the namespace or table, the limit – so resolving the catalog cannot change the command.
  */
enum Invocation[+C]:
  case Ls(catalog: C, namespace: Namespace, limit: Int)
  case Describe(catalog: C, table: Option[TableName])
  case Snapshots(catalog: C, table: Option[TableName], limit: Int)
  case Refs(catalog: C, table: Option[TableName], limit: Int)
  case Explore(catalog: C)

  /** Abstract here, implemented by every case's `catalog` parameter. */
  def catalog: C

  def map[D](f: C => D): Invocation[D] = this match
    case Ls(catalog, namespace, limit) => Ls(f(catalog), namespace, limit)
    case Describe(catalog, table) => Describe(f(catalog), table)
    case Snapshots(catalog, table, limit) => Snapshots(f(catalog), table, limit)
    case Refs(catalog, table, limit) => Refs(f(catalog), table, limit)
    case Explore(catalog) => Explore(f(catalog))

  /** What the command was pointed at: a namespace for `ls`, a table for the rest.
    *
    * An error message needs this, and the ADT is the only place that knows which field holds it.
    */
  def subject: String = this match
    case Ls(_, namespace, _) => namespace.toString
    case Describe(_, table) => table.fold("")(_.toString)
    case Snapshots(_, table, _) => table.fold("")(_.toString)
    case Refs(_, table, _) => table.fold("")(_.toString)
    case Explore(_) => ""

object Cli:

  /** Entries `ls` shows before stopping. A catalog can hold thousands of tables. */
  val DefaultLimit = 10

  /** The flags that say how to talk to a catalog, wherever it came from.
    *
    * `-p` passes anything to the catalog's client as it is – a token, an endpoint – and wins over
    * what the other flags set, and over the catalogs file.
    */
  private final case class Flags(warehouse: Option[String], kind: Option[String], properties: Map[String, String]):
    /** Laid over a named catalog's properties. */
    def overrides: Map[String, String] =
      warehouse.map(CatalogRef.Warehouse -> _).toMap ++ kind.map(CatalogRef.Type -> _) ++ properties

  private val flags =
    (
      Opts
        .option[String]("warehouse", "Which warehouse inside a REST catalog. Ignored for a path.", metavar = "name")
        .orNone,
      Opts
        .option[String](
          "type",
          "Which kind of catalog, when the location does not say.",
          metavar = "path|hadoop|rest|hive"
        )
        .orNone,
      Opts
        .options[String](
          "property",
          "A property for the catalog's client, as Iceberg names it. Repeatable.",
          short = "p",
          metavar = "key=value"
        )
        .orEmpty
        .mapValidated(_.traverse(property))
        .map(_.toMap)
    ).mapN(Flags.apply)

  private val named =
    Opts
      .option[String]("catalog", s"A catalog of the catalogs file (${CatalogsFile.Name}), by name.", "c", "name")
      .orNone

  /** The catalog, and the one positional argument after it – a namespace, a table – if `after`
    * names one.
    *
    * A location is one positional argument for every kind: a separate argument per kind would give
    * each command a different shape depending on what it is pointed at, and the location says
    * which kind it usually is (`--type` says so when it cannot). Without a location, the catalog is
    * the catalogs file's: the one `-c` names, or its default.
    *
    * Positional arguments fill from the left, so with `-c` the first one is not a location but what
    * comes after it, and both a location and `-c` is one catalog too many.
    */
  private def addressed(after: Option[String]): Opts[(Target, Option[String])] =
    val second = after.fold(Opts(Option.empty[String]))(Opts.argument[String](_).orNone)
    (Opts.argument[String]("location").orNone, second, named, flags).tupled.mapValidated {
      case (Some(_), Some(_), Some(_), _) => Validated.invalidNel("a location or -c <name>, not both")
      case (first, None, Some(name), flags) if after.isDefined =>
        Validated.validNel(Target.Named(Some(name), flags.overrides) -> first)
      case (Some(_), None, Some(_), _) => Validated.invalidNel("a location or -c <name>, not both")
      case (None, second, name, flags) => Validated.validNel(Target.Named(name, flags.overrides) -> second)
      case (Some(location), second, None, flags) => at(location, flags).map(Target.At(_) -> second)
    }

  /** A location as typed, with its flags. A REST catalog serves several warehouses, and says which
    * only when asked by name; for a path, `--warehouse` says nothing the path does not.
    */
  private def at(location: String, flags: Flags): ValidatedNel[String, CatalogRef] =
    val typed = CatalogRef.at(location, flags.warehouse)
    val ref = CatalogRef(typed.properties ++ flags.kind.map(CatalogRef.Type -> _) ++ flags.properties)
    // A REST catalog's address, and not a metastore's, which serves one warehouse.
    val rest = ref.kind.fold(RestConnector.accepts(ref))(_ == RestConnector.name)
    if ref.uri.isDefined && ref.warehouse.isEmpty && rest then
      Validated.invalidNel("a REST catalog needs --warehouse <name>")
    else Validated.validNel(ref)

  private def property(text: String) = text.split("=", 2) match
    case Array(key, value) if key.nonEmpty => Validated.validNel(key -> value)
    case _ => Validated.invalidNel(s"expected key=value, got: $text")

  /** The catalog, and a table in it: optional, because a catalog that is one table – a table's
    * directory, a metadata file – needs no name.
    */
  private val table: Opts[(Target, Option[TableName])] =
    addressed(Some("table")).mapValidated { (target, text) =>
      text
        .traverse { typed =>
          val name = TableName.parse(typed)
          if name.name.isEmpty then Validated.invalidNel(s"not a table name: $typed") else Validated.validNel(name)
        }
        .map(target -> _)
    }

  private val ls =
    Opts.subcommand("ls", "List what sits directly inside a namespace, one level only.") {
      (
        addressed(Some("namespace")).map((target, namespace) =>
          target -> namespace.fold(Namespace.root)(Namespace.parse)
        ),
        Opts
          .option[Int](
            "limit",
            s"How many entries to show (default $DefaultLimit; 0 means all).",
            short = "n",
            metavar = "n"
          )
          .withDefault(DefaultLimit)
      ).mapN { case ((target, namespace), limit) => Invocation.Ls(target, namespace, limit) }
    }

  private val describe =
    Opts.subcommand("describe", "Show a table's schema, partition spec, sort order and properties.") {
      table.map((target, name) => Invocation.Describe(target, name))
    }

  private val snapshots =
    Opts.subcommand("snapshots", "Show a table's snapshot history, newest first.") {
      (
        table,
        Opts
          .option[Int](
            "limit",
            s"How many snapshots to show (default $DefaultLimit; 0 means all).",
            short = "n",
            metavar = "n"
          )
          .withDefault(DefaultLimit)
      ).mapN { case ((target, name), limit) => Invocation.Snapshots(target, name, limit) }
    }

  private val refs =
    Opts.subcommand("refs", "Show a table's branches and tags with their retention.") {
      (
        table,
        Opts
          .option[Int](
            "limit",
            s"How many refs to show (default $DefaultLimit; 0 means all).",
            short = "n",
            metavar = "n"
          )
          .withDefault(DefaultLimit)
      ).mapN { case ((target, name), limit) => Invocation.Refs(target, name, limit) }
    }

  private val explore =
    Opts.subcommand("explore", "Walk a catalog as a tree, from its tables down to a Parquet page.") {
      addressed(None).map((target, _) => Invocation.Explore(target))
    }

  private val demo =
    Opts.subcommand("demo", "Make a warehouse to try txd on, once, and explore it: no catalog needed.") {
      Opts
        .option[String]("at", "Where to keep it (default: txd/demo under ~/.cache).", metavar = "directory")
        .orNone
        .map(Request.Demo(_))
    }

  private val command =
    DeclineCommand(
      name = Txd.ProgramName,
      header = "Interactively explore and diagnose lakehouse tables in the terminal. Apache Iceberg, so far."
    )(
      Opts.flag("version", "Print the version.").as(Request.Version) orElse demo orElse
        (explore orElse ls orElse describe orElse snapshots orElse refs).map(Request.Run(_))
    )

  /** With no arguments at all, the help: what someone typing `txd` to see what it is wants, rather
    * than an error about the command they did not give. `-h` is `--help`, as most tools have it.
    */
  def parse(args: List[String]): Either[Help, Request] =
    if args.isEmpty then Left(Help.fromCommand(command))
    else command.parse(args.map(arg => if arg == "-h" then "--help" else arg), sys.env)
