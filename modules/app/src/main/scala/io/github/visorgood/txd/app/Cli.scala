// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import cats.data.Validated
import cats.syntax.all.*
import com.monovore.decline.{Command as DeclineCommand, Help, Opts}
import io.github.visorgood.txd.{CatalogRef, Namespace, TableName, Txd}

/** A parsed command line. Kept separate from running it so parsing can be tested on its own. */
enum Invocation:
  case Ls(catalog: CatalogRef, namespace: Namespace, limit: Int)
  case Describe(catalog: CatalogRef, table: Option[TableName])
  case Snapshots(catalog: CatalogRef, table: Option[TableName], limit: Int)
  case Refs(catalog: CatalogRef, table: Option[TableName], limit: Int)
  case Explore(catalog: CatalogRef)

  /** Abstract here, implemented by every case's `catalog` parameter. */
  def catalog: CatalogRef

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

  /** Where the catalog is, as one positional argument for every kind, and how to talk to it.
    *
    * Taking a separate argument per kind would give each command a different shape depending
    * on what it is pointed at; the location says which kind it usually is, and `--type` says so
    * when it cannot. `-p` passes anything else to the catalog's client as it is — a token, an
    * endpoint — and wins over what the other flags set.
    */
  private val catalog: Opts[CatalogRef] =
    (
      Opts.argument[String]("catalog"),
      Opts.option[String]("warehouse", "Which warehouse inside a REST catalog. Ignored for a path.").orNone,
      Opts.option[String]("type", "Which kind of catalog, when the location does not say: path, hadoop, rest.").orNone,
      Opts
        .options[String]("property", "A property for the catalog's client, as key=value. Repeatable.", short = "p")
        .orEmpty
        .mapValidated(_.traverse(property))
    ).mapN { (location, warehouse, kind, properties) =>
      val at = CatalogRef.at(location, warehouse)
      CatalogRef(at.properties ++ kind.map(CatalogRef.Type -> _) ++ properties)
    }.mapValidated {
      case ref if ref.uri.isDefined && ref.warehouse.isEmpty && ref.kind.forall(_ == "rest") =>
        Validated.invalidNel("a REST catalog needs --warehouse <name>")
      case ref => Validated.validNel(ref)
    }

  private def property(text: String) = text.split("=", 2) match
    case Array(key, value) if key.nonEmpty => Validated.validNel(key -> value)
    case _ => Validated.invalidNel(s"expected key=value, got: $text")

  /** Optional: a catalog that is one table — a table's directory, a metadata file — needs no name. */
  private val table: Opts[Option[TableName]] =
    Opts
      .argument[String]("table")
      .mapValidated { text =>
        val name = TableName.parse(text)
        if name.name.isEmpty then Validated.invalidNel(s"not a table name: $text") else Validated.validNel(name)
      }
      .orNone

  private val ls =
    Opts.subcommand("ls", "List what sits directly inside a namespace, one level only.") {
      (
        catalog,
        Opts.argument[String]("namespace").orNone.map(_.fold(Namespace.root)(Namespace.parse)),
        Opts
          .option[Int](
            "limit",
            s"How many entries to show (default $DefaultLimit; 0 means all).",
            short = "n"
          )
          .withDefault(DefaultLimit)
      ).mapN(Invocation.Ls.apply)
    }

  private val describe =
    Opts.subcommand("describe", "Show a table's schema, partition spec, sort order and properties.") {
      (catalog, table).mapN(Invocation.Describe.apply)
    }

  private val snapshots =
    Opts.subcommand("snapshots", "Show a table's snapshot history, newest first.") {
      (
        catalog,
        table,
        Opts
          .option[Int]("limit", s"How many snapshots to show (default $DefaultLimit; 0 means all).", short = "n")
          .withDefault(DefaultLimit)
      ).mapN(Invocation.Snapshots.apply)
    }

  private val refs =
    Opts.subcommand("refs", "Show a table's branches and tags with their retention.") {
      (
        catalog,
        table,
        Opts
          .option[Int]("limit", s"How many refs to show (default $DefaultLimit; 0 means all).", short = "n")
          .withDefault(DefaultLimit)
      ).mapN(Invocation.Refs.apply)
    }

  private val explore =
    Opts.subcommand("explore", "Browse a catalog interactively: namespaces, tables, history, refs.") {
      catalog.map(Invocation.Explore.apply)
    }

  private val command =
    DeclineCommand(
      name = Txd.ProgramName,
      header = "Inspect, diagnose and maintain lakehouse tables. Apache Iceberg, so far."
    )(ls orElse describe orElse snapshots orElse refs orElse explore)

  def parse(args: List[String]): Either[Help, Invocation] =
    command.parse(args, sys.env)
