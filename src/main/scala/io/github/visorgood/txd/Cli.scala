// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import cats.data.Validated
import cats.syntax.all.*
import com.monovore.decline.{Command as DeclineCommand, Help, Opts}

/** A parsed command line. Kept separate from running it so parsing can be tested on its own. */
enum Invocation:
  case Ls(catalog: CatalogRef, namespace: Option[String], limit: Int)
  case Describe(catalog: CatalogRef, table: String)
  case Snapshots(catalog: CatalogRef, table: String, limit: Int)
  case Refs(catalog: CatalogRef, table: String, limit: Int)
  case Explore(catalog: CatalogRef)

  /** Abstract here, implemented by every case's `catalog` parameter. */
  def catalog: CatalogRef

  /** What the command was pointed at: a namespace for `ls`, a table for the rest.
    *
    * An error message needs this, and the ADT is the only place that knows which field holds it.
    */
  def subject: String = this match
    case Ls(_, namespace, _) => namespace.getOrElse("")
    case Describe(_, table) => table
    case Snapshots(_, table, _) => table
    case Refs(_, table, _) => table
    case Explore(_) => ""

object Cli:

  /** The binary's name. Used for the usage text and for the commands suggested in errors. */
  val ProgramName = "txd"

  /** Entries `ls` shows before stopping. A catalog can hold thousands of tables. */
  val DefaultLimit = 10

  /** Where the catalog is, as one positional argument for both kinds.
    *
    * Taking a separate argument per kind would give each command a different shape depending
    * on what it is pointed at; the scheme already says which kind it is.
    */
  private val catalog: Opts[CatalogRef] =
    (
      Opts.argument[String]("catalog"),
      Opts.option[String]("warehouse", "Which warehouse inside a REST catalog. Ignored for a path.").orNone
      // No flag for the storage strategy yet: there is one, and it is the default.
    ).mapN((location, warehouse) => CatalogRef(location, warehouse)).mapValidated {
      case ref if ref.kind == CatalogKind.Rest && ref.warehouse.isEmpty =>
        Validated.invalidNel("a REST catalog needs --warehouse <name>")
      case ref => Validated.validNel(ref)
    }

  private val ls =
    Opts.subcommand("ls", "List what sits directly inside a namespace, one level only.") {
      (
        catalog,
        Opts.argument[String]("namespace").orNone,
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
      (catalog, Opts.argument[String]("table")).mapN(Invocation.Describe.apply)
    }

  private val snapshots =
    Opts.subcommand("snapshots", "Show a table's snapshot history, newest first.") {
      (
        catalog,
        Opts.argument[String]("table"),
        Opts
          .option[Int]("limit", s"How many snapshots to show (default $DefaultLimit; 0 means all).", short = "n")
          .withDefault(DefaultLimit)
      ).mapN(Invocation.Snapshots.apply)
    }

  private val refs =
    Opts.subcommand("refs", "Show a table's branches and tags with their retention.") {
      (
        catalog,
        Opts.argument[String]("table"),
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
      name = ProgramName,
      header = "Inspect, diagnose and maintain Apache Iceberg tables."
    )(ls orElse describe orElse snapshots orElse refs orElse explore)

  def parse(args: List[String]): Either[Help, Invocation] =
    command.parse(args, sys.env)
