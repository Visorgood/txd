// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}

/** How a value is presented as lines of text.
  *
  * Contravariant in `A` because `A` only ever appears in parameter position: a renderer that
  * handles any `Failure` handles a `Failure.TableNotFound` too, and the enum's cases have their
  * own types, so without this every call site would need an ascription.
  *
  * Kept separate from the domain values so that a second output format — `--json` — becomes
  * another interpreter of the same value, not a second set of functions.
  */
trait Render[-A]:
  def lines(value: A): List[String]

object Render:

  def apply[A](using render: Render[A]): Render[A] = render

  /** Says how much `--limit` cut off, when it cut anything. */
  def limitNote(total: Int, limit: Int): Option[String] =
    Option.when(limit > 0 && total > limit)(
      s"showing $limit of $total — raise --limit to see the rest"
    )

  extension [A](value: A)(using render: Render[A]) def lines: List[String] = render.lines(value)

  // -- shared layout helpers -------------------------------------------------

  /** Pads cells so columns line up, then trims the trailing padding of the last one.
    *
    * Short rows are filled out with empty cells first: `transpose` requires every row to be the
    * same length and throws otherwise, which would turn a missing optional column into a crash.
    */
  private[txd] def columns(rows: List[List[String]]): List[String] =
    if rows.isEmpty then Nil
    else
      val filled = rows.map(_.padTo(rows.map(_.length).max, ""))
      val widths = filled.transpose.map(_.map(_.length).max)
      filled.map { row =>
        row.zip(widths).map((cell, width) => cell.padTo(width, ' ')).mkString("  ").stripTrailing
      }

  private val timestamp =
    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss'Z'").withZone(ZoneOffset.UTC)

  private[txd] def at(epochMs: Long): String = timestamp.format(Instant.ofEpochMilli(epochMs))

  private[txd] def count(value: Long): String =
    // By hand, not `%,d`: the JDK's formatter takes the grouping from the locale — a dot in
    // German — and is slow enough to show in a grid of a hundred thousand rows.
    val digits = value.abs.toString
    val grouped = digits.reverse.grouped(3).mkString(" ").reverse
    if value < 0 then s"-$grouped" else grouped

  /** Milliseconds as the coarsest whole unit that divides them: `7d`, `12h`, `90s`. */
  private[txd] def duration(ms: Long): String =
    List("d" -> 86400000L, "h" -> 3600000L, "m" -> 60000L, "s" -> 1000L)
      .collectFirst { case (unit, size) if ms >= size && ms % size == 0 => s"${ms / size}$unit" }
      .getOrElse(s"${ms}ms")

  /** Binary units, because that is what Iceberg's own size properties are counted in. */
  private[txd] def bytes(value: Long): String =
    val units = List("B", "KiB", "MiB", "GiB", "TiB", "PiB")
    val scale = math.min(if value <= 0 then 0 else (math.log(value.toDouble) / math.log(1024)).toInt, units.size - 1)
    if scale == 0 then s"$value B"
    else s"${tenths(value / math.pow(1024, scale.toDouble))} ${units(scale)}"

  /** One decimal, rounded half up, and always a point: `%.1f` writes a comma in some locales. */
  private[txd] def tenths(value: Double): String =
    val rounded = math.round(value * 10)
    s"${rounded / 10}.${(rounded % 10).abs}"

  /** Joins non-empty groups with a blank line between them. */
  private[txd] def sections(groups: List[List[String]]): List[String] =
    groups.filter(_.nonEmpty).reduceLeftOption(_ ::: "" :: _).getOrElse(Nil)

  // -- instances -------------------------------------------------------------

  /** A whole listing at once, so columns can be aligned across its rows. */
  given catalogListing: Render[List[CatalogEntry]] = new Render[List[CatalogEntry]]:
    def lines(entries: List[CatalogEntry]): List[String] =
      columns(entries.map(entry => List(entry.fullName, entry.kind)))

  /** Two lines at most: what went wrong, then what to do about it. */
  given failure: Render[Failure] = new Render[Failure]:
    def lines(value: Failure): List[String] = value match
      case Failure.TableNotFound(table, catalog) =>
        List(
          problem(s"table not found: $table"),
          advice(s"list what is there: ${lsCommand(catalog, Failure.parentOf(table))}")
        )
      case Failure.NamespaceNotFound(namespace, catalog) =>
        List(
          problem(s"namespace not found: $namespace"),
          advice(s"list what is there: ${lsCommand(catalog, Failure.parentOf(namespace))}")
        )
      case Failure.TableNotNamed(catalog) =>
        List(
          problem(s"name a table: ${catalog.label} is a catalog, not one table"),
          advice(s"list what is there: ${lsCommand(catalog, "")}")
        )
      case Failure.NoTable(location, formats) =>
        List(
          problem(s"no table at $location"),
          advice(s"no ${formats.mkString(" or ")} metadata there: name a table's directory, or a metadata file in it")
        )
      case Failure.WarehouseNotFound(catalog) =>
        catalog.uri match
          case Some(server) =>
            List(
              problem(s"no such warehouse: ${catalog.label}"),
              advice(s"the catalog at $server has none by that name")
            )
          case None => List(problem(s"not a warehouse: ${catalog.location}"), advice("no such directory"))
      case Failure.CatalogUnreachable(catalog, detail) =>
        List(problem(s"cannot reach the catalog: $catalog"), advice(detail))
      case Failure.AccessDenied(by, detail) =>
        List(problem(s"access denied by $by"), advice(detail))
      case Failure.StorageUnreadable(detail) =>
        List(problem("cannot read from storage"), advice(detail))
      case Failure.FileMissing(detail) =>
        List(
          problem("the table names a file storage does not have"),
          advice(detail),
          advice("it was deleted outside the table format, or the table was copied without its data")
        )
      case Failure.Unsupported(what, name, supported) =>
        val known = if supported.isEmpty then "none" else supported.mkString(", ")
        List(problem(s"no $what $name in this build"), advice(s"this build has: $known"))
      case Failure.NotInFormat(what, format, table, catalog) =>
        List(
          problem(s"$format tables have no $what"),
          advice(s"see what this one has: ${Txd.ProgramName} describe ${catalog.asArguments} $table")
        )
      case Failure.Corrupt(subject, detail) =>
        List(problem(s"cannot make sense of $subject"), advice(detail))
      case Failure.Unexpected(kind, detail) =>
        // No verdict on whose fault it is: a permission or network problem lands here too.
        List(problem(s"unexpected $kind"), advice(detail))

  private def problem(text: String): String = s"error: $text"
  private def advice(text: String): String = s"       $text"

  // `asArguments` and not just the location: a REST catalog needs its --warehouse back, or
  // the command we suggest would be rejected by the parser.
  private def lsCommand(catalog: CatalogRef, namespace: String): String =
    if namespace.isEmpty then s"${Txd.ProgramName} ls ${catalog.asArguments}"
    else s"${Txd.ProgramName} ls ${catalog.asArguments} $namespace"
