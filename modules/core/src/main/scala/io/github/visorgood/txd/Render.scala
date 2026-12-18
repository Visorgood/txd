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
  * Kept separate from the domain values so that a second output format – `--json` – becomes
  * another interpreter of the same value, not a second set of functions.
  */
trait Render[-A]:
  def lines(value: A): List[String]

object Render:

  def apply[A](using render: Render[A]): Render[A] = render

  /** Says how much `--limit` cut off, when it cut anything. */
  def limitNote(total: Int, limit: Int): Option[String] =
    Option.when(limit > 0 && total > limit)(
      s"showing $limit of $total – raise --limit to see the rest"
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
    // By hand, not `%,d`: the JDK's formatter takes the grouping from the locale – a dot in
    // German – and is slow enough to show in a grid of a hundred thousand rows.
    // The sign is taken off the text, not the number: `Long.MinValue.abs` is still negative.
    val digits = value.toString.stripPrefix("-")
    val grouped = digits.reverse.grouped(3).mkString(" ").reverse
    if value < 0 then s"-$grouped" else grouped

  /** A stretch of time to the two coarsest units it has, rounded down, for reading: `8 d 9 h`,
    * `4 min`, `12 s`. Not for a value someone set: a property is shown as [[duration]] spells it.
    */
  private[txd] def span(ms: Long): String =
    val units = List("d" -> 86400000L, "h" -> 3600000L, "min" -> 60000L, "s" -> 1000L)
    val parts = units.zipWithIndex.collectFirst { case ((_, size), i) if ms >= size => i } match
      case None => List(s"${ms.max(0L)} ms")
      case Some(first) =>
        units.slice(first, first + 2).zipWithIndex.flatMap { case ((unit, size), j) =>
          val value = if j == 0 then ms / size else (ms % units(first)._2) / size
          Option.when(j == 0 || value > 0)(s"$value $unit")
        }
    parts.mkString(" ")

  /** Milliseconds as the coarsest whole unit that divides them: `7d`, `12h`, `90s`. */
  private[txd] def duration(ms: Long): String =
    List("d" -> 86400000L, "h" -> 3600000L, "m" -> 60000L, "s" -> 1000L)
      .collectFirst { case (unit, size) if ms >= size && ms % size == 0 => s"${ms / size}$unit" }
      .getOrElse(s"${ms}ms")

  /** Binary units, because that is what Iceberg's own size properties are counted in: the largest
    * that leaves at least one of it. Chosen by shifting, not by a logarithm, which is inexact at
    * the boundaries; and one up where the tenth would round to 1024 – 1023.97 KiB is 1.0 MiB.
    */
  private[txd] def bytes(value: Long): String =
    val units = Vector("B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB")
    if value < 1024 then s"$value B"
    else
      val scale = (1 until units.size).takeWhile(scale => value >= (1L << (10 * scale))).last
      val shown = value.toDouble / (1L << (10 * scale)).toDouble
      if math.round(shown * 10) >= 10240 && scale < units.size - 1 then s"${tenths(shown / 1024)} ${units(scale + 1)}"
      else s"${tenths(shown)} ${units(scale)}"

  /** One decimal, rounded half away from zero, and always a point: `%.1f` writes a comma in some
    * locales. The sign is kept apart, since `-0.4` has no whole part to carry it.
    */
  private[txd] def tenths(value: Double): String =
    val rounded = math.round(value.abs * 10)
    val sign = if value < 0 && rounded != 0 then "-" else ""
    s"$sign${rounded / 10}.${rounded % 10}"

  /** Joins non-empty groups with a blank line between them. */
  private[txd] def sections(groups: List[List[String]]): List[String] =
    groups.filter(_.nonEmpty).reduceLeftOption(_ ::: "" :: _).getOrElse(Nil)

  // -- instances -------------------------------------------------------------

  /** A whole listing at once, so columns can be aligned across its rows. */
  given catalogListing: Render[List[CatalogEntry]] = new Render[List[CatalogEntry]]:
    def lines(entries: List[CatalogEntry]): List[String] =
      columns(entries.map(entry => List(entry.fullName, entry.kind)))

  /** What went wrong, then what to do about it: two lines, as a rule – a configuration gets one per
    * problem in it, so all of them are fixed in one go.
    */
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
        val wrong = catalog.uri match
          case Some(server) =>
            List(
              problem(s"no such warehouse: ${catalog.warehouse.getOrElse(catalog.label)}"),
              advice(s"the catalog at $server has none by that name")
            )
          case None => List(problem(s"not a warehouse: ${catalog.location}"), advice("no such directory"))
        // A catalog of the catalogs file: the place to fix it is there, not on the command line.
        wrong ++ catalog.name.map(named => advice(s"it is catalog $named's, in the catalogs file"))
      case Failure.CatalogUnreachable(catalog, detail) =>
        List(problem(s"cannot reach the catalog: $catalog"), advice(detail))
      case Failure.IdentityProviderUnreachable(uri, detail) =>
        List(problem(s"cannot reach the identity provider: $uri"), advice(detail))
      case Failure.CatalogNotGiven(None, file) =>
        List(
          problem("no catalog given"),
          advice("name a location: a warehouse directory, a table's directory or metadata file, a REST catalog's URI"),
          advice(s"or a catalog of the catalogs file with -c; there is none at $file")
        )
      case Failure.CatalogNotGiven(Some(name), file) =>
        List(problem(s"no catalog '$name': there is no catalogs file"), advice(s"it would be $file"))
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
      case Failure.Misconfigured(source, problems) =>
        problem(s"cannot use $source") :: problems.map(advice)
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
