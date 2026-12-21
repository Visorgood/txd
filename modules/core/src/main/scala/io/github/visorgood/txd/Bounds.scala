// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import java.time.format.DateTimeFormatter
import java.time.{Instant, LocalDate, LocalDateTime, LocalTime}
import java.util.Locale
import scala.util.Try

/** A column's bounds spelled one way, whoever wrote them – a table's metadata, a Parquet footer,
  * an ORC tail – so that a file's Check tab can be read across, and compared:
  *
  *   - binary and fixed: hex, `0x00FF`;
  *   - a time: `00:30:00`, with the fraction when there is one;
  *   - a timestamp: ISO, `2026-12-10T23:00:00`; with a zone, in UTC and ending `Z`;
  *   - a decimal: plain, `0.0000000000` and not `0E-10`;
  *   - anything else as its type prints it.
  */
object Bounds:

  def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02X").mkString("0x", "", "")
  def time(value: LocalTime): String = DateTimeFormatter.ISO_LOCAL_TIME.format(value)
  def timestamp(value: LocalDateTime): String = DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(value)
  def instant(value: Instant): String = DateTimeFormatter.ISO_INSTANT.format(value)
  def decimal(value: java.math.BigDecimal): String = value.toPlainString

  /** How two bounds of a column of `typeName`, the table's name for its type, compare: by number,
    * by time, by bytes or by text, as the type orders its values. Nothing when either is not
    * spelled as above or the type is not one these know – a table's bounds of a struct, say.
    */
  def compare(typeName: String, a: String, b: String): Option[Int] =
    val name = typeName.toLowerCase(Locale.ROOT)
    def by[A](parse: String => A)(using order: Ordering[A]) =
      Try(order.compare(parse(a), parse(b))).toOption
    if Numbers.exists(name.startsWith) then by(java.math.BigDecimal(_))(using Ordering.fromLessThan(_.compareTo(_) < 0))
    else if name.startsWith("timestamptz") then by(Instant.parse)(using Ordering.fromLessThan(_.isBefore(_)))
    else if name.startsWith("timestamp") then by(LocalDateTime.parse)(using Ordering.fromLessThan(_.isBefore(_)))
    else if name == "date" then by(LocalDate.parse)(using Ordering.fromLessThan(_.isBefore(_)))
    else if name == "time" then by(LocalTime.parse)(using Ordering.fromLessThan(_.isBefore(_)))
    else if name == "binary" || name.startsWith("fixed") then
      Option.when(a.startsWith("0x") && b.startsWith("0x"))(a.compareTo(b))
    // A string orders by its UTF-8 bytes, which is by code point; a UUID by its bytes, which
    // its lower-case hex spells in the same order.
    else if name == "string" || name == "uuid" || name == "boolean" then Some(codePoints(a, b))
    else None

  private val Numbers = List("int", "long", "float", "double", "decimal")

  private def codePoints(a: String, b: String): Int =
    val (x, y) = (a.codePoints.toArray, b.codePoints.toArray)
    x.iterator
      .zip(y.iterator)
      .map((p, q) => Integer.compare(p, q))
      .find(_ != 0)
      .getOrElse(Integer.compare(x.length, y.length))

  /** The table's bounds for a file, against the file's own: the same; wider, which the table may
    * keep them – a string's cut to its first characters, the upper raised to stay above; or
    * narrower, which a reader that skips files by them gets wrong. The same is by value: `0.0` is
    * `-0.0`, which Parquet writes for a lower bound of zero.
    */
  def verdict(
      typeName: String,
      table: (Option[String], Option[String]),
      file: (Option[String], Option[String])
  ): Cell =
    val pairs =
      List(table._1.zip(file._1).map((t, f) => (t, f, 1)), table._2.zip(file._2).map((t, f) => (t, f, -1))).flatten
    if pairs.isEmpty then Cell.Dash
    else
      val compared = pairs.map((t, f, side) => (t == f, compare(typeName, t, f).map(_ * side)))
      if compared.forall((equal, order) => equal || order.contains(0)) then Cell("same", Tone.Good)
      else if compared.exists((_, order) => order.exists(_ > 0)) then Cell("narrower", Tone.Bad)
      else if compared.forall((equal, order) => equal || order.isDefined) then Cell.dim("wider")
      else Cell("differs", Tone.Warn)
