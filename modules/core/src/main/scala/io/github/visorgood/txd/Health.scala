// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.Section.{Grid, Prose}

// A table's health (R17; docs/architecture.md, decision 14): the rule every format follows, and the
// nouns of the tool's own it is told in. What is checked, and how, is each format's.

/** A value a table is measured against, and where it came from (docs/diagnostics.md).
  *
  * Never one of the tool's own: the table set it, its metadata declares it, or it is its format's
  * documented default – a procedure's included, named with the option it is.
  */
final case class Threshold(value: String, source: Threshold.Source):
  def label: String = s"$value · ${source.label}"

object Threshold:
  enum Source:
    /** The table set this value explicitly. */
    case TableProperty

    /** A field of the table's metadata declares it: Iceberg's `default-spec-id`. */
    case TableMetadata

    /** The table did not set it; this is its format's documented default, a procedure's when `of`
      * names one of its options.
      */
    case Default(format: String, of: Option[String] = None)

    def label: String = this match
      case TableProperty => "table-property"
      case TableMetadata => "table-metadata"
      case Default(format, of) => s"$format-default${of.fold("")(option => s" of $option")}"

/** What a finding costs: in bytes where it can be said in bytes, in files where it cannot. It orders
  * findings; it is never shown as a score.
  */
final case class Impact(bytes: Option[Long] = None, files: Option[Long] = None)

/** Where a table does not match what it declares, told in its format's terms.
  *
  *   - `check`: the property or metadata field measured against, by its format's name – its
  *     identity, which the format's documentation explains.
  *   - `subject`: where, as a path in the format's terms: the table, a partition, a file group.
  *   - `headline`: one line, how much against what – what the health's first tab lists.
  *   - `what`, `where`: the measurement in full; how widely it is spread, in a line.
  *   - `remedy`: the operation that fixes it, as the format names it, and what it would do.
  *   - `verify`: how to reproduce the measurement by hand: a query, a file to read.
  */
final case class Finding(
    check: String,
    threshold: Threshold,
    subject: String,
    headline: String,
    what: String,
    where: Option[String] = None,
    impact: Impact = Impact(),
    remedy: Option[String] = None,
    verify: Option[String] = None
)

object Finding:
  /** The subject of a finding about the whole table. */
  val Table: String = "the table"

/** One check's result: three-valued, because "checked and fine" and "could not check" must never
  * read alike (docs/diagnostics.md).
  *
  * What each says is a line the index shows alone, so it names what was checked: `measured`, what
  * a check that found nothing saw; `reason`, why there was nothing to check.
  */
enum CheckResult:
  /** Checked: an empty list means the table conforms, and `measured` says what was seen. */
  case Applicable(check: String, threshold: Threshold, findings: List[Finding], measured: String)
  case NotApplicable(check: String, reason: String)
  case Failed(check: String, failure: Failure)

  def check: String

/** Files counted by size, in bands between edges: band 0 is below the first edge, the last at or
  * above the last. A running aggregate – each file is counted and dropped (decision 6).
  */
final case class SizeBands(edges: Vector[Long], files: Vector[Long], bytes: Vector[Long]):

  /** `[from, until)` of each band; the last has no end. */
  def ranges: Vector[(Long, Option[Long])] =
    (0L +: edges).zip(edges.map(Some(_)) :+ None)

  def totalFiles: Long = files.sum
  def totalBytes: Long = bytes.sum

  /** Files and bytes below `size`, which must be one of the edges. */
  def below(size: Long): (Long, Long) =
    val n = edges.indexOf(size) + 1
    (files.take(n).sum, bytes.take(n).sum)

  /** Files and bytes at or above `size`, which must be one of the edges. */
  def atOrAbove(size: Long): (Long, Long) =
    val n = edges.indexOf(size) + 1
    (files.drop(n).sum, bytes.drop(n).sum)

object SizeBands:

  def empty(edges: Vector[Long]): SizeBands =
    SizeBands(edges, Vector.fill(edges.size + 1)(0L), Vector.fill(edges.size + 1)(0L))

  /** Counts as files go by: mutable, for one pass over a million of them; [[result]] is a value. */
  final class Counter(edges: Vector[Long]):
    private val sorted = edges.distinct.sorted
    private val bounds = sorted.toArray
    private val files = Array.ofDim[Long](bounds.length + 1)
    private val bytes = Array.ofDim[Long](bounds.length + 1)

    def add(size: Long): Unit =
      val band = bandOf(size)
      files(band) += 1
      bytes(band) += size

    // The number of edges at or below `size`, by bisection: a million files, a dozen edges each.
    private def bandOf(size: Long): Int =
      var low = 0
      var high = bounds.length
      while low < high do
        val mid = (low + high) >>> 1
        if bounds(mid) <= size then low = mid + 1 else high = mid
      low

    def result: SizeBands = SizeBands(sorted, files.toVector, bytes.toVector)

/** Equal bars from `start`, each `width` wide, and what lies under and over them: a count and a
  * sum in each – files and their bytes, partitions and their files.
  *
  * Values all alike – each within a tenth of their median – are one bar, from the least of them
  * to the greatest, both in it: five bars of mostly nothing would say less.
  */
final case class Bars(
    start: Long,
    width: Long,
    counts: Vector[Long],
    sums: Vector[Long],
    under: (Long, Long),
    over: (Long, Long),
    alike: Boolean = false
):
  def ranges: Vector[(Long, Long)] = counts.indices.toVector.map(i => (start + i * width, start + (i + 1) * width))
  def total: Long = counts.sum + under._1 + over._1
  def end: Long = start + width * counts.size

  /** The least value and the greatest, of values all alike. */
  def span: Option[(Long, Long)] = Option.when(alike)((start, end - 1))

object Bars:
  /** As many rows as are read at a glance, whatever the spread: the equal bars, and a row each for
    * what lies under and over them, when anything does.
    */
  val Count = 5

  /** The units widths are counted in: for bytes, B, KiB, MiB, GiB and TiB, so that a bar is
    * `150 MiB` wide, never `128 MiB` nor `1000 B`.
    */
  val Binary: List[Long] = List(1L, 1L << 10, 1L << 20, 1L << 30, 1L << 40)
  val Decimal: List[Long] = List(1L)

  // In tenths: 1, 1.5, 2, 2.5, 3, 4, 5, 6 and 8, then the same ten and a hundred times over.
  private val Steps = List(10L, 15L, 20L, 25L, 30L, 40L, 50L, 60L, 80L)

  /** Widths that read as round numbers, narrowest first: a step of each unit but the last up to
    * 800 of it, then of the last unit without end. A width is whole: no 1.5 B.
    */
  def widths(units: List[Long] = Decimal): Iterator[Long] =
    def of(unit: Long, powers: Iterator[Long]) =
      powers.flatMap(p => Steps.iterator.filter(step => step * p * unit % 10 == 0).map(step => step * p * unit / 10))
    units.init.iterator.flatMap(unit => of(unit, Iterator(1L, 10L, 100L))) ++
      of(units.last, Iterator.iterate(1L)(_ * 10).takeWhile(_ < Long.MaxValue / 1000))

  /** Where `count` bars of a round width start, and how wide they are, to hold `low` to `high`:
    * the narrowest width that does, from the multiple of it at or below `low`. A width is at least
    * a fortieth of `high`, so that values all alike fill one bar, not a bar a byte wide.
    */
  def range(low: Long, high: Long, units: List[Long] = Decimal, count: Int = Count): (Long, Long) =
    val least = math.max(1L, math.max((high - low + count - 1) / count, high / 40))
    widths(units)
      .filter(_ >= least)
      .map(width => (low / width * width, width))
      .find((start, width) => start + count * width > high)
      .getOrElse((0L, math.max(1L, high)))

  /** The bars that, with a row each for what lies under and over them, make [[Count]] rows: as many
    * equal bars as leave room for the rows the values need – five, four or three – from `low` to
    * `high`. `tails` says how many of those rows bars from a start to an end would need.
    */
  private[txd] def fit(low: Long, high: Long, units: List[Long], tails: (Long, Long) => Int): (Long, Long, Int) =
    val tries = (Count to 1 by -1).iterator.map { bars =>
      val (start, width) = range(low, high, units, bars)
      (start, width, bars, bars + tails(start, start + bars * width))
    }.toList
    val (start, width, bars, _) = tries.find(_._4 == Count).orElse(tries.find(_._4 <= Count)).getOrElse(tries.last)
    (start, width, bars)

  /** Exact, from values in memory – a value each for the partitions, say, with what each adds to
    * its bar's sum. The bars hold the 1st percentile to the 99th; the rest lie under or over them.
    */
  def of(values: Seq[(Long, Long)], units: List[Long] = Decimal): Bars =
    val sorted = values.map(_._1).sorted
    def at(q: Int) = percentile(sorted.toVector, q)
    def tails(start: Long, end: Long) =
      (if sorted.headOption.exists(_ < start) then 1 else 0) + (if sorted.lastOption.exists(_ >= end) then 1 else 0)
    if sorted.nonEmpty && alike(sorted.head.toDouble, sorted.last.toDouble, at(50).toDouble) then
      one(sorted.head, sorted.last, values.size.toLong, values.map(_._2).sum)
    else
      val (start, width, bars) = fit(at(1), at(99), units, tails)
      val drawn = Drawn(start, width, bars)
      values.foreach((value, weight) => drawn.add(value, 1, weight))
      drawn.result

  /** The `q`th percentile of sorted values, by nearest rank: the least value with `q` % of them at
    * or below it. Of three values the 90th and the 99th are the greatest, not the middle one.
    */
  def percentile(sorted: IndexedSeq[Long], q: Int): Long =
    if sorted.isEmpty then 0L else sorted(((q * sorted.size + 99) / 100 - 1).max(0).min(sorted.size - 1))

  /** Whether values from `least` to `greatest` are each within a tenth of their median. */
  private[txd] def alike(least: Double, greatest: Double, median: Double): Boolean =
    least >= 0.9 * median && greatest <= 1.1 * median

  /** The one bar of values all alike, from the least to the greatest, both in it. */
  private[txd] def one(least: Long, greatest: Long, count: Long, sum: Long): Bars =
    Bars(least, greatest - least + 1, Vector(count), Vector(sum), (0L, 0L), (0L, 0L), alike = true)

  /** Counts into bars, as values go by. */
  private[txd] final class Drawn(start: Long, width: Long, bars: Int):
    private val counts = Array.ofDim[Long](bars)
    private val sums = Array.ofDim[Long](bars)
    private var under = (0L, 0L)
    private var over = (0L, 0L)

    def add(value: Long, count: Long, sum: Long): Unit =
      if value < start then under = (under._1 + count, under._2 + sum)
      else
        val bar = (value - start) / width
        if bar < bars then
          counts(bar.toInt) += count
          sums(bar.toInt) += sum
        else over = (over._1 + count, over._2 + sum)

    def result: Bars = Bars(start, width, counts.toVector, sums.toVector, under, over)

/** Sizes counted finely on a log scale – thirty-two bins to each doubling, from 1 KiB – to be drawn
  * later as [[Bars]] of any width: a running aggregate of some 1 300 counters, whatever the number
  * of files (decision 6).
  */
final case class SizeSketch(files: Vector[Long], bytes: Vector[Long]):
  import SizeSketch.*

  def totalFiles: Long = files.sum

  /** Equal bars from the 1st percentile to the 99th, at a readable width; what is smaller or
    * larger lies under or over them, [[Bars.Count]] rows in all. A bin goes to the bar its middle
    * falls in, so a bar's edges are good to within the bin's width: 2 %.
    */
  def bars: Bars =
    val total = totalFiles
    // The first bin by which `q` % of the files are counted.
    def bin(q: Int): Int =
      val cumulative = files.scanLeft(0L)(_ + _).tail
      cumulative.indexWhere(_ * 100 >= total * q)
    val drawnBins = files.indices.filter(files(_) > 0)
    def tails(start: Long, end: Long) =
      (if drawnBins.headOption.exists(middle(_) < start) then 1 else 0) +
        (if drawnBins.lastOption.exists(middle(_) >= end) then 1 else 0)
    if total > 0 && Bars.alike(lower(drawnBins.head), upper(drawnBins.last).toDouble, middle(bin(50)).toDouble) then
      Bars.one(lower(drawnBins.head).toLong, upper(drawnBins.last), total, bytes.sum)
    else
      val (start, width, count) =
        if total == 0 then (0L, 1L, Bars.Count)
        else Bars.fit(lower(bin(1)).toLong, upper(bin(99)), Bars.Binary, tails)
      val drawn = Bars.Drawn(start, width, count)
      for i <- files.indices if files(i) > 0 do drawn.add(middle(i), files(i), bytes(i))
      drawn.result

object SizeSketch:
  private val PerDoubling = 32
  private val From = 10 // 1 KiB
  private val Bins = 1 + (63 - From) * PerDoubling

  private def bin(size: Long): Int =
    if size < (1L << From) then 0
    else math.min(Bins - 1, 1 + ((math.log(size.toDouble) / math.log(2) - From) * PerDoubling).toInt)

  private def lower(i: Int): Double = if i == 0 then 0.0 else math.pow(2, From + (i - 1).toDouble / PerDoubling)
  private def upper(i: Int): Long = math.pow(2, From + i.toDouble / PerDoubling).toLong
  private def middle(i: Int): Long = if i == 0 then 1L << (From - 1) else math.sqrt(lower(i) * upper(i)).toLong

  /** Counts as files go by: mutable, for one pass over a million of them; [[result]] is a value. */
  final class Counter:
    private val files = Array.ofDim[Long](Bins)
    private val bytes = Array.ofDim[Long](Bins)

    def add(size: Long): Unit =
      val i = bin(size)
      files(i) += 1
      bytes(i) += size

    def result: SizeSketch = SizeSketch(files.toVector, bytes.toVector)

/** The pieces every format's health is built from: its checks a line each, a check's detail, and
  * bars. The tabs themselves are each format's.
  */
object HealthPanels:

  /** The index of a table's health: every check a line, findings first and largest first, then
    * those that could not check, passed, or had nothing to check – each with the tab that tells
    * more.
    */
  def index(results: List[CheckResult], see: String => String): List[Section] =
    val lines = entries(results).map { entry =>
      List(entry.mark, Cell(entry.line, entry.tone), Cell(see(entry.check), Tone.Accent))
    }
    List(
      if lines.isEmpty then Section.titled("CHECKS", "none")
      else
        Grid(
          "CHECKS",
          Checks,
          List(Panels.left(""), Column("", shrink = Shrink.KeepStart), Panels.left("SEE")),
          lines
        )
    )

  /** A tab's checks in full, a block each, in the index's order: a finding's against, what, where
    * and fix; what a check that found nothing saw, and against what; why there was nothing to
    * check; why it could not.
    */
  def details(results: List[CheckResult]): List[Section] =
    val blocks =
      entries(results).map(entry => Wrapped(List(entry.mark, Cell(" "), Cell(entry.check, entry.tone))) :: entry.rows)
    Option
      .when(blocks.nonEmpty)(
        Prose(
          List(Wrapped(List(Cell("CHECKS", Tone.Heading))), Wrapped(Nil, List(Cell.dim(Checks)))) :::
            blocks.flatMap(Wrapped(Nil) :: _).drop(1)
        )
      )
      .toList

  private val Checks = "against what the table declares, findings first, largest first"

  /** A check's result as the index and a tab tell it: a mark, a line, labelled rows. */
  private final case class Entry(
      check: String,
      mark: Cell,
      tone: Tone,
      line: String,
      rows: List[Wrapped]
  )

  private def entries(results: List[CheckResult]): List[Entry] =
    val findings = ordered(results.collect { case CheckResult.Applicable(_, _, found, _) => found }.flatten)
      .map(found => Entry(found.check, Cell("!", Tone.Warn), Tone.Warn, found.headline, rows(found)))
    val failed = results.collect { case CheckResult.Failed(check, failure) =>
      val lines = Render.failure.lines(failure).map(_.trim)
      val error = lines.headOption.fold("")(_.stripPrefix("error: "))
      Entry(
        check,
        Cell("✗", Tone.Bad),
        Tone.Bad,
        s"$check could not be checked: $error",
        // What the failure says after its first line – the file, what to do – is the detail.
        labelled(("error" -> error) :: lines.drop(1).map("" -> _))
      )
    }
    val passed = results.collect { case CheckResult.Applicable(check, threshold, Nil, measured) =>
      Entry(
        check,
        Cell("✓", Tone.Good),
        Tone.Plain,
        measured,
        labelled(List("against" -> threshold.label, "seen" -> measured))
      )
    }
    val idle = results.collect { case CheckResult.NotApplicable(check, reason) =>
      Entry(check, Cell.dim("–"), Tone.Dim, reason, labelled(List("why" -> reason)))
    }
    findings ::: failed ::: passed ::: idle

  /** One finding: its check, then rows labelled against, what, where and fix. */
  def finding(found: Finding): Section =
    Prose(Wrapped(List(Cell("!", Tone.Warn), Cell(" "), Cell(found.check, Tone.Warn))) :: rows(found))

  private def rows(found: Finding): List[Wrapped] =
    val against = found.threshold.label + (if found.subject != Finding.Table then s" · ${found.subject}" else "")
    labelled(
      List("against" -> Some(against), "what" -> Some(found.what), "where" -> found.where, "fix" -> found.remedy)
        .collect { case (label, Some(text)) => label -> text }
    )

  /** Rows of a block: a label, then its value, which wraps under itself at the pane's width. */
  private def labelled(rows: List[(String, String)]): List[Wrapped] =
    rows.map((label, text) => Wrapped(List(Cell(s"  ${label.padTo(Label - 2, ' ')}", Tone.Dim)), List(Cell(text))))

  private val Label = 11

  /** Largest impact first, in bytes, then in files; findings with neither keep their order. */
  def ordered(findings: List[Finding]): List[Finding] =
    findings.zipWithIndex
      .sortBy((finding, i) => (-finding.impact.bytes.getOrElse(-1L), -finding.impact.files.getOrElse(-1L), i))
      .map(_._1)

  /** Bars drawn: what lies under them, then a range to a row – a bar of its count against the
    * most, its count and sum with their shares, and what of the table's own falls in it – then what
    * lies over them.
    */
  def bars(
      title: String,
      note: String,
      bars: Bars,
      label: Long => String,
      headers: (String, String),
      sum: Long => Cell,
      marks: ((Long, Long)) => String = _ => ""
  ): Section =
    val most = (bars.counts :+ bars.under._1 :+ bars.over._1).maxOption.getOrElse(0L)
    val totalSum = bars.sums.sum + bars.under._2 + bars.over._2
    // A second header names the sums; without one, there are none to show.
    val sums = headers._2.nonEmpty
    def row(range: String, count: Long, total: Long, marked: String) =
      List(Cell(range), Cell.bar(count, most, 20), Cell.number(count), Panels.share(count, bars.total)) :::
        (if sums then List(sum(total), Panels.share(total, totalSum)) else Nil) ::: List(Cell.dim(marked))
    val (underCount, underSum) = bars.under
    val (overCount, overSum) = bars.over
    val rows = bars.span match
      case Some((least, greatest)) =>
        val spelled = if least == greatest then label(least) else s"${label(least)} – ${label(greatest)}"
        List(row(spelled, bars.counts.sum, bars.sums.sum, marks((least, greatest + 1))))
      case None =>
        Option
          .when(underCount > 0)(row(s"under ${label(bars.start)}", underCount, underSum, marks((0L, bars.start))))
          .toList ::: bars.ranges.zipWithIndex.map { case ((from, until), i) =>
          row(s"${label(from)} – ${label(until)}", bars.counts(i), bars.sums(i), marks((from, until)))
        }.toList ::: Option
          .when(overCount > 0)(
            row(s"${label(bars.end)} and over", overCount, overSum, marks((bars.end, Long.MaxValue)))
          )
          .toList
    Grid(
      title,
      note,
      List(Panels.left(""), Panels.left(""), Panels.right(headers._1), Panels.right("")) :::
        (if sums then List(Panels.right(headers._2), Panels.right("")) else Nil) :::
        List(Column("", shrink = Shrink.KeepStart)),
      rows
    )

  /** `4 MiB – 384 MiB`, `under 4 MiB`, `1 GiB and over`. */
  def rangeLabel(from: Long, until: Option[Long]): String = (from, until) match
    case (0L, Some(end)) => s"under ${Render.bytes(end)}"
    case (start, None) => s"${Render.bytes(start)} and over"
    case (start, Some(end)) => s"${Render.bytes(start)} – ${Render.bytes(end)}"
