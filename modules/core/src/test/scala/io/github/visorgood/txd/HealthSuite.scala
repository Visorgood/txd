// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import io.github.visorgood.txd.Section.{Grid, Prose, Text}

/** The pieces every format's health is made of (decision 14): sizes counted into bands and drawn
  * as bars, and the results of checks laid out – a line each in the index, in full in a tab.
  */
class HealthSuite extends munit.FunSuite:

  private val KiB = 1024L
  private val MiB = 1024L * 1024

  private val target = Threshold("512 MiB", Threshold.Source.Default("iceberg"))

  private def finding(check: String, bytes: Option[Long] = None, files: Option[Long] = None) =
    Finding(check, target, Finding.Table, s"$check, in a line", s"$check found", impact = Impact(bytes, files))

  private def text(section: Section): List[String] = section match
    case Text(lines) => lines.map(_.map(_.text).mkString)
    // At the width a pane of a wide terminal has: lines are wrapped where they are laid out.
    case Prose(lines) => lines.flatMap(_.at(100)).map(_.map(_.text).mkString)
    case other => fail(s"not text: ${other.toString}")

  private val results = List(
    CheckResult.Applicable("write.target-file-size-bytes", target, List(finding("write.target-file-size-bytes")), ""),
    CheckResult.Applicable(
      "default-spec-id",
      Threshold("1", Threshold.Source.TableMetadata),
      Nil,
      "every data file under spec 1"
    ),
    CheckResult.NotApplicable("max-ref-age-ms", "no ref sets one"),
    CheckResult.Failed("manifests", Failure.Unexpected("manifest list", "gone"))
  )

  // -- bands and bars --------------------------------------------------------

  test("a file lands in the band whose range holds it: an edge starts the band above it") {
    val counter = SizeBands.Counter(Vector(4 * MiB, 384 * MiB, 922 * MiB))
    List(0L, 4 * MiB - 1, 4 * MiB, 100 * MiB, 384 * MiB, 2048 * MiB).foreach(counter.add)
    val bands = counter.result
    assertEquals(bands.files, Vector(2L, 2L, 1L, 1L))
    assertEquals(bands.bytes, Vector(4 * MiB - 1, 104 * MiB, 384 * MiB, 2048 * MiB))
    assertEquals(bands.ranges.head, (0L, Some(4 * MiB)))
    assertEquals(bands.ranges.last, (922 * MiB, None))
    assertEquals(bands.below(384 * MiB), (4L, 108 * MiB - 1))
    assertEquals(bands.atOrAbove(922 * MiB), (1L, 2048 * MiB))
  }

  test("edges given out of order or twice make the same bands") {
    val counter = SizeBands.Counter(Vector(384 * MiB, 4 * MiB, 384 * MiB))
    counter.add(5 * MiB)
    assertEquals(counter.result.edges, Vector(4 * MiB, 384 * MiB))
    assertEquals(counter.result.files, Vector(0L, 1L, 0L))
  }

  test("a bar is a round number of its unit wide: 1, 1.5, 2, 2.5, 3, 4, 5, 6 or 8, ten or a hundred of it") {
    assertEquals(Bars.Count, 5)
    assertEquals(Bars.widths(Bars.Binary).take(10).toList, List(1L, 2L, 3L, 4L, 5L, 6L, 8L, 10L, 15L, 20L))
    assert(Bars.widths(Bars.Binary).takeWhile(_ <= 2 * MiB).contains(3 * MiB / 2))
    assert(!Bars.widths(Bars.Binary).takeWhile(_ <= 2 * KiB).contains(1000L))
    assertEquals(Bars.widths().takeWhile(_ <= 100).toList.takeRight(4), List(60L, 80L, 100L).prepended(50L))
  }

  test("bars start at a multiple of their width at or below the low end, and hold the high end") {
    assertEquals(Bars.range(0, 49 * MiB, Bars.Binary), (0L, 10 * MiB))
    assertEquals(Bars.range(1 * MiB, 650 * MiB, Bars.Binary), (0L, 150 * MiB))
    // Files all over 200 MiB: the bars start there, not at 0.
    assertEquals(Bars.range(210 * MiB, 590 * MiB, Bars.Binary), (200 * MiB, 100 * MiB))
    assertEquals(Bars.range(1, 99), (0L, 20L))
    assertEquals(Bars.range(3, 3), (3L, 1L))
  }

  test("values all alike fill one bar a fortieth of them wide, not a bar of one byte") {
    assertEquals(Bars.range(48 * MiB, 48 * MiB, Bars.Binary), (48 * MiB, 3 * MiB / 2))
  }

  test("bars hold the 1st percentile to the 99th; the rest lie under and over them, five rows in all") {
    val values = ((100L to 199L) :+ 5L :+ 10_000L).map(v => v -> 1L)
    val bars = Bars.of(values)
    // A row under and a row over: three bars, wider, to make five rows.
    assertEquals((bars.start, bars.width), (80L, 40L))
    assertEquals(bars.counts, Vector(20L, 40L, 40L))
    assertEquals(bars.under, (1L, 1L))
    assertEquals(bars.over, (1L, 1L))
    assertEquals(bars.total, 102L)
  }

  test("with nothing under or over them, five bars make the five rows; with one of the two, four") {
    assertEquals(Bars.of((1L to 99L).map(v => v -> 1L)).counts.size, 5)
    val over = Bars.of(((1L to 99L) :+ 10_000L).map(v => v -> 1L))
    assertEquals((over.counts.size, over.under, over.over._1), (4, (0L, 0L), 1L))
  }

  test("a sketch keeps no file, and draws files of one size in the bar that holds that size") {
    val counter = SizeSketch.Counter()
    (1 to 1000).foreach(_ => counter.add(49 * MiB))
    val bars = counter.result.bars
    assert(bars.start <= 49 * MiB && 49 * MiB < bars.start + bars.width, bars.toString)
    assertEquals(bars.counts.head, 1000L)
    assertEquals(bars.sums.head, 49000 * MiB)
    assertEquals(bars.total, 1000L)
  }

  test("a sketch's bars hold small files and large apart") {
    val counter = SizeSketch.Counter()
    (1 to 900).foreach(i => counter.add(2 * MiB + i))
    // Away from an edge: a bar's edges are good to the width of a bin, 2 %.
    (1 to 100).foreach(i => counter.add(520 * MiB + i))
    val bars = counter.result.bars
    // From about 2 MiB to just over 520 MiB: five bars of 150 MiB, from 0.
    assertEquals((bars.start, bars.width), (0L, 150 * MiB))
    assertEquals(bars.counts, Vector(900L, 0L, 0L, 100L, 0L))
    assertEquals(bars.total, 1000L)
  }

  test("a sketch's bars start where its files do") {
    val counter = SizeSketch.Counter()
    (1 to 500).foreach(i => counter.add(250 * MiB + i))
    (1 to 500).foreach(i => counter.add(550 * MiB + i))
    val bars = counter.result.bars
    assertEquals((bars.start, bars.width), (240 * MiB, 80 * MiB))
    assertEquals(bars.counts, Vector(500L, 0L, 0L, 500L, 0L))
    assertEquals(bars.under, (0L, 0L))
  }

  test("a percentile is by nearest rank: of three values, the 90th and the 99th are the greatest") {
    val three = Vector(8L, 9L, 14L)
    assertEquals(List(1, 50, 90, 99).map(Bars.percentile(three, _)), List(8L, 9L, 14L, 14L))
    assertEquals(Bars.percentile((1L to 100L).toVector, 99), 99L)
    assertEquals(Bars.percentile(Vector.empty, 50), 0L)
    // So the bars of three values hold all three: none of them lies over the bars.
    assertEquals(Bars.of(three.map(_ * 1024 -> 1L), Bars.Binary).over, (0L, 0L))
  }

  test("values each within a tenth of their median are one bar, from the least to the greatest") {
    val eights = Bars.of(Seq.fill(30)(8L -> 10L))
    assertEquals(
      (eights.span, eights.counts, eights.sums, eights.total),
      (Some((8L, 8L)), Vector(30L), Vector(300L), 30L)
    )
    assertEquals(Bars.of((95L to 105L).map(_ -> 1L)).span, Some((95L, 105L)))
    // 90 is more than a tenth under the median, 102: five bars, as ever.
    assertEquals(Bars.of((90L to 115L).map(_ -> 1L)).span, None)
    val counter = SizeSketch.Counter()
    (1 to 100).foreach(i => counter.add(128 * MiB + i * KiB))
    val sketched = counter.result.bars
    assert(sketched.span.exists((least, greatest) => least <= 128 * MiB && greatest > 128 * MiB), sketched.toString)
  }

  test("one bar of values alike is one row, spelled as one value where they are one") {
    def rows(bars: Bars) = HealthPanels.bars("X", "", bars, _.toString, ("N", ""), Cell.number(_)) match
      case Grid(_, _, _, rows) => rows.map(_.head.text)
      case other => fail(other.toString)
    assertEquals(rows(Bars.of(Seq.fill(3)(8L -> 1L))), List("8"))
    assertEquals(rows(Bars.of((95L to 105L).map(_ -> 1L))), List("95 – 105"))
  }

  // -- findings ----------------------------------------------------------------

  test("findings are ordered by bytes, then by files; the rest keep their order") {
    val order = HealthPanels.ordered(
      List(
        finding("no-impact-1"),
        finding("files", files = Some(10)),
        finding("small", bytes = Some(1)),
        finding("no-impact-2"),
        finding("large", bytes = Some(100))
      )
    )
    assertEquals(order.map(_.check), List("large", "small", "files", "no-impact-1", "no-impact-2"))
  }

  /** A grid as its title, note and rows of text. */
  private def grid(section: Section): (String, String, List[List[String]]) = section match
    case Grid(title, note, _, rows) => (title, note, rows.map(_.map(_.text)))
    case other => fail(s"not a grid: ${other.toString}")

  test("the index is every check a line, findings first, then what could not check, passed, did not apply") {
    assertEquals(
      HealthPanels.index(results, check => s"tab of $check").map(grid),
      List(
        (
          "CHECKS",
          "against what the table declares, findings first, largest first",
          List(
            List("!", "write.target-file-size-bytes, in a line", "tab of write.target-file-size-bytes"),
            List("✗", "manifests could not be checked: unexpected manifest list", "tab of manifests"),
            List("✓", "every data file under spec 1", "tab of default-spec-id"),
            List("–", "no ref sets one", "tab of max-ref-age-ms")
          )
        )
      )
    )
  }

  test("a tab tells each check as a block of labelled rows, in the index's order; a failure in full") {
    assertEquals(
      HealthPanels.details(results).map(text),
      List(
        List(
          "CHECKS",
          "against what the table declares, findings first, largest first",
          "! write.target-file-size-bytes",
          "  against  512 MiB · iceberg-default",
          "  what     write.target-file-size-bytes found",
          "",
          "✗ manifests",
          "  error    unexpected manifest list",
          "           gone",
          "",
          "✓ default-spec-id",
          "  against  1 · table-metadata",
          "  seen     every data file under spec 1",
          "",
          "– max-ref-age-ms",
          "  why      no ref sets one"
        )
      )
    )
  }

  test("a tab with no checks has no section for them") {
    assertEquals(HealthPanels.details(Nil), Nil)
  }

  test("a label's value wraps under the value, not under the label") {
    val long = finding("c").copy(where = Some("flink append " * 10), remedy = Some("rewrite"))
    val lines = text(HealthPanels.finding(long))
    assertEquals(lines.head, "! c")
    assert(lines(3).startsWith("  where    flink append"), lines(3))
    assert(lines(4).matches(" {11}\\S.*"), lines(4))
    assertEquals(lines.last, "  fix      rewrite")
  }

  test("a table with no checks says so, rather than showing nothing") {
    assertEquals(HealthPanels.index(Nil, _ => ""), List(Section.titled("CHECKS", "none")))
  }

  test("a procedure's default is named with its option") {
    assertEquals(
      Threshold("0.3", Threshold.Source.Default("iceberg", Some("rewrite_data_files"))).label,
      "0.3 · iceberg-default of rewrite_data_files"
    )
  }

  // -- words -------------------------------------------------------------------

  test("a number keeps its unit, and a span its parts") {
    assertEquals(Wrapped.wrap("the oldest is 4 d 4 h old", 14), List("the oldest is", "4 d 4 h old"))
    assertEquals(
      Wrapped.wrap("files of 124.2 MiB, 30 % of them", 12),
      List("files of", "124.2 MiB,", "30 % of them")
    )
  }

  test("a line is wrapped between words, never inside a number") {
    assertEquals(
      Wrapped.wrap("19 084 of 19 084 data files are under it", 12),
      List("19 084 of", "19 084 data", "files are", "under it")
    )
    val lines = Wrapped.cells(List(Cell("check", Tone.Name), Cell.dim("1 234 567 rows")), 14)
    assertEquals(lines.map(_.map(_.text).mkString), List("check", "1 234 567 rows"))
    assertEquals(lines.map(_.map(_.tone)), List(List(Tone.Name), List(Tone.Dim)))
  }

  test("a labelled row wraps at the width it is laid out at, under its own start") {
    val row = Wrapped(List(Cell("  what     ", Tone.Dim)), List(Cell("19 084 of 19 084 data files are under it")))
    assertEquals(
      row.at(35).map(_.map(_.text).mkString),
      List("  what     19 084 of 19 084 data", "           files are under it")
    )
    assertEquals(row.at(200).size, 1)
    // However narrow the pane, the text keeps room for a few words; the pane cuts the rest.
    assertEquals(row.at(20), row.at(11 + Wrapped.Narrowest))
    assertEquals(Wrapped(List(Cell("✓", Tone.Good))).at(1), List(List(Cell("✓", Tone.Good))))
  }

  test("a range is spelled from its edges") {
    assertEquals(HealthPanels.rangeLabel(0, Some(4 * MiB)), "under 4.0 MiB")
    assertEquals(HealthPanels.rangeLabel(4 * MiB, Some(384 * MiB)), "4.0 MiB – 384.0 MiB")
    assertEquals(HealthPanels.rangeLabel(922 * MiB, None), "922.0 MiB and over")
  }
