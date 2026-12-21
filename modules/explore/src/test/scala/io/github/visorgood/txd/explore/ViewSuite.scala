// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

import io.github.visorgood.txd.*

import io.github.visorgood.txd.Section.{Facts, Grid, Text}

/** `View`: how a tab becomes lines at a given width. Pure, so compared as plain text. */
class ViewSuite extends munit.FunSuite:

  private def laid(tab: Tab, width: Int = 80): List[String] = View.lines(tab, width).toList.map(View.plain)

  // `new`, not the case's apply: that would type it as `Section` and hide its fields.
  private val sizes = new Grid(
    "FILES",
    "2 files",
    List(
      Column("FILE", shrink = Shrink.KeepEnd),
      Column("RECORDS", Align.Right),
      Column("NOTE", shrink = Shrink.KeepStart)
    ),
    List(
      List(Cell("data/country=DE/00000-0-a.parquet"), Cell.number(600), Cell("written by spark")),
      List(Cell("data/country=US/00001-0-b.parquet"), Cell.number(12000), Cell("compacted"))
    )
  )

  test("a grid has its heading, what it shows under it, a header row, and columns sized to their content") {
    assertEquals(
      laid(Tab("", List(sizes))),
      List(
        "FILES",
        "2 files",
        "  FILE                               RECORDS  NOTE",
        "  data/country=DE/00000-0-a.parquet      600  written by spark",
        "  data/country=US/00001-0-b.parquet   12 000  compacted"
      )
    )
  }

  test("when a grid is too wide, the widest shrinkable column gives way first, and a path keeps its end") {
    // 48 columns inside the indent; naturally 33 + 7 + 16 and two gaps make 60, so FILE gives 9,
    // down to the 24 the column that names the row keeps, and NOTE the other 3.
    assertEquals(
      laid(Tab("", List(sizes)), width = 50),
      List(
        "FILES",
        "2 files",
        "  FILE                      RECORDS  NOTE",
        "  …ry=DE/00000-0-a.parquet      600  written by s…",
        "  …ry=US/00001-0-b.parquet   12 000  compacted"
      )
    )
  }

  test("columns never shrink below their floor, and numbers never shrink at all") {
    // The first column names the row: it keeps 24 of its 33; RECORDS keeps its 7, NOTE its 8.
    assertEquals(View.columnWidths(sizes.columns, sizes.rows, width = 43), List(24, 7, 8))
    // Narrower still, the columns after it are left out whole, from the right.
    assertEquals(View.columnWidths(sizes.columns, sizes.rows, width = 33), List(24, 7, -1))
    assertEquals(View.columnWidths(sizes.columns, sizes.rows, width = 10), List(24, -1, -1))
  }

  test("the widest shrinkable column is taken from until it is no longer the widest") {
    val columns = List(Column("ID"), Column("A", shrink = Shrink.KeepStart), Column("B", shrink = Shrink.KeepStart))
    val rows = List(List(Cell("1"), Cell("y" * 20), Cell("x" * 30)))
    assertEquals(View.columnWidths(columns, rows, width = 46), List(2, 20, 20))
    assertEquals(View.columnWidths(columns, rows, width = 36), List(2, 15, 15))
  }

  test("the column that names the row gives up its width last, and optional columns are left out") {
    val columns = List(
      Column("REGION", shrink = Shrink.KeepStart),
      Column("NOTE", shrink = Shrink.KeepStart),
      Column("VS LARGEST", optional = true),
      Column("SIZE", Align.Right)
    )
    val rows = List(List(Cell("region-00"), Cell("x" * 30), Cell("█" * 10), Cell("26.0 KiB")))
    assertEquals(View.columnWidths(columns, rows, width = 60), List(9, 27, 10, 8))
    // At 41 the bars would fit only with NOTE at 8; without them, NOTE keeps 19.
    assertEquals(View.columnWidths(columns, rows, width = 40), List(9, 19, -1, 8))
    val lines = laid(Tab("", List(Grid("G", "", columns, rows))), width = 32)
    assertEquals(lines.drop(1), List("  REGION     NOTE           SIZE", "  region-00  xxxxxxxx…  26.0 KiB"))
  }

  test("a number that still does not fit is left out whole, from the right, never cut short") {
    val columns =
      List(Column("DAY", shrink = Shrink.KeepStart), Column("FILES", Align.Right), Column("DELETED", Align.Right))
    val rows = List(List(Cell("2026-11-01"), Cell("64"), Cell("1 390 pos")))
    assertEquals(View.columnWidths(columns, rows, width = 30), List(10, 5, 9))
    assertEquals(View.columnWidths(columns, rows, width = 24), List(10, 5, -1))
    val lines = laid(Tab("", List(Grid("G", "", columns, rows))), width = 24)
    assertEquals(lines.drop(1), List("  DAY         FILES", "  2026-11-01     64"))
  }

  test("a cut value says it was cut, at the end it gave up") {
    assertEquals(View.cut("abcdefghij", 6, Shrink.KeepStart), "abcde…")
    assertEquals(View.cut("abcdefghij", 6, Shrink.KeepEnd), "…fghij")
    assertEquals(View.cut("abcdefghij", 6, Shrink.Middle), "ab…hij")
    assertEquals(View.cut("abcdefghij", 6, Shrink.Never), "abcdefghij")
    assertEquals(View.cut("abc", 6, Shrink.KeepStart), "abc")
  }

  test("facts line their values up after the longest label") {
    val facts = Facts("FILE", "", List(Fact("records", Cell.number(300)), Fact("data sequence", Cell("3"))))
    assertEquals(laid(Tab("", List(facts))), List("FILE", "  records        300", "  data sequence  3"))
  }

  test("a path too long for the line keeps its end, where the file name is") {
    val facts =
      Facts("", "", List(Fact("path", Cell("s3://bucket/warehouse/db/table/data/00000-0-abcdef.parquet", Tone.Path))))
    assertEquals(laid(Tab("", List(facts)), width = 30), List("  path  …0000-0-abcdef.parquet"))
  }

  test("sections are separated by one blank line, and a tab's height counts every line") {
    val tab = Tab(
      "",
      List(sizes, Text(List(List(Cell("one")), List(Cell("two")))), Facts("X", "", List(Fact("a", Cell("b")))))
    )
    val lines = laid(tab)
    assertEquals(lines.count(_.isEmpty), 2)
    assertEquals(lines.size, tab.height)
  }

  test("a tab laid out on demand gives the same lines as all at once, for any slice") {
    val big = Grid(
      "FILES",
      "",
      List(Column("FILE", shrink = Shrink.KeepEnd), Column("SIZE", Align.Right)),
      (1 to 1000).toList.map(i => List(Cell(s"s3://lake/data/file-$i.parquet"), Cell(i.toString)))
    )
    val tab = Tab("", List(sizes, big, Text(List(List(Cell("end"))))))
    val all = View.lines(tab, 40)
    val laid = View.layout(tab, 40)
    assertEquals(laid.height, all.size)
    assertEquals(laid.height, tab.height)
    assertEquals(laid.slice(500, 510), all.slice(500, 510))
    assertEquals(laid.slice(laid.height - 3, laid.height + 5), all.takeRight(3))
    assertEquals(laid.slice(-2, 1), all.take(1))
  }

  test("prose wraps at the width it is laid out at, and the tab's height at that width counts it") {
    val prose = Section.Prose(
      List(Wrapped(List(Cell("  what     ", Tone.Dim)), List(Cell("one two three four five six seven eight nine ten"))))
    )
    val tab = Tab("", List(sizes, prose))
    val wide = View.lines(tab, 120)
    val narrow = View.lines(tab, 40)
    assertEquals(wide.size, tab.height(120))
    assertEquals(narrow.size, tab.height(40))
    assertEquals(narrow.size, wide.size + 1)
    assertEquals(View.plain(narrow.last), "           seven eight nine ten")
  }

  test("a bar is drawn in eighths, so small differences still show") {
    assertEquals(Cell.bar(10, 10, width = 4).text, "████")
    assertEquals(Cell.bar(5, 10, width = 4).text, "██")
    assertEquals(Cell.bar(1, 10, width = 4).text, "▍")
    assertEquals(Cell.bar(0, 10, width = 4).text, "")
    assertEquals(Cell.bar(1, 100000, width = 4).text, "▏")
  }
