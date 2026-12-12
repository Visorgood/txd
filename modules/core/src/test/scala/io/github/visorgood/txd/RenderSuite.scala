// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** The numbers every panel prints, as properties over every value – boundaries first.
  *
  * Generators aimed at the edges, not spread evenly: drawn uniformly, a value that rounds up to
  * the next unit is one in millions, and 500 runs never find it. The three bugs these found had
  * passed every example test.
  */
class RenderSuite extends ScalaCheckSuite:

  /** A value just under, at, or just over a binary unit, and anything else now and then. */
  private val nearUnits: Gen[Long] =
    Gen.frequency(
      8 -> (for
        unit <- Gen.choose(1, 6)
        offset <- Gen.choose(-(1L << (10 * (unit - 1))), 1L << (10 * (unit - 1)))
      yield ((1L << (10 * unit)) + offset).max(0L)),
      2 -> Gen.choose(0L, Long.MaxValue)
    )

  private val tenthsBand: Gen[Double] =
    Gen.oneOf(Gen.choose(-1.0, 1.0), Gen.choose(-1000.0, 1000.0), Gen.oneOf(-0.05, -0.04, 0.05, 0.95, -0.95, 9.95))

  property("count reads back as the number it counts, Long.MinValue included") {
    forAll(Gen.oneOf(Gen.long, Gen.oneOf(Long.MinValue, Long.MaxValue, 0L, -1L, 999L, 1000L)))(n =>
      Render.count(n).replace(" ", "").toLong == n
    )
  }

  property("count groups in threes with a space, and nothing else") {
    forAll(Gen.long)(n => Render.count(n).matches("-?\\d{1,3}( \\d{3})*"))
  }

  property("tenths is the value to the nearest tenth, its sign kept, and never minus zero") {
    forAll(tenthsBand) { d =>
      val text = Render.tenths(d)
      (text.toDouble - d).abs <= 0.05 + 1e-9 && text != "-0.0" && text.matches("-?\\d+\\.\\d")
    }
  }

  property("bytes never shows 1024 of a unit: that is one of the next") {
    forAll(nearUnits)(n => !Render.bytes(n).startsWith("1024.0"))
  }

  property("bytes in a unit is the size to within a twentieth of that unit") {
    forAll(nearUnits.suchThat(_ >= 1024)) { n =>
      val (number, unit) = Render.bytes(n).span(_ != ' ')
      val scale = Vector("KiB", "MiB", "GiB", "TiB", "PiB", "EiB").indexOf(unit.trim) + 1
      scale > 0 && (number.toDouble * (1L << (10 * scale)).toDouble - n.toDouble).abs <= (1L << (10 * scale)) / 20.0
    }
  }

  test("the three a property found") {
    assertEquals(Render.tenths(-0.49), "-0.5")
    assertEquals(Render.bytes(1048553), "1.0 MiB")
    assertEquals(Render.count(Long.MinValue), "-9 223 372 036 854 775 808")
  }

  property("a namespace reads back from what it prints, when no level holds a dot") {
    forAll(Gen.listOf(Gen.alphaNumStr.suchThat(level => level.nonEmpty && !level.contains('.'))))(levels =>
      Namespace.parse(Namespace.of(levels*).toString) == Namespace.of(levels*)
    )
  }
