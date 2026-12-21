// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import java.time.{Instant, LocalDateTime, LocalTime}

class BoundsSuite extends munit.FunSuite:

  private def verdict(typeName: String, table: (String, String), file: (String, String)): String =
    Bounds.verdict(typeName, (Some(table._1), Some(table._2)), (Some(file._1), Some(file._2))).text

  test("one spelling: bytes in hex, a time to the second, a timestamp with a zone in UTC, a decimal plain") {
    assertEquals(Bounds.hex(Array[Byte](0, -1)), "0x00FF")
    assertEquals(Bounds.hex(Array.emptyByteArray), "0x")
    assertEquals(Bounds.time(LocalTime.of(0, 30)), "00:30:00")
    assertEquals(Bounds.time(LocalTime.of(0, 30, 0, 1000)), "00:30:00.000001")
    assertEquals(Bounds.timestamp(LocalDateTime.of(2026, 12, 10, 23, 0)), "2026-12-10T23:00:00")
    assertEquals(Bounds.instant(Instant.parse("2026-12-10T23:00:00Z")), "2026-12-10T23:00:00Z")
    assertEquals(Bounds.decimal(java.math.BigDecimal("0E-10")), "0.0000000000")
  }

  test("bounds are the same by value: -0.0 is 0.0, and a decimal's scale is no difference") {
    assertEquals(verdict("double", ("0.0", "1.5"), ("-0.0", "1.5")), "same")
    assertEquals(verdict("decimal(10, 2)", ("1.50", "2"), ("1.5", "2.00")), "same")
    assertEquals(verdict("string", ("a", "b"), ("a", "b")), "same")
  }

  test("a table's bounds may be wider than the file's, a string's cut short; narrower is a fault") {
    assertEquals(
      verdict("string", ("https://example.", "https://example/"), ("https://example.com/a", "https://example.com/z")),
      "wider"
    )
    assertEquals(
      verdict(
        "timestamptz",
        ("2026-11-01T00:22:54Z", "2026-11-10T23:53:49.999999Z"),
        ("2026-11-01T00:22:54Z", "2026-11-10T23:53:49Z")
      ),
      "wider"
    )
    assertEquals(verdict("long", ("2", "10"), ("1", "10")), "narrower")
    // Numbers by value, not text: 9 is below 10.
    assertEquals(verdict("int", ("9", "10"), ("9", "10")), "same")
    assertEquals(verdict("int", ("1", "10"), ("9", "9")), "wider")
  }

  test("strings order by code point, bytes by their hex; a type these do not know only says it differs") {
    assertEquals(Bounds.compare("string", "Z", "a"), Some(-1))
    assertEquals(Bounds.compare("string", "\uFFFF", "\uD83D\uDE00").map(_.sign), Some(-1))
    assertEquals(Bounds.compare("binary", "0x00", "0x0001").map(_.sign), Some(-1))
    assertEquals(verdict("struct<a: int>", ("x", "y"), ("x", "z")), "differs")
    assertEquals(Bounds.verdict("long", (None, None), (Some("1"), Some("2"))), Cell.Dash)
  }
