// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.parquet

import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.LogicalTypeAnnotation.{TimeUnit, decimalType, stringType, timeType, timestampType}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.{BINARY, FIXED_LEN_BYTE_ARRAY, INT32, INT64}
import org.apache.parquet.schema.{LogicalTypeAnnotation, PrimitiveType, Types}

/** A footer's bounds spelled as `Bounds` spells them, from the value and its logical type. */
class BoundsSpellingSuite extends munit.FunSuite:

  private def primitive(name: PrimitiveType.PrimitiveTypeName, logical: LogicalTypeAnnotation | Null, length: Int = 0) =
    Types.optional(name).length(length).as(logical).named("c")

  private def longs(t: PrimitiveType, min: Long, max: Long) =
    val stats = Statistics.createStats(t)
    stats.updateStats(min)
    stats.updateStats(max)
    Parquet.minMax(stats)

  test("a time to the second, a timestamp with a zone ending Z, one without as its wall time") {
    assertEquals(
      longs(primitive(INT64, timeType(true, TimeUnit.MICROS)), 1_800_000_000L, 1_800_000_001L),
      ("00:30:00", "00:30:00.000001")
    )
    val instant = 1_796_943_600_000_000L // 2026-12-10T23:00:00Z
    assertEquals(
      longs(primitive(INT64, timestampType(true, TimeUnit.MICROS)), instant, instant)._1,
      "2026-12-10T23:00:00Z"
    )
    assertEquals(
      longs(primitive(INT64, timestampType(false, TimeUnit.MICROS)), instant, instant)._1,
      "2026-12-10T23:00:00"
    )
    assertEquals(
      longs(primitive(INT64, timestampType(true, TimeUnit.NANOS)), -1L, 0L),
      ("1969-12-31T23:59:59.999999999Z", "1970-01-01T00:00:00Z")
    )
  }

  test("a decimal plain, whatever holds it; bytes in hex; a string as it is") {
    val ints = Statistics.createStats(primitive(INT32, decimalType(9, 9)))
    ints.updateStats(0)
    assertEquals(Parquet.minMax(ints), ("0.000000000", "0.000000000"))
    val fixed = Statistics.createStats(primitive(FIXED_LEN_BYTE_ARRAY, decimalType(2, 9), length = 4))
    fixed.updateStats(Binary.fromConstantByteArray(Array[Byte](-1, -1, -1, -2)))
    assertEquals(Parquet.minMax(fixed)._1, "-0.02")
    val bytes = Statistics.createStats(primitive(BINARY, null))
    bytes.updateStats(Binary.fromConstantByteArray(Array[Byte](0, -1)))
    assertEquals(Parquet.minMax(bytes)._1, "0x00FF")
    val text = Statistics.createStats(primitive(BINARY, stringType))
    text.updateStats(Binary.fromString("Zürich"))
    assertEquals(Parquet.minMax(text)._1, "Zürich")
  }
