// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.{Panel, View}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.types.Types
import org.apache.iceberg.{PartitionSpec, Schema, SortOrder}

import java.nio.file.Path

/** Tests `MetadataReads.describe` and the table panel `describe` prints – R2 and R3. */
class DescribeSuite extends munit.FunSuite:

  private case class Fixture(dir: Path, catalog: HadoopCatalog)

  private val warehouse = FunFixture[Fixture](
    setup = _ =>
      val dir = Warehouse.createTemporary()
      Fixture(dir, Warehouse.open(dir))
    ,
    teardown = fixture =>
      fixture.catalog.close()
      Warehouse.deleteRecursively(fixture.dir)
  )

  // -- rendering is pure, so most cases need no catalog -----------------------

  private val simpleSchema = new Schema(
    Types.NestedField.required(1, "id", Types.LongType.get()),
    Types.NestedField.optional(2, "name", Types.StringType.get())
  )

  private val neverWritten = TableLayout(
    formatVersion = 2,
    location = "file:/wh/db/plain",
    uuid = "3f1b0c8a-0000-0000-0000-000000000001",
    lastUpdatedMs = 1788782400000L, // 2026-09-07 12:00:00Z
    snapshotCount = 0,
    refs = Nil,
    nextRowId = None,
    current = None,
    lastSequenceNumber = Some(0),
    lastColumnId = 2,
    lastPartitionId = 999,
    encryptionKeys = Nil
  )

  private def description(
      layout: TableLayout = neverWritten,
      schema: Schema = simpleSchema,
      properties: Map[String, String] = Map.empty
  ) =
    TableDescription(
      "db.plain",
      layout,
      Decode.schema(schema),
      Decode.spec(PartitionSpec.unpartitioned, schema.findColumnName),
      Decode.order(SortOrder.unsorted, schema.findColumnName),
      properties
    )

  /** The table's panel as `describe` prints it. */
  private def described(description: TableDescription): List[String] =
    View.text(Panel(description.name, IcebergPanels.table(description)))

  extension (description: TableDescription) private def lines: List[String] = described(description)
  extension (layout: TableLayout) private def lines: List[String] = described(description(layout = layout))

  test("a table with nothing configured still renders every section") {
    assertEquals(
      description().lines,
      List(
        "db.plain",
        "",
        "TABLE",
        "  format version        2",
        "  location              file:/wh/db/plain",
        "  uuid                  3f1b0c8a-0000-0000-0000-000000000001",
        "  last updated          2026-09-07 12:00:00Z",
        "  partitioned by        unpartitioned",
        "  sorted by             unsorted",
        "  snapshots             0",
        "  refs                  none",
        "  last sequence number  0",
        "",
        "CURRENT SNAPSHOT",
        "none – the table has never been written to",
        "",
        "SCHEMA",
        "schema-id 0, last column id 2",
        "  ID  NAME  TYPE    NULLABILITY  DOC",
        "   1  id    long    required",
        "   2  name  string  optional",
        "",
        "PARTITION SPEC",
        "unpartitioned",
        "",
        "SORT ORDER",
        "unsorted",
        "",
        "PROPERTIES",
        "none set"
      )
    )
  }

  test("a snapshot renders its totals in Iceberg's own units") {
    val written = neverWritten.copy(
      snapshotCount = 2,
      refs = List("main"),
      current = Some(
        CurrentSnapshot(
          id = 8231847263847L,
          timestampMs = 1788782400000L,
          operation = "append",
          dataFiles = Some(5),
          deleteFiles = Some(2),
          records = Some(150000),
          positionDeletes = Some(1200),
          equalityDeletes = Some(0),
          sizeInBytes = Some(62914560) // 60 MiB
        )
      )
    )
    val rendered = description(layout = written).lines
    assertEquals(
      rendered.dropWhile(!_.startsWith("CURRENT SNAPSHOT")).takeWhile(_.nonEmpty),
      List(
        "CURRENT SNAPSHOT",
        "8231847263847",
        "  committed         2026-09-07 12:00:00Z",
        "  operation         append",
        "  data files        5",
        "  delete files      2",
        "  records           150 000",
        "  position deletes  1 200",
        "  equality deletes  0",
        "  total size        60.0 MiB"
      )
    )
  }

  test("next-row-id is shown for a table with row lineage, and only for one") {
    val v3 = neverWritten.copy(formatVersion = 3, nextRowId = Some(30001))
    assert(v3.lines.exists(_.matches("  next-row-id +30 001")), v3.lines.mkString("\n"))
    assert(!neverWritten.lines.exists(_.contains("next-row-id")), neverWritten.lines.mkString("\n"))
  }

  test("a total missing from the summary is left out rather than guessed") {
    val partial = neverWritten.copy(current =
      Some(
        CurrentSnapshot(1L, 1788782400000L, "append", dataFiles = Some(3), None, None, None, None, None)
      )
    )
    val rendered = partial.lines
    assert(rendered.exists(_.matches("  data files +3")), rendered.mkString("\n"))
    assert(!rendered.exists(_.contains("records")), rendered.mkString("\n"))
  }

  test("v3 column defaults get columns of their own, and only in a schema that has any") {
    val withDefault = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField
        .optional("region")
        .withId(2)
        .ofType(Types.StringType.get())
        .withInitialDefault(org.apache.iceberg.expressions.Literal.of("eu"))
        .withWriteDefault(org.apache.iceberg.expressions.Literal.of("us"))
        .build()
    )
    val rendered = description(schema = withDefault).lines
    assert(rendered.exists(_.contains("INITIAL DEFAULT  WRITE DEFAULT")), rendered.mkString("\n"))
    assert(rendered.exists(_.matches("   2  region +string +optional +eu +us")), rendered.mkString("\n"))
    assert(!description().lines.exists(_.contains("DEFAULT")))
  }

  test("a partition id once assigned is shown, and encryption keys only where there are any") {
    val partitioned = description(layout = neverWritten.copy(lastPartitionId = 1001)).lines
    assert(partitioned.contains("unpartitioned, last partition id 1001"), partitioned.mkString("\n"))
    val keyed = neverWritten.copy(encryptionKeys = List(EncryptionKeyRow("k1", Some("kek"))))
    assert(keyed.lines.exists(_.matches("  encryption keys +k1 \\(wrapped by kek\\)")), keyed.lines.mkString("\n"))
    assert(!neverWritten.lines.exists(_.contains("encryption")))
  }

  test("properties are sorted by key and aligned") {
    val rendered =
      description(properties = Map("write.target-file-size-bytes" -> "134217728", "gc.enabled" -> "true")).lines
    assertEquals(
      rendered.dropWhile(_ != "PROPERTIES").takeWhile(_.nonEmpty),
      List(
        "PROPERTIES",
        "  KEY                           VALUE",
        "  gc.enabled                    true",
        "  write.target-file-size-bytes  134217728"
      )
    )
  }

  test("identifier fields are listed when the schema has them") {
    val keyed = new Schema(
      java.util.List.of(
        Types.NestedField.required(1, "id", Types.LongType.get()),
        Types.NestedField.optional(2, "name", Types.StringType.get())
      ),
      java.util.Set.of(Integer.valueOf(1))
    )
    val rendered = description(schema = keyed).lines
    assert(rendered.contains("schema-id 0, last column id 2, identifier id"), rendered.mkString("\n"))
  }

  // -- describe against a real catalog ---------------------------------------

  warehouse.test("describe reads the spec, sort order and properties of a table") { fixture =>
    val described = Read.describe(fixture.catalog, Warehouse.configured)
    val rendered = described.lines

    assertEquals(described.name, "prod.events.clicks")
    assert(rendered.contains("      1000  event_ts_day  day        event_ts"), rendered.mkString("\n"))
    assert(rendered.contains("      1001  country       identity   country"), rendered.mkString("\n"))
    // Sort order shows the plain column name; the identity transform is not spelled out.
    assert(rendered.contains("  country   asc        nulls first"), rendered.mkString("\n"))
    assert(rendered.contains("  event_ts  desc       nulls last"), rendered.mkString("\n"))
    Warehouse.properties.foreach { (key, value) =>
      assert(described.properties.get(key).contains(value), s"$key missing from properties")
    }
  }

  warehouse.test("a description is data: two of one table are equal, and name no Iceberg type") { fixture =>
    val once = Read.describe(fixture.catalog, Warehouse.configured)
    // Iceberg's `Schema` has no `equals`: with it inside, these two were never equal.
    assertEquals(Read.describe(fixture.catalog, Warehouse.configured), once)
    assertEquals(once.sortOrder.text, "country asc nulls first, event_ts desc nulls last")
    assertEquals(once.spec.text, "day(event_ts), identity(country)")
  }

  warehouse.test("the layout comes from metadata.json, with the summary totals") { fixture =>
    val layout = Read.describe(fixture.catalog, Warehouse.configured).layout

    assertEquals(layout.formatVersion, 2)
    assertEquals(layout.refs, List(Warehouse.backfillBranch, "main", Warehouse.weeklyTag))
    // The fixture commits two appends, so there are two snapshots.
    assertEquals(layout.snapshotCount, 2)

    val current = layout.current.getOrElse(fail("expected a current snapshot"))
    assertEquals(current.operation, "append")
    assertEquals(current.dataFiles, Some(5L)) // 2 + 3 across the two commits
    assertEquals(current.deleteFiles, Some(0L))
    assertEquals(current.records, Some(90000L)) // (10k+20k) + (10k+20k+30k)
    assertEquals(current.positionDeletes, Some(0L))
    assertEquals(current.equalityDeletes, Some(0L))
    assertEquals(current.sizeInBytes, Some((4L + 8 + 4 + 8 + 12) * 1024 * 1024))
    assertEquals(layout.nextRowId, None, "a v2 table has no row lineage")
  }

  warehouse.test("a v3 table shows its row lineage, and its deletes beside the records") { fixture =>
    val layout = Read.describe(fixture.catalog, Warehouse.lineage).layout
    assertEquals(layout.formatVersion, 3)
    // Rows are numbered as data files are committed: 10 000 + 20 000, then 1. Deletes add none.
    assertEquals(layout.nextRowId, Some(30001L))

    val current = layout.current.getOrElse(fail("expected a current snapshot"))
    assertEquals(current.operation, "overwrite")
    assertEquals(current.dataFiles, Some(3L))
    assertEquals(current.deleteFiles, Some(3L)) // two deletion vectors and one equality-delete file
    // Every row ever written is still counted here; the deleted ones are in the next two lines.
    assertEquals(current.records, Some(30001L))
    assertEquals(current.positionDeletes, Some(6L)) // 5 + 1, both through deletion vectors
    assertEquals(current.equalityDeletes, Some(3L))
  }

  warehouse.test("a table that was never written to has no current snapshot") { fixture =>
    val layout = Read.describe(fixture.catalog, Warehouse.plain).layout
    assertEquals(layout.current, None)
    assertEquals(layout.snapshotCount, 0)
    assert(layout.location.endsWith("prod/events/impressions"), layout.location)
  }
