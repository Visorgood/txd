// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.{Panel, View}
import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path

/** Tests `MetadataReads.snapshots` and the history panel `snapshots` prints – R4. */
class SnapshotsSuite extends munit.FunSuite:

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

  private def row(
      id: Long,
      parentId: Option[Long] = None,
      addedFiles: Option[Long] = None,
      removedFiles: Option[Long] = None,
      deletes: DeleteChanges = DeleteChanges.none,
      engine: Option[String] = None,
      refs: List[String] = Nil
  ) = SnapshotRow(
    id = id,
    parentId = parentId,
    sequenceNumber = 1,
    timestampMs = 1788782400000L, // 2026-09-07 12:00:00Z
    operation = "append",
    addedFiles = addedFiles,
    removedFiles = removedFiles,
    addedRecords = None,
    removedRecords = None,
    deletes = deletes,
    engine = engine,
    refs = refs
  )

  // -- rendering -------------------------------------------------------------

  /** The history as `snapshots` prints it. */
  extension (rows: List[SnapshotRow])
    private def lines: List[String] = View.text(Panel("", IcebergPanels.history(rows)))

  test("an empty history says so rather than printing a bare header") {
    assertEquals(
      List.empty[SnapshotRow].lines,
      List("SNAPSHOTS", "none – the table has never been written to")
    )
  }

  test("a commit that only adds shows one signed delta") {
    val rendered = List(row(id = 7, addedFiles = Some(3))).lines
    assert(rendered.last.contains(" +3 "), rendered.mkString("\n"))
  }

  test("a commit that replaces shows both directions") {
    val rendered = List(row(id = 7, addedFiles = Some(8), removedFiles = Some(8))).lines
    assert(rendered.last.contains("+8 -8"), rendered.mkString("\n"))
  }

  test("anything absent renders as a dash rather than an empty cell") {
    val rendered = List(row(id = 7)).lines
    // No parent, no data-file, record, delete-file or delete delta, no engine – six dashes.
    assertEquals(rendered.last.count(_ == '–'), 6, rendered.mkString("\n"))
  }

  private def added(value: Long) = Change(Some(value), None)

  test("a deletion vector is tagged dv, and the rows it deletes pos") {
    val dv = DeleteChanges.none.copy(deletionVectors = added(1), positionDeletes = added(5))
    val rendered = List(row(id = 7, deletes = dv)).lines
    assert(rendered.last.contains("+1 dv"), rendered.mkString("\n"))
    assert(rendered.last.contains("+5 pos"), rendered.mkString("\n"))
  }

  test("kinds sit side by side and are never summed") {
    val mixed = DeleteChanges.none.copy(
      deletionVectors = added(1),
      equalityDeleteFiles = added(1),
      positionDeletes = added(1),
      equalityDeletes = added(3)
    )
    val rendered = List(row(id = 7, deletes = mixed)).lines
    assert(rendered.last.contains("+1 dv, +1 eq"), rendered.mkString("\n"))
    assert(rendered.last.contains("+1 pos, +3 eq keys"), rendered.mkString("\n"))
  }

  test("a writer that only counts delete files in total still gets that count shown") {
    val untagged = DeleteChanges.none.copy(deleteFiles = Change(Some(2), Some(1)))
    val rendered = List(row(id = 7, deletes = untagged)).lines
    assert(rendered.last.contains(" +2 -1 "), rendered.mkString("\n"))
  }

  test("refs are listed against the snapshot they point at") {
    val rendered = List(row(id = 7, refs = List("main", "nightly"))).lines
    assert(rendered.last.contains("append     main, nightly"), rendered.mkString("\n"))
  }

  // -- against a real catalog ------------------------------------------------

  warehouse.test("history is newest first and links each commit to its parent") { fixture =>
    val rows = Read.snapshots(fixture.catalog, Warehouse.configured)

    assertEquals(rows.size, 2)
    val List(newest, oldest) = rows: @unchecked
    assert(newest.timestampMs >= oldest.timestampMs)
    assertEquals(newest.parentId, Some(oldest.id))
    assertEquals(oldest.parentId, None)
  }

  warehouse.test("per-commit deltas are the commit's own, not the running total") { fixture =>
    val List(newest, oldest) = Read.snapshots(fixture.catalog, Warehouse.configured): @unchecked
    // The fixture appends 2 files then 3. The totals would be 2 and 5.
    assertEquals(oldest.addedFiles, Some(2L))
    assertEquals(newest.addedFiles, Some(3L))
    assertEquals(newest.operation, "append")
  }

  warehouse.test("each ref lands on the snapshot it points at, not on the newest") { fixture =>
    val List(newest, oldest) = Read.snapshots(fixture.catalog, Warehouse.configured): @unchecked
    // main followed the second commit; the branch and the tag were pinned to the first.
    assertEquals(newest.refs, List("main"))
    assertEquals(oldest.refs, List(Warehouse.backfillBranch, Warehouse.weeklyTag))
  }

  warehouse.test("a delete under merge-on-read shows what it deleted, not a blank row") { fixture =>
    val List(update, delete, append) = Read.snapshots(fixture.catalog, Warehouse.lineage): @unchecked

    assertEquals(append.operation, "append")
    assertEquals(append.deletes, DeleteChanges.none)

    // The commit that adds no data file: before, its row read as if nothing had happened.
    assertEquals(delete.operation, "delete")
    assertEquals(delete.addedFiles, None)
    assertEquals(delete.deletes.deletionVectors, added(1))
    assertEquals(delete.deletes.positionDeleteFiles, Change.none) // a DV is not counted twice
    assertEquals(delete.deletes.positionDeletes, added(5))

    assertEquals(update.operation, "overwrite")
    assertEquals(update.addedFiles, Some(1L))
    assertEquals(update.deletes.deleteFiles, added(2))
    assertEquals(update.deletes.equalityDeletes, added(3))

    val rendered = List(update, delete, append).lines
    val rows = rendered.drop(3) // under the heading, what it shows and the column header
    assert(rows(0).contains("+1 dv, +1 eq"), rendered.mkString("\n"))
    assert(rows(0).contains("+1 pos, +3 eq keys"), rendered.mkString("\n"))
    assert(rows(1).contains("+1 dv"), rendered.mkString("\n"))
    assert(rows(1).contains("+5 pos"), rendered.mkString("\n"))
  }

  warehouse.test("a table that was never written to has no snapshots") { fixture =>
    assertEquals(Read.snapshots(fixture.catalog, Warehouse.plain), Nil)
  }
