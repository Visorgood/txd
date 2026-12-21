// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Panels.{bars, gridOr, left, num, opt, right, single, text}
import io.github.visorgood.txd.Section.{Facts, Grid}

import java.util.Locale

/** The panels of Iceberg's metadata layer: a snapshot in full, manifests, what `metadata.json`
  * keeps of the table's past, and the table's storage against its metadata.
  *
  * The rules of [[IcebergPanels]] hold here too: Iceberg's vocabulary, and no judgement.
  */
object MetadataPanels:

  private def name(path: String): String = IcebergPanels.name(path)
  private def count(value: Option[Int]): Cell = value.fold(Cell.Dash)(n => num(n.toLong))

  private def partition(file: FileRow): Cell =
    if file.partitionValues.isEmpty then Cell.dim("unpartitioned")
    else Cell(file.partitionValues.map(value => s"${value.field}=${value.value}").mkString("/"), Tone.Accent)

  private def files(
      title: String,
      rows: Vector[FileRow],
      empty: String = "none",
      note: Option[String] = None
  ): Section =
    gridOr(empty)(
      title,
      Panels.shown(rows.size, note.getOrElse(rows.size.toString)),
      List(
        Column("FILE", shrink = Shrink.Middle),
        // Left out last of the optional: a section's files are mostly of one content.
        Column("CONTENT", optional = true),
        Column("PARTITION", shrink = Shrink.KeepStart, min = 24),
        right("RECORDS"),
        right("SIZE"),
        Column("DATA SEQ", Align.Right, optional = true),
        Column("FILE SEQ", Align.Right, optional = true)
      ),
      rows.sortBy(_.path).iterator.take(Panels.Shown).toList.map { file =>
        List(
          Cell(file.name, Tone.Path),
          IcebergPanels.content(file.content),
          partition(file),
          num(file.recordCount),
          Cell.bytes(file.fileSizeInBytes),
          opt(file.dataSequenceNumber),
          opt(file.fileSequenceNumber)
        )
      }
    )

  // ---------------------------------------------------------------- snapshot

  val SnapshotTabs: List[String] = List("Snapshot", "Changes", "Manifests")

  def snapshot(detail: SnapshotDetail): List[Tab] =
    val row = detail.row
    val facts = Facts(
      "SNAPSHOT",
      row.id.toString,
      List(
        Fact("parent", row.parentId.fold(Cell.dim("none: the first commit"))(id => Cell(id.toString))),
        Fact("sequence number", num(row.sequenceNumber)),
        Fact("committed", Cell(Render.at(row.timestampMs))),
        Fact("operation", IcebergPanels.operation(row.operation)),
        Fact("refs", if row.refs.isEmpty then Cell.dim("none") else Cell(row.refs.mkString(", "), Tone.Accent)),
        Fact("schema id", detail.schemaId.fold(Cell.Dash)(id => Cell(id.toString, Tone.Number))),
        Fact("manifest list", text(detail.manifestList.map(name), Tone.Path))
      ) ::: detail.keyId.map(id => Fact("key id", Cell(id, Tone.Warn))).toList
        ::: detail.firstRowId.map(id => Fact("first row id", num(id))).toList
        ::: detail.addedRows.map(rows => Fact("added rows", num(rows))).toList
    )
    val summary = gridOr("empty")(
      "SUMMARY",
      "every key the commit wrote",
      List(left("KEY"), Column("VALUE", shrink = Shrink.KeepStart)),
      detail.summary.map((key, value) => List(Cell(key, Tone.Name), Cell(value)))
    )
    val changes = List(
      files("ADDED DATA FILES", detail.addedData),
      files("REMOVED DATA FILES", detail.removedData),
      files("ADDED DELETE FILES", detail.addedDeletes),
      files("REMOVED DELETE FILES", detail.removedDeletes)
    )
    SnapshotTabs.zip(List(List(facts, summary), changes, List(manifestGrid(detail.manifests)))).map(Tab(_, _))

  // ---------------------------------------------------------------- manifests

  private def manifestGrid(manifests: Vector[ManifestRow]): Section =
    val largest = manifests.map(_.length).maxOption.getOrElse(0L)
    gridOr("none")(
      "MANIFESTS",
      s"${manifests.size}, as the manifest list orders them",
      List(
        Column("MANIFEST", shrink = Shrink.Middle),
        left("CONTENT"),
        // In a narrow pane these go first, from the right: what is added, kept and deleted stays.
        Column("SPEC", Align.Right, optional = true),
        Column("SEQ", Align.Right, optional = true),
        right("SIZE"),
        bars,
        right("ADDED"),
        right("EXISTING"),
        right("DELETED"),
        Column("LIVE ROWS", Align.Right, optional = true)
      ),
      manifests.toList.map { manifest =>
        val live = for
          added <- manifest.addedRows
          existing <- manifest.existingRows
        yield added + existing
        List(
          Cell(manifest.name, Tone.Path),
          Cell(manifest.content.label, if manifest.isDelete then Tone.Bad else Tone.Plain),
          Cell(manifest.specId.toString, Tone.Number),
          num(manifest.sequenceNumber),
          Cell.bytes(manifest.length),
          Cell.bar(manifest.length, largest),
          count(manifest.addedFiles),
          count(manifest.existingFiles),
          count(manifest.deletedFiles),
          opt(live)
        )
      }
    )

  def manifests(list: Option[ManifestList]): List[Tab] = list match
    case None => single(Section.text(Cell.dim("no snapshot: the table has never been written to")))
    case Some(list) =>
      val (deletes, data) = list.manifests.partition(_.isDelete)
      val sizes = list.manifests.map(_.length)
      val liveFiles = list.manifests.flatMap(m => m.addedFiles.toList ::: m.existingFiles.toList).map(_.toLong).sum
      val facts = Facts(
        "MANIFEST LIST",
        s"snapshot ${list.snapshotId}",
        List(
          Fact("file", text(list.location.map(name), Tone.Path)),
          Fact("data manifests", num(data.size.toLong)),
          Fact("delete manifests", num(deletes.size.toLong)),
          Fact("total size", Cell.bytes(sizes.sum)),
          Fact("smallest", sizes.minOption.fold(Cell.Dash)(Cell.bytes)),
          Fact("largest", sizes.maxOption.fold(Cell.Dash)(Cell.bytes)),
          Fact("live files", num(liveFiles))
        ) ::: list.manifests.groupBy(_.specId).toList.sortBy(_._1).map { (spec, under) =>
          Fact(s"spec $spec", Cell(s"${under.size} manifests"))
        }
      )
      single(facts, manifestGrid(list.manifests))

  val ManifestTabs: List[String] = List("Manifest", "Entries")

  def manifest(row: ManifestRow, entries: List[Section]): List[Tab] =
    val facts = Facts(
      "MANIFEST",
      row.content.label,
      List(
        Fact("name", Cell(row.name, Tone.Path)),
        Fact("partition spec", Cell(row.specId.toString, Tone.Number)),
        Fact("size", Cell.bytes(row.length)),
        Fact("sequence number", num(row.sequenceNumber)),
        Fact("min sequence number", num(row.minSequenceNumber)),
        Fact("added by snapshot", row.addedSnapshotId.fold(Cell.Dash)(id => Cell(id.toString))),
        Fact(
          "files",
          count(row.addedFiles),
          Cell.dim(" added  "),
          count(row.existingFiles),
          Cell.dim(" existing  "),
          count(row.deletedFiles),
          Cell.dim(" deleted")
        ),
        Fact(
          "rows",
          opt(row.addedRows),
          Cell.dim(" added  "),
          opt(row.existingRows),
          Cell.dim(" existing  "),
          opt(row.deletedRows),
          Cell.dim(" deleted")
        )
      ) ::: row.firstRowId.map(id => Fact("first row id", num(id))).toList
        ::: (if row.encrypted then List(Fact("key metadata", Cell("set: encrypted", Tone.Warn))) else Nil)
    )
    val partitions = gridOr("unpartitioned")(
      "PARTITIONS",
      "each field's range across the manifest's files: what pruning reads",
      List(
        left("FIELD"),
        left("TRANSFORM"),
        left("SOURCE"),
        left("NULLS"),
        left("NAN"),
        Column("LOWER", shrink = Shrink.KeepStart),
        Column("UPPER", shrink = Shrink.KeepStart)
      ),
      row.partitions.map { summary =>
        List(
          Cell(summary.field, Tone.Name),
          Cell(summary.transform, Tone.Type),
          Cell(summary.source),
          if summary.containsNull then Cell("yes") else Cell.dim("no"),
          summary.containsNaN.fold(Cell.Dash)(nan => if nan then Cell("yes") else Cell.dim("no")),
          text(summary.lower),
          text(summary.upper)
        )
      }
    )
    ManifestTabs.zip(List(List(facts, partitions), entries)).map(Tab(_, _))

  /** Every entry, tombstones included: what the snapshot that wrote the manifest did to each file. */
  def entries(rows: Vector[ManifestEntryRow]): List[Section] =
    import ManifestEntryRow.Status
    val counts = rows
      .groupBy(_.status.label)
      .toList
      .sortBy(_._1)
      .map((status, in) => s"${Render.count(in.size.toLong)} $status")
      .mkString(", ")
    def status(value: Status) = value match
      case Status.Added => Cell(value.label, Tone.Good)
      case Status.Deleted => Cell(value.label, Tone.Bad)
      case _ => Cell(value.label)
    List(
      gridOr("empty")(
        "ENTRIES",
        Panels.shown(rows.size, counts),
        List(
          left("STATUS"),
          Column("FILE", shrink = Shrink.Middle, min = 24),
          Column("CONTENT", optional = true),
          Column("PARTITION", shrink = Shrink.KeepStart),
          right("RECORDS"),
          right("SIZE"),
          Column("SNAPSHOT", optional = true),
          Column("DATA SEQ", Align.Right, optional = true),
          Column("FILE SEQ", Align.Right, optional = true)
        ),
        rows.iterator.take(Panels.Shown).toList.map { entry =>
          List(
            status(entry.status),
            Cell(entry.name, if entry.status == Status.Deleted then Tone.Dim else Tone.Path),
            IcebergPanels.content(entry.content),
            entry.file.fold(Cell.Dash)(partition),
            opt(entry.records),
            entry.size.fold(Cell.Dash)(Cell.bytes),
            entry.snapshotId.fold(Cell.Dash)(id => Cell.dim(id.toString)),
            opt(entry.dataSequenceNumber),
            opt(entry.fileSequenceNumber)
          )
        }
      )
    )

  // ---------------------------------------------------------------- metadata.json

  val MetadataTabs: List[String] = List("Log", "Schemas", "Specs", "Statistics")

  private def move(kind: SnapshotLogRow.Move): Cell = kind match
    case SnapshotLogRow.Move.Commit => Cell(kind.label)
    case SnapshotLogRow.Move.Rollback | SnapshotLogRow.Move.Jump => Cell(kind.label, Tone.Warn)
    case _ => Cell.dim(kind.label)

  def metadata(history: MetadataHistory): List[Tab] =
    val current = Facts(
      "METADATA FILE",
      "",
      List(
        history.newerMetadata match
          case None => Fact("current", Cell(name(history.metadataFile), Tone.Path))
          case Some(newer) =>
            Fact(
              "opened",
              Cell(name(history.metadataFile), Tone.Path),
              Cell(s"  as named – ${name(newer)} is newer", Tone.Warn)
            )
        ,
        Fact("written", Cell(Render.at(history.lastUpdatedMs))),
        Fact("earlier files kept", num(history.previousFiles.size.toLong))
      )
    )
    val files = Grid(
      "METADATA LOG",
      "newest first",
      List(left("WRITTEN"), Column("FILE", shrink = Shrink.Middle)),
      (MetadataLogRow(history.lastUpdatedMs, history.metadataFile) :: history.previousFiles.reverse).map { entry =>
        List(Cell(Render.at(entry.timestampMs)), Cell(name(entry.file), Tone.Path))
      }
    )
    val moves = gridOr("empty: no snapshot has been current")(
      "SNAPSHOT LOG",
      "main's snapshot, each time it moved, newest first",
      List(left("WHEN"), left("SNAPSHOT"), left("MOVE")),
      history.snapshotLog.reverse.map(entry =>
        List(Cell(Render.at(entry.timestampMs)), Cell(entry.snapshotId.toString), move(entry.move))
      )
    )
    val schemas = Grid(
      "SCHEMAS",
      "newest first, with what changed from the one before",
      List(right("ID"), left(""), right("FIELDS"), Column("CHANGE", shrink = Shrink.KeepStart)),
      history.schemas.reverse.flatMap { schema =>
        val changes = if schema.changes.isEmpty then List(Cell.dim("the first schema")) else schema.changes.map(Cell(_))
        changes.zipWithIndex.map { (change, i) =>
          if i == 0 then
            List(
              Cell(schema.schemaId.toString, Tone.Number),
              if schema.isCurrent then Cell("current", Tone.Accent) else Cell(""),
              num(schema.fieldCount.toLong),
              change
            )
          else List(Cell(""), Cell(""), Cell(""), change)
        }
      }
    )
    def versions(title: String, rows: List[VersionRow], marker: String, none: String) = Grid(
      title,
      "",
      List(right("ID"), left(""), Column("FIELDS", shrink = Shrink.KeepStart)),
      rows.reverse.map(row =>
        List(
          Cell(row.id.toString, Tone.Number),
          if row.isDefault then Cell(marker, Tone.Accent) else Cell(""),
          row.fields.fold(Cell.dim(none))(Cell(_))
        )
      )
    )
    def forSnapshot(snapshotId: Long) =
      if history.currentSnapshotId.contains(snapshotId) then Cell("current", Tone.Accent) else Cell.dim("not current")
    val statistics = gridOr("none: no engine has computed any")(
      "STATISTICS FILES",
      "Puffin, one per snapshot",
      List(
        left("SNAPSHOT"),
        left(""),
        Column("FILE", shrink = Shrink.Middle),
        right("SIZE"),
        Column("BLOBS", shrink = Shrink.KeepStart)
      ),
      history.statistics.map { file =>
        List(
          Cell(file.snapshotId.toString),
          forSnapshot(file.snapshotId),
          Cell(name(file.path), Tone.Path),
          Cell.bytes(file.size),
          Cell(file.blobs.map(blob => s"${blob.kind}(${blob.fields.mkString(", ")})").mkString("; "))
        )
      }
    )
    val partitionStatistics = gridOr("none")(
      "PARTITION STATISTICS FILES",
      "",
      List(left("SNAPSHOT"), left(""), Column("FILE", shrink = Shrink.Middle), right("SIZE")),
      history.partitionStatistics.map { file =>
        List(
          Cell(file.snapshotId.toString),
          forSnapshot(file.snapshotId),
          Cell(name(file.path), Tone.Path),
          Cell.bytes(file.size)
        )
      }
    )
    MetadataTabs
      .zip(
        List(
          List(current, files, moves),
          List(schemas),
          List(
            versions("PARTITION SPECS", history.specs, "default", "unpartitioned"),
            versions("SORT ORDERS", history.sortOrders, "default", "unsorted")
          ),
          List(statistics, partitionStatistics)
        )
      )
      .map(Tab(_, _))

  /** A statistics file: what the metadata says of it, then the tabs of its format. */
  def statisticsFile(history: MetadataHistory, path: String, formatTabs: List[Tab]): List[Tab] =
    history.statisticsFiles.find(_.path == path) match
      case None => single(Section.text(Cell("no longer named by the table's metadata", Tone.Warn)))
      case Some(file) =>
        val puffin = history.statistics.find(_.path == path)
        val facts = Facts(
          "FILE",
          file.kind.label,
          List(
            Fact("name", Cell(name(file.path), Tone.Path)),
            Fact("format", Cell(file.format)),
            Fact(
              "for snapshot",
              Cell(file.snapshotId.toString),
              if history.currentSnapshotId.contains(file.snapshotId) then Cell("  current", Tone.Accent)
              else Cell.dim("  not current")
            ),
            Fact("size", Cell.bytes(file.size))
          ) ::: puffin.toList.flatMap { stats =>
            List(
              Fact("footer", Cell.bytes(stats.footerSize)),
              Fact(
                "blobs",
                Cell(stats.blobs.map(blob => s"${blob.kind}(${blob.fields.mkString(", ")})").mkString("; "))
              )
            )
          }
        )
        Tab("File", List(facts)) :: formatTabs

  // ---------------------------------------------------------------- storage

  val StorageTabs: List[String] = List("Summary", "Orphans", "Missing", "Other")

  def storage(report: StorageReport): List[Tab] =
    val root = StorageLocation(report.location).path.stripSuffix("/") + "/"
    def relative(path: String) = StorageLocation(path).path.stripPrefix(root)
    // Under the location, by directory and name: orphans have no partition to say where they are.
    def directory(path: String) =
      val dir = relative(path).split('/').init.mkString("/")
      if dir.isEmpty then Cell.dim("(the location itself)") else Cell(dir)
    def bytes(files: Vector[StoredFile]) = files.map(_.size).sum
    def modified(file: StoredFile) = file.modifiedMs.fold(Cell.Dash)(ms => Cell(Render.at(ms)))
    val threshold = Render.duration(report.olderThanMs)
    val summary = Facts(
      "STORAGE",
      report.location,
      List(
        Fact("listed", num(report.listed.toLong), Cell.dim("  "), Cell.bytes(report.listedBytes)),
        Fact("named by metadata", num(report.referenced.toLong), Cell.dim("  "), Cell.bytes(report.referencedBytes))
      ) ::: report.newerMetadata.toList.map(newer =>
        Fact("named by", Cell(s"the version opened, and the newer ${name(newer)}", Tone.Warn))
      ) ::: List(
        Fact(
          "orphans",
          Cell(Render.count(report.orphans.size.toLong), if report.orphans.isEmpty then Tone.Number else Tone.Warn),
          Cell.dim("  "),
          Cell.bytes(bytes(report.orphans)),
          Cell.dim(s"  named by nothing, older than $threshold")
        ),
        Fact(
          "younger",
          num(report.recent.size.toLong),
          Cell.dim(s"  named by nothing yet: a commit may still be writing them")
        ),
        Fact(
          "missing",
          Cell(Render.count(report.missing.size.toLong), if report.missing.isEmpty then Tone.Number else Tone.Bad),
          Cell.dim("  named by metadata, not in storage")
        ),
        Fact("outside", num(report.outside.size.toLong), Cell.dim("  named under another prefix: not checked")),
        Fact("other spelling", num(report.mismatched.size.toLong), Cell.dim("  one path, another scheme or authority")),
        Fact("checked", Cell(Render.at(report.checkedAtMs)))
      )
    )
    val byDirectory =
      report.orphans.groupBy(file => relative(file.path).split('/').init.mkString("/")).toList.sortBy(_._1)
    val largest = byDirectory.map((_, files) => bytes(files)).maxOption.getOrElse(0L)
    val directories = gridOr("none")(
      "ORPHANS BY DIRECTORY",
      Panels.shown(byDirectory.size, ""),
      List(
        Column("DIRECTORY", shrink = Shrink.KeepEnd),
        right("FILES"),
        right("SIZE"),
        bars,
        left("OLDEST"),
        left("NEWEST")
      ),
      byDirectory.take(Panels.Shown).map { (directory, files) =>
        val times = files.flatMap(_.modifiedMs)
        List(
          if directory.isEmpty then Cell.dim("(the location itself)") else Cell(directory, Tone.Path),
          num(files.size.toLong),
          Cell.bytes(bytes(files)),
          Cell.bar(bytes(files), largest),
          times.minOption.fold(Cell.Dash)(ms => Cell(Render.at(ms))),
          times.maxOption.fold(Cell.Dash)(ms => Cell(Render.at(ms)))
        )
      }
    )
    def stored(title: String, note: String, files: Vector[StoredFile]) = gridOr("none")(
      title,
      Panels.shown(files.size, note),
      List(
        Column("DIRECTORY", shrink = Shrink.KeepEnd),
        Column("FILE", shrink = Shrink.Middle),
        right("SIZE"),
        left("MODIFIED")
      ),
      files.iterator
        .take(Panels.Shown)
        .toList
        .map(file =>
          List(directory(file.path), Cell(name(file.path), Tone.Path), Cell.bytes(file.size), modified(file))
        )
    )
    val missing = gridOr("none")(
      "MISSING",
      Panels.shown(report.missing.size, "named by the metadata, not in storage"),
      List(left("NAMED AS"), Column("DIRECTORY", shrink = Shrink.KeepEnd), Column("FILE", shrink = Shrink.Middle)),
      report.missing.iterator
        .take(Panels.Shown)
        .toList
        .map(file => List(Cell(file.kind.label, Tone.Bad), directory(file.path), Cell(name(file.path), Tone.Path)))
    )
    val outside = gridOr("none")(
      "OUTSIDE THE LOCATION",
      Panels.shown(report.outside.size, "named under another prefix, which this listing does not cover"),
      List(left("NAMED AS"), Column("PATH", shrink = Shrink.KeepEnd)),
      report.outside.iterator
        .take(Panels.Shown)
        .toList
        .map(file => List(Cell(file.kind.label), Cell(file.path, Tone.Path)))
    )
    val mismatched = gridOr("none")(
      "OTHER SPELLING",
      Panels.shown(report.mismatched.size, "the same path under another scheme or authority"),
      List(Column("LISTED AS", shrink = Shrink.KeepEnd), Column("NAMED AS", shrink = Shrink.KeepEnd)),
      report.mismatched.iterator
        .take(Panels.Shown)
        .toList
        .map((listed, named) => List(Cell(listed.path, Tone.Path), Cell(named.path, Tone.Path)))
    )
    StorageTabs
      .zip(
        List(
          List(summary, directories),
          List(stored("ORPHANS", s"older than $threshold", report.orphans)),
          List(missing),
          List(
            stored(s"YOUNGER THAN ${threshold.toUpperCase(Locale.ROOT)}", "named by nothing yet", report.recent),
            outside,
            mismatched
          )
        )
      )
      .map(Tab(_, _))
