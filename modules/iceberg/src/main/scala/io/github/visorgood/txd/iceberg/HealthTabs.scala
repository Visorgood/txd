// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import io.github.visorgood.txd.Panels.{left, num, right}
import io.github.visorgood.txd.Section.{Facts, Grid}
import io.github.visorgood.txd.iceberg.HealthChecks.{Topic, count, percent}

/** An Iceberg table's health (R17), a topic to a tab: Summary, the index; then Metadata, Data,
  * Partitioning, Sorting, Deletes and History – in the order an engineer looks – each with its
  * checks first, then its facts and bars. The topics name the tabs and order them.
  *
  * Every tab is laid out alike: a section's title on a line of its own and what it shows under
  * it; a fact to a line, several values one under another; a finding as a block of labelled rows.
  * What `metadata.json` and the manifest list say shows at once; what counts files waits for the
  * planning pass, which the partitions share.
  */
object HealthTabs:

  val Names: List[String] = "Summary" :: Topic.values.toList.map(_.toString)

  def tabs(
      table: String,
      facts: Option[Loadable[HealthFacts]],
      index: Option[Loadable[PartitionIndex]],
      storage: Option[Loadable[StorageReport]] = None
  ): List[Tab] =
    facts match
      case Some(Loadable.Loaded(read)) =>
        val counted = index.collect { case Loadable.Loaded(found) => found }
        val metadata = HealthChecks.metadata(read, table)
        // The planning pass failing fails the checks that wait for it, and no others.
        val layout = index match
          case Some(Loadable.Loaded(found)) => Some(HealthChecks.layout(read, found, table))
          case Some(Loadable.Failed(failure)) => Some(HealthChecks.layoutFailed(failure))
          case _ => None
        def about(topic: Topic) =
          (layout.toList.flatten ::: metadata).filter(result => HealthChecks.topic(result.check) == topic)
        def waiting(checks: List[Section])(sections: PartitionIndex => List[Section]) =
          counted.fold(if layout.isDefined then checks else Panels.pending(index))(found => checks ::: sections(found))
        Tab(
          "Summary",
          overview(read, counted, storage) :: modes(read) :: layout.fold(Panels.pending(index))(found =>
            HealthPanels.index(found ::: metadata, check => HealthChecks.topic(check).toString)
          )
        ) :: Topic.values.toList.map { topic =>
          val checks = HealthPanels.details(about(topic))
          Tab(
            topic.toString,
            topic match
              case Topic.Metadata => checks ::: files(read)
              case Topic.Data => waiting(checks)(sizes(read, _))
              case Topic.Partitioning => waiting(checks)(found => specs(read, found) ::: partitions(found))
              case Topic.Sorting => waiting(checks)(sorting(read, _))
              case Topic.Deletes => waiting(checks)(deletes(read, _))
              case Topic.History => checks ::: history(read)
          )
        }
      case pending => Names.map(Tab(_, Panels.pending(pending)))

  /** A fact of several values, one under another: the label on the first line only. */
  private def stacked(label: String, values: List[String]): List[Fact] =
    values.zipWithIndex.map((value, i) => Fact(if i == 0 then label else "", Cell(value)))

  /** A column of words, which gives up its end before a number gives up anything. */
  private def prose(header: String): Column = Column(header, shrink = Shrink.KeepStart)

  private def plural(n: Long, one: String, many: String): String = s"${count(n)} ${if n == 1 then one else many}"

  /** A threshold's value, then its key and where it came from, dim. */
  private def declared[A](value: String, of: Declared[A]): List[Cell] =
    List(Cell(value), Cell.dim(s"  ${of.key} · ${of.source.label}"))

  // ---------------------------------------------------------------- Summary

  /** What the findings are weighed against, which the table's Overview does not show: how much
    * data there is, in how many partitions, and how it is written.
    */
  private def overview(
      facts: HealthFacts,
      index: Option[PartitionIndex],
      storage: Option[Loadable[StorageReport]]
  ): Section =
    val current = facts.description.layout.current
    val counted = index.flatMap(_.layout)
    val data = List(
      counted.map(_.dataBytes).orElse(current.flatMap(_.sizeInBytes)).map(Render.bytes),
      counted.map(_.dataFiles).orElse(current.flatMap(_.dataFiles)).map(n => plural(n, "data file", "data files")),
      index.map(found => plural(found.partitions.count(_.dataFiles > 0).toLong, "partition", "partitions"))
    ).flatten
    val history = facts.history
    val commits = history.recent.map(_.count).sum
    Facts(
      "TABLE",
      current.fold("no snapshot yet")(snapshot =>
        s"at snapshot ${snapshot.id.toString}, committed ${Render.span(facts.nowMs - snapshot.timestampMs)} ago"
      ),
      List(Fact("data", Cell(if data.isEmpty then "none" else data.mkString(", ")))) :::
        index.filter(_.dangling > 0).toList.map { found =>
          Fact(
            "deletes",
            Cell(
              s"${plural(found.dangling.toLong, "delete file applies", "delete files apply")} to no live data file",
              Tone.Warn
            ),
            Cell.dim("  see Deletes")
          )
        } ::: List(storage match
          case Some(Loadable.Loaded(report)) if report.missing.nonEmpty =>
            Fact(
              "storage",
              Cell(s"${plural(report.missing.size.toLong, "file", "files")} named but not in storage", Tone.Bad),
              Cell.dim("  see storage")
            )
          case Some(Loadable.Loaded(_)) => Fact("storage", Cell("every file named is there"))
          case _ => Fact("storage", Cell.dim("not listed yet: open storage to compare it with the metadata"))) :::
        stacked(
          "writes",
          history.recent.headOption.toList.map(most =>
            s"${plural(commits.toLong, "commit", "commits")} in the week to the last, " +
              s"${count(most.count.toLong)} of them ${most.label}"
          ) :::
            List(
              history.lastReplaceMs.fold("no replace kept")(ms => s"last replace ${Render.span(facts.nowMs - ms)} ago")
            )
        )
    )

  /** How the table declares row-level changes are to be written: merge-on-read or copy-on-write. */
  private def modes(facts: HealthFacts): Section =
    val t = facts.thresholds
    if facts.description.layout.formatVersion < 2 then
      Section.titled("WRITE MODES", "none: format v1 has no row-level deletes")
    else
      Facts(
        "WRITE MODES",
        "how deletes, updates and merges are to be written, as the table declares them",
        List("delete mode" -> t.deleteMode, "update mode" -> t.updateMode, "merge mode" -> t.mergeMode).map(
          (label, mode) => Fact(label, Cell(mode.value), Cell.dim(s"  ${mode.source.label}"))
        )
      )

  // ---------------------------------------------------------------- Data

  private def sizes(facts: HealthFacts, index: PartitionIndex): List[Section] =
    val t = facts.thresholds
    index.layout.filter(_.dataFiles > 0).toList.flatMap { layout =>
      List(
        target(t, layout.sizes),
        HealthPanels.bars(
          "SIZES",
          if layout.sketch.bars.alike then
            s"the ${plural(layout.dataFiles, "data file", "data files")}, each within a tenth of their median"
          else
            s"the ${plural(layout.dataFiles, "data file", "data files")}, in equal steps " +
              "from the 1st percentile to the 99th"
          ,
          layout.sketch.bars,
          Render.bytes,
          ("FILES", "BYTES"),
          Cell.bytes,
          marks(t)
        )
      )
    }

  /** The table's thresholds that fall in a range. */
  private def marks(t: HealthThresholds)(range: (Long, Long)): String =
    val (from, until) = range
    List(
      t.openFileCost.value -> "open-file-cost",
      t.minFileSize -> s"${percent(t.minRatio)} %",
      t.target.value -> "target",
      t.maxFileSize -> s"${percent(t.maxRatio)} %"
    ).collect { case (value, label) if value >= from && value < until => s"◂ $label" }.mkString(" ")

  /** The files against the table's own thresholds: four bands, counted exactly. */
  private def target(t: HealthThresholds, sizes: SizeBands): Section =
    def meaning(range: (Long, Option[Long])): String = range match
      case (_, Some(until)) if until <= t.openFileCost.value => s"under ${t.openFileCost.key}"
      case (_, Some(until)) if until <= t.minFileSize => s"under ${percent(t.minRatio)} % of the target"
      case (from, _) if from >= t.maxFileSize => s"over ${percent(t.maxRatio)} % of the target"
      case _ => "the range rewrite_data_files leaves alone"
    Grid(
      "AGAINST THE TARGET",
      s"${t.target.key}, ${Threshold(Render.bytes(t.target.value), t.target.source).label}",
      List(left(""), prose(""), right("FILES"), right(""), right("BYTES"), right("")),
      sizes.ranges.zipWithIndex.toList.map { case (range @ (from, until), i) =>
        List(
          Cell(HealthPanels.rangeLabel(from, until)),
          Cell.dim(meaning(range)),
          Cell.number(sizes.files(i)),
          Panels.share(sizes.files(i), sizes.totalFiles),
          Cell.bytes(sizes.bytes(i)),
          Panels.share(sizes.bytes(i), sizes.totalBytes)
        )
      }
    )

  // ---------------------------------------------------------------- Sorting

  /** A row's files and bytes, with their shares of all the data files. */
  private def shares(layout: FileLayout)(files: Long, bytes: Long): List[Cell] =
    List(num(files), Panels.share(files, layout.dataFiles), Cell.bytes(bytes), Panels.share(bytes, layout.dataBytes))

  private def sorting(facts: HealthFacts, index: PartitionIndex): List[Section] =
    val order = facts.description.sortOrder
    index.layout.filter(_.dataFiles > 0).toList.map { layout =>
      Grid(
        "SORT ORDERS",
        "the data files by the sort order they were written in; the table's is " +
          (if order.isUnsorted then s"${order.id.toString}, unsorted" else s"${order.id.toString}, ${order.text}"),
        List(left("SORT_ORDER_ID"), right("FILES"), right(""), right("BYTES"), right("")),
        layout.sortOrders.toList.sortBy(-_._2._1).map { case (id, (files, bytes)) =>
          Cell(id.fold("none recorded")(_.toString), if id.contains(order.id) then Tone.Good else Tone.Plain) ::
            shares(layout)(files, bytes)
        }
      )
    }

  // ---------------------------------------------------------------- Partitioning

  private def specs(facts: HealthFacts, index: PartitionIndex): List[Section] =
    val spec = facts.description.spec
    index.layout.filter(_.dataFiles > 0).toList.map { layout =>
      Grid(
        "SPECS",
        s"the data files by the spec they were written under; the table's is ${spec.id.toString}",
        List(left("SPEC_ID"), prose("FIELDS"), right("FILES"), right(""), right("BYTES"), right("")),
        layout.specs.toList.sortBy(_._1).map { case (id, (files, bytes)) =>
          List(
            Cell(id.toString, if id == spec.id then Tone.Good else Tone.Plain),
            Cell(index.specs.get(id).filter(_.nonEmpty).getOrElse("unpartitioned"))
          ) ::: shares(layout)(files, bytes)
        }
      )
    }

  private def partitions(index: PartitionIndex): List[Section] =
    val live = index.partitions.filter(_.dataFiles > 0).toList
    if live.isEmpty then List(Section.titled("PARTITIONS", "no data files"))
    else if live.forall(_.key.isUnpartitioned) then List(Section.titled("PARTITIONS", "unpartitioned: one partition"))
    else
      val files = live.map(_.dataFiles.toLong).sorted
      val bytes = live.map(_.dataSizeInBytes).sorted
      def at(values: List[Long], q: Int) = Bars.percentile(values.toVector, q)
      val specs = live.map(_.key.specId).distinct.size.toLong
      val filesBars = Bars.of(live.map(p => (p.dataFiles.toLong, p.dataSizeInBytes)))
      val bytesBars = Bars.of(live.map(p => (p.dataSizeInBytes, p.dataFiles.toLong)), Bars.Binary)
      // Partitions all alike are one bar, and the note says what they hold.
      def alike(bars: Bars, otherwise: String)(label: Long => String, of: Long => String): String =
        bars.span.fold(otherwise) { (least, greatest) =>
          val all = if live.size == 1 then "the one partition holds" else "every partition holds"
          if least == greatest then s"$all ${label(least)}${of(least)}"
          else s"$all ${label(least)} to ${label(greatest)}${of(greatest)}, each within a tenth of the median"
        }
      val skew =
        if at(bytes, 50) > 0 then
          s"; the largest holds ${Render.tenths(bytes.last.toDouble / at(bytes, 50))}× the median"
        else ""
      List(
        Grid(
          "PARTITIONS",
          s"${plural(live.size.toLong, "partition", "partitions")} with data files, " +
            s"under ${plural(specs, "spec", "specs")}$skew",
          List(left(""), right("MIN"), right("MEDIAN"), right("P90"), right("MAX")),
          List(
            Cell("data files") :: List(files.head, at(files, 50), at(files, 90), files.last).map(n => num(n)),
            Cell("bytes") :: List(bytes.head, at(bytes, 50), at(bytes, 90), bytes.last).map(Cell.bytes)
          )
        ),
        HealthPanels.bars(
          "DATA FILES PER PARTITION",
          alike(filesBars, "how many partitions hold so many data files")(
            n => count(n),
            n => if n == 1 then " data file" else " data files"
          ),
          filesBars,
          n => count(n),
          ("PARTITIONS", "BYTES"),
          Cell.bytes
        ),
        HealthPanels.bars(
          "BYTES PER PARTITION",
          alike(bytesBars, "how many partitions hold so many bytes of data")(Render.bytes, _ => " of data"),
          bytesBars,
          Render.bytes,
          ("PARTITIONS", "DATA FILES"),
          n => Cell.number(n)
        )
      )

  // ---------------------------------------------------------------- Deletes

  private def deletes(facts: HealthFacts, index: PartitionIndex): List[Section] =
    val t = facts.thresholds
    val total = index.total
    index.layout.toList.flatMap { layout =>
      Facts(
        "DELETES",
        if total.deleteFiles == 0 then "none"
        else s"${plural(total.deleteFiles.toLong, "delete file", "delete files")} in the current snapshot",
        List(
          Fact("deletion vectors", Cell(count(total.deletionVectors.toLong))),
          Fact("position deletes", Cell(plural(total.positionDeleteFiles.toLong, "file", "files"))),
          Fact("equality deletes", Cell(plural(total.equalityDeleteFiles.toLong, "file", "files")))
        ) ::: Option
          .when(layout.withEqualityDeletes > 0)(
            Fact(
              "",
              Cell.dim(s"merged into ${plural(layout.withEqualityDeletes, "data file", "data files")} at every read")
            )
          )
          .toList ::: List(
          Fact(
            "applying to none",
            Cell(count(index.dangling.toLong), if index.dangling > 0 then Tone.Warn else Tone.Plain),
            Cell.dim("  delete files, of no live data file")
          )
        ) ::: (if index.dangling == 0 then Nil
               else
                 List(
                   Fact("", Cell.dim("removed by rewrite_data_files with remove-dangling-deletes,")),
                   Fact("", Cell.dim("and position deletes by rewrite_position_delete_files with rewrite-all"))
                 )
        ) ::: List(
          Fact("data files with any", Cell(count(layout.withDeletes))),
          Fact("with their own", Cell(count(layout.withScopedDeletes))),
          Fact("", Cell.dim("a deletion vector, or position deletes that name them alone"))
        )
      ) :: Option
        .when(layout.withScopedDeletes > 0) {
          val under = (
            layout.withScopedDeletes - layout.highDeleteRatio,
            layout.withScopedDeletesBytes - layout.highDeleteRatioBytes
          )
          Grid(
            "AGAINST THE DELETE RATIO",
            s"the ${count(layout.withScopedDeletes)} data files with deletes of their own, against " +
              s"delete-ratio-threshold, ${t.deleteRatio.toString}",
            List(left(""), prose(""), right("FILES"), right(""), right("BYTES"), right("")),
            List(
              (s"under ${percent(t.deleteRatio)} % of rows deleted", "", under._1, under._2),
              (
                s"${percent(t.deleteRatio)} % or more",
                "rewrite_data_files takes them",
                layout.highDeleteRatio,
                layout.highDeleteRatioBytes
              )
            ).map { (band, meaning, files, bytes) =>
              List(
                Cell(band),
                Cell.dim(meaning),
                num(files),
                Panels.share(files, layout.withScopedDeletes),
                Cell.bytes(bytes),
                Panels.share(bytes, layout.withScopedDeletesBytes)
              )
            }
          )
        }
        .toList
    }

  // ---------------------------------------------------------------- History

  private def history(facts: HealthFacts): List[Section] =
    val t = facts.thresholds
    val history = facts.history
    val span = for
      oldest <- history.oldestMs
      newest <- history.newestMs
    yield Render.span(newest - oldest)
    val expiring = facts.expiry match
      case Expiry.Removes(0, _) => "would remove none"
      case Expiry.Removes(n, _) => s"would remove ${plural(n.toLong, "snapshot", "snapshots")}"
      case Expiry.Refuses(reason) => reason
    List(
      Facts(
        "SNAPSHOTS",
        "what metadata.json keeps of the table's past",
        List(
          Fact("kept", Cell(count(history.snapshots.toLong) + span.fold("")(s => s", within $s"))),
          Fact(
            "refs",
            Cell(
              s"${plural(history.branches.toLong, "branch", "branches")}, ${plural(history.tags.toLong, "tag", "tags")}"
            )
          ),
          Fact("max age", declared(Render.span(t.maxSnapshotAgeMs.value), t.maxSnapshotAgeMs)),
          Fact("expire_snapshots", Cell(expiring)),
          Fact(
            "last replace",
            Cell(history.lastReplaceMs.fold("none kept")(ms => s"${Render.span(facts.nowMs - ms)} ago"))
          )
        )
      ),
      Grid(
        "COMMITS",
        "the week to the last commit, by engine and operation",
        List(prose("WRITER"), right("COMMITS"), right("FILES A COMMIT"), right("FILE SIZE")),
        history.recent.map(c =>
          List(
            Cell(c.label, Tone.Name),
            num(c.count.toLong),
            c.medianAddedFiles.fold(Cell.Dash)(n => num(n)),
            c.meanAddedFileBytes.fold(Cell.Dash)(Cell.bytes)
          )
        )
      )
    )

  // ---------------------------------------------------------------- Metadata

  private def files(facts: HealthFacts): List[Section] =
    val t = facts.thresholds
    List(
      facts.manifests.fold(Section.titled("MANIFESTS", "none: the table has no snapshot")) { m =>
        Facts(
          "MANIFESTS",
          "the current snapshot's, as its manifest list names them",
          List(
            Fact("of data", Cell(count(m.dataManifests.toLong))),
            Fact("of deletes", Cell(count(m.deleteManifests.toLong))),
            Fact("median size", Cell(Render.bytes(m.medianBytes))),
            Fact("target size", declared(Render.bytes(t.manifestTarget.value), t.manifestTarget)),
            Fact("under it", Cell(count(m.underTarget.toLong))),
            Fact(
              "would merge",
              m.merges.filter(_.merged > 0) match
                case Nil => Cell.dim("none")
                case merging =>
                  Cell(s"${count(merging.map(_.merged).sum.toLong)} into ${count(merging.map(_.into).sum.toLong)}")
              ,
              Cell.dim("  as a merging commit packs them")
            )
          ) ::: m.reach.toList.flatMap(r =>
            stacked(
              "one partition",
              List(
                s"a filter on ${r.partition}",
                s"reads ${count(r.read.toLong)} of ${HealthChecks.counted(r.of.toLong, "data manifest", "data manifests")}"
              )
            )
          )
        )
      },
      Facts(
        "METADATA FILE",
        "metadata.json, and the earlier ones it lists",
        facts.metadataBytes.map(bytes => Fact("size", Cell(Render.bytes(bytes)))).toList ::: List(
          Fact("earlier listed", Cell(count(facts.metadataLog.toLong))),
          Fact("most kept", declared(t.previousVersionsMax.value.toString, t.previousVersionsMax))
        )
      ),
      Facts(
        "COLUMNS",
        "what readers prune and plan with",
        List(
          Fact("bounds kept", Cell(s"for ${facts.columnsWithBounds.toString} of ${facts.columns.toString} columns")),
          Fact(
            "statistics",
            Cell(facts.statisticsBehind.fold("none") {
              case 0 => "of the current snapshot"
              case n => s"${plural(n.toLong, "commit", "commits")} behind"
            })
          )
        )
      )
    )
