// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{CheckResult, Finding, Impact, Panels, Render, Threshold}

/** The checks of an Iceberg table's health (R17): each against what the table declares, or
  * Iceberg's documented default – never a number of the tool's own (docs/diagnostics.md).
  *
  * Pure: over the facts of `metadata.json` and the manifest list, and the counts of the planning
  * pass. Each check is named by the property or field it measures against, and says it in
  * Iceberg's words: a line for the index, then what, where, and the fix. Every line it says is
  * read alone, so each names what it checked.
  */
object HealthChecks:

  /** The tabs that tell each check in full. */
  enum Topic:
    case Metadata, Data, Partitioning, Sorting, Deletes, History

  def topic(check: String): Topic = check match
    case "write.target-file-size-bytes" => Topic.Data
    case "default-sort-order-id" => Topic.Sorting
    case "default-spec-id" => Topic.Partitioning
    case "delete-ratio-threshold" | DeleteMode | UpdateMergeMode => Topic.Deletes
    case "history.expire.max-snapshot-age-ms" => Topic.History
    case _ => Topic.Metadata

  def results(facts: HealthFacts, index: PartitionIndex, table: String): List[CheckResult] =
    layout(facts, index, table) ::: metadata(facts, table)

  /** The checks that wait for the planning pass, each failed with it: a missing manifest stops
    * those, not the ones `metadata.json` and the manifest list answer.
    */
  def layoutFailed(failure: io.github.visorgood.txd.Failure): List[CheckResult] =
    List("write.target-file-size-bytes", "default-sort-order-id", "default-spec-id", "delete-ratio-threshold")
      .map(CheckResult.Failed(_, failure))

  /** What the planning pass's counts are checked for: they wait for it. */
  def layout(facts: HealthFacts, index: PartitionIndex, table: String): List[CheckResult] =
    List(
      fileSizes(facts, index, table),
      sortOrder(facts, index, table),
      spec(facts, index, table),
      deleteRatio(facts, index)
    )

  /** What `metadata.json` and the manifest list are checked for: no pass to wait for. */
  def metadata(facts: HealthFacts, table: String): List[CheckResult] =
    List(
      rowLevel(facts, table, DeleteMode, List(facts.thresholds.deleteMode), "delete", "delete"),
      rowLevel(
        facts,
        table,
        UpdateMergeMode,
        List(facts.thresholds.updateMode, facts.thresholds.mergeMode),
        "overwrite",
        "update or merge"
      ),
      snapshotAge(facts),
      manifests(facts, table)
    )

  // ---------------------------------------------------------------- row-level writes

  val DeleteMode = "write.delete.mode"

  /** A snapshot does not say whether an `overwrite` came of an UPDATE or a MERGE: the two modes
    * are checked together.
    */
  val UpdateMergeMode = "write.update.mode, write.merge.mode"

  private val CopyOnWrite = "copy-on-write"

  /** The commits kept that wrote delete files – merge-on-read – where the table declares
    * copy-on-write. A delete that wrote them is a `delete` commit (`BaseRowDelta`, deletes only);
    * an update or a merge, an `overwrite` (data files and deletes). The other way round cannot be
    * told: a copy-on-write commit rewrites files as an overwrite of them does.
    */
  private def rowLevel(
      facts: HealthFacts,
      table: String,
      check: String,
      declared: List[Declared[String]],
      operation: String,
      kind: String
  ): CheckResult =
    val threshold = Threshold(declared.head.value, declared.head.source)
    val keys = declared.map(_.key).mkString(" and ")
    val other = declared.filter(_.value != CopyOnWrite)
    if facts.description.layout.formatVersion < 2 then
      CheckResult.NotApplicable(check, s"format v1: no row-level deletes to check $keys against")
    else if other.nonEmpty then
      CheckResult.NotApplicable(
        check,
        s"${other.map(_.key).mkString(" and ")} ${if other.size > 1 then "are" else "is"} merge-on-read: " +
          "nothing to check against"
      )
    else if facts.history.snapshots == 0 then
      CheckResult.NotApplicable(check, s"no snapshot, so no commits to check $keys against")
    else
      facts.history.deleteWrites.filter(_.operation == operation) match
        case Nil =>
          CheckResult.Applicable(check, threshold, Nil, s"no $kind wrote delete files: copy-on-write, as declared")
        case writes =>
          val commits = writes.map(_.commits).sum
          def kinds(w: DeleteWrites) =
            val other = w.deleteFiles - w.dvs - w.positionFiles - w.equalityFiles
            List(
              w.dvs -> "deletion vector",
              w.positionFiles -> "position delete file",
              w.equalityFiles -> "equality delete file",
              other -> "delete file"
            ).collect { case (n, kind) if n > 0 => counted(n, kind, s"${kind}s") }.mkString(", ")
          val finding = Finding(
            check,
            threshold,
            Finding.Table,
            headline = s"${counted(commits.toLong, s"$kind commit", s"$kind commits")} wrote delete files; " +
              s"$keys ${if declared.size > 1 then "are" else "is"} copy-on-write",
            what = writes
              .map(w => s"${w.label}: ${counted(w.commits.toLong, "commit", "commits")}, ${kinds(w)}")
              .mkString("; ") +
              s"; the last ${Render.span(facts.nowMs - writes.map(_.lastMs).max)} ago",
            remedy = Some(
              s"the writer, if it does not follow $keys; none, if the mode was changed since these commits; " +
                "the table's mode, if it is to be written merge-on-read"
            ),
            verify = Some(
              s"SELECT committed_at, summary['engine-name'], summary['added-delete-files'] FROM $table.snapshots " +
                s"WHERE operation = '$operation' AND summary['added-delete-files'] IS NOT NULL"
            )
          )
          CheckResult.Applicable(check, threshold, List(finding), "")

  // ---------------------------------------------------------------- data files

  private def fileSizes(facts: HealthFacts, index: PartitionIndex, table: String): CheckResult =
    val t = facts.thresholds
    val check = t.target.key
    val threshold = Threshold(Render.bytes(t.target.value), t.target.source)
    val range = s"${percent(t.minRatio)}–${percent(t.maxRatio)} %"
    index.layout.filter(_.dataFiles > 0) match
      case None => CheckResult.NotApplicable(check, "no data files, so no sizes to set against the target")
      case Some(layout) =>
        val total = index.total
        val files = layout.dataFiles
        if total.candidates == 0 then
          CheckResult.Applicable(
            check,
            threshold,
            Nil,
            s"${if files == 1 then "the one data file" else s"all ${count(files)} data files"} within $range of the " +
              s"target, ${Render.bytes(t.target.value)}"
          )
        else
          val (belowCost, _) = layout.sizes.below(t.openFileCost.value)
          val live = index.partitions.filter(_.dataFiles > 0)
          // A partition of fewer bytes than the range starts at cannot hold a file in it: however its
          // files are rewritten, they stay under. Its files are a finding only if rewrite_data_files
          // would still merge them – into fewer files, if not into the range.
          val (small, large) = live.filter(_.candidates > 0).partition(_.dataSizeInBytes < t.minFileSize)
          val unreachable = small.map(_.candidates.toLong).sum
          val taken = rewritten(t, facts.description.spec.id, index.partitions.filter(_.candidates > 0))
          val takenFiles = taken.map(_.candidates.toLong).sum
          val takenBytes = taken.map(_.candidateBytes).sum
          val takenSmall = taken.count(_.dataSizeInBytes < t.minFileSize)
          val partitioned = !live.forall(_.key.isUnpartitioned)
          def partitions(n: Int) = s"${count(n.toLong)} ${if n == 1 then "partition" else "partitions"}"
          val tooSmall =
            if partitioned then
              s"in ${partitions(small.size)} of less than ${Render.bytes(t.minFileSize)}, where no file can reach the range"
            else s"in a table of ${Render.bytes(total.dataSizeInBytes)}, too small for any file to reach the range"
          val underCost =
            if belowCost > 0 then
              s"; ${count(belowCost)} under ${t.openFileCost.key}, ${Render.bytes(t.openFileCost.value)}"
            else ""
          val rewrite =
            s"rewrite_data_files would rewrite ≈ ${count(takenFiles)} files, ${Render.bytes(takenBytes)}, " +
              s"in ${partitions(taken.size)}"
          val verify = Some(
            s"SELECT count(*), sum(file_size_in_bytes) FROM $table.data_files " +
              s"WHERE file_size_in_bytes < ${t.minFileSize.toString} OR file_size_in_bytes > ${t.maxFileSize.toString}"
          )
          if large.isEmpty && taken.isEmpty then
            CheckResult.Applicable(
              check,
              threshold,
              Nil,
              s"${count(total.candidates)} of ${count(files)} data files outside $range of the target, " +
                s"${Render.bytes(t.target.value)}, all $tooSmall, and none rewrite_data_files would merge"
            )
          else if large.isEmpty then
            val scope =
              if partitioned then s"in ${partitions(taken.size)} of less than ${Render.bytes(t.minFileSize)}"
              else s"in a table of ${Render.bytes(total.dataSizeInBytes)}"
            val finding = Finding(
              check,
              threshold,
              Finding.Table,
              // What it would do first: the Summary cuts the line at its width.
              headline = s"rewrite_data_files would merge ${count(takenFiles)} of ${count(files)} data files, " +
                s"outside $range of the target, ${Render.bytes(t.target.value)}",
              what = s"${count(takenFiles)} of ${count(files)} data files, ${Render.bytes(takenBytes)}, $scope: " +
                "merged into fewer files, which still cannot reach the range" + underCost,
              where =
                Option.when(partitioned)(s"in ${count(taken.size.toLong)} of ${count(live.size.toLong)} partitions"),
              impact = Impact(bytes = Some(takenBytes), files = Some(takenFiles)),
              remedy = Some(rewrite),
              verify = verify
            )
            CheckResult.Applicable(check, threshold, List(finding), "")
          else
            val outside = large.map(_.candidates.toLong).sum
            val outsideBytes = large.map(_.candidateBytes).sum
            val finding = Finding(
              check,
              threshold,
              Finding.Table,
              headline = s"${share(outside, files)} of data files outside $range of the target, " +
                Render.bytes(t.target.value),
              what = s"${count(outside)} of ${count(files)} data files, ${Render.bytes(outsideBytes)}, " +
                s"outside ${Render.bytes(t.minFileSize)} – ${Render.bytes(t.maxFileSize)}" +
                (if unreachable > 0 then s"; ${count(unreachable)} more $tooSmall" else "") + underCost,
              where = Option.when(partitioned)(
                s"in ${count(large.size.toLong)} of ${count(live.size.toLong)} partitions"
              ),
              impact = Impact(bytes = Some(outsideBytes), files = Some(outside)),
              remedy = Some(
                if taken.isEmpty then "none by rewrite_data_files' defaults: no partition has enough such files to take"
                else
                  rewrite + (if takenSmall > 0 then
                               s", ${count(takenSmall.toLong)} of them too small to reach the range"
                             else "")
              ),
              verify = verify
            )
            CheckResult.Applicable(check, threshold, List(finding), "")

  /** The partitions whose files outside the range `rewrite_data_files` would take by its defaults.
    * Its planner groups files by their partition under the current spec, and every file under an
    * older one in a single group (`BinPackRewriteFilePlanner.groupByPartition`): their values may
    * fall in several of the current spec's partitions.
    */
  private def rewritten(t: HealthThresholds, current: Int, partitions: Seq[PartitionSummary]): Seq[PartitionSummary] =
    val (now, older) = partitions.partition(_.key.specId == current)
    now.filter(p => rewrites(t, p.candidates, p.candidateBytes)) ++
      Option.when(rewrites(t, older.map(_.candidates).sum, older.map(_.candidateBytes).sum))(older).toList.flatten

  /** Whether `rewrite_data_files`, by its defaults, takes a partition's files outside the range:
    * as its planner takes a group of them (`SizeBasedFileRewritePlanner`, Iceberg 1.12) – at least
    * `min-input-files` of them, or more than one with more bytes than the target, or more bytes
    * than `max-file-size-bytes`, a single file included. Counted for the partition as a whole, not
    * for each group of `max-file-group-size-bytes`: an estimate, its deletes aside.
    */
  private[iceberg] def rewrites(t: HealthThresholds, files: Int, bytes: Long): Boolean =
    (files > 1 && files >= t.minInputFiles) || (files > 1 && bytes > t.target.value) || bytes > t.maxFileSize

  private def sortOrder(facts: HealthFacts, index: PartitionIndex, table: String): CheckResult =
    val order = facts.description.sortOrder
    val check = "default-sort-order-id"
    val threshold = Threshold(order.id.toString, Threshold.Source.TableMetadata)
    index.layout match
      case None => CheckResult.NotApplicable(check, "no data files, so none to set against the sort order")
      case Some(_) if order.isUnsorted =>
        CheckResult.NotApplicable(check, "no sort order declared to check files against")
      case Some(layout) =>
        val others = layout.sortOrders.toList.filterNot(_._1.contains(order.id)).sortBy(-_._2._1)
        val (files, bytes) = others.foldLeft((0L, 0L)) { case ((f, b), (_, (files, bytes))) => (f + files, b + bytes) }
        val named = s"sort order ${order.id.toString} (${order.fields.map(_.term).mkString(", ")})"
        if files == 0 then CheckResult.Applicable(check, threshold, Nil, s"every data file records $named")
        else
          val finding = Finding(
            check,
            threshold,
            Finding.Table,
            headline = s"${counted(files, "data file does", "data files do")} not record $named",
            what = s"${count(files)} of ${count(layout.dataFiles)} data files, ${Render.bytes(bytes)}, " +
              (others match
                case List((id, _)) => written(id)
                case _ => others.map((id, sum) => s"${count(sum._1)} ${written(id)}").mkString(", ")),
            impact = Impact(bytes = Some(bytes), files = Some(files)),
            remedy = Some(
              "rewrite_data_files with strategy sort and rewrite-all, and a where on the partitions to sort: " +
                rewriteAll(layout) + "; a file records the order its writer declares, and Spark's do from " +
                "Iceberg 1.11 – an older runtime records 0, even for a sort rewrite"
            ),
            verify = Some(s"SELECT sort_order_id, count(*) FROM $table.data_files GROUP BY sort_order_id")
          )
          CheckResult.Applicable(check, threshold, List(finding), "")

  private def spec(facts: HealthFacts, index: PartitionIndex, table: String): CheckResult =
    val current = facts.description.spec.id
    val check = "default-spec-id"
    val threshold = Threshold(current.toString, Threshold.Source.TableMetadata)
    index.layout match
      case None => CheckResult.NotApplicable(check, "no data files, so none to set against the default spec")
      case Some(layout) =>
        val older = layout.specs.toList.filter(_._1 != current).sortBy(_._1)
        val (files, bytes) = older.foldLeft((0L, 0L)) { case ((f, b), (_, (files, bytes))) => (f + files, b + bytes) }
        val oldPartitions = index.partitions.count(p => p.key.specId != current && p.dataFiles > 0)
        val olderSpecs =
          if older.size == 1 then s"spec ${older.head._1.toString}"
          else s"specs ${older.map(_._1.toString).mkString(", ")}"
        if files == 0 then
          CheckResult.Applicable(check, threshold, Nil, s"every data file under spec ${current.toString}, the default")
        else
          val finding = Finding(
            check,
            threshold,
            Finding.Table,
            headline = s"${counted(files, "data file", "data files")}, ${Render.bytes(bytes)}, still under " +
              (older match
                case List((id, _)) => s"old spec ${id.toString}: ${index.specs.getOrElse(id, "?")}"
                case _ => s"old specs ${older.map(_._1.toString).mkString(", ")}"),
            what = s"${count(files)} of ${count(layout.dataFiles)} data files, ${Render.bytes(bytes)}, " +
              (older match
                case List((id, _)) => s"under spec ${id.toString}, ${index.specs.getOrElse(id, "?")}"
                case _ =>
                  older
                    .map((id, sum) => s"${count(sum._1)} under spec ${id.toString}, ${index.specs.getOrElse(id, "?")}")
                    .mkString("; ")),
            impact = Impact(bytes = Some(bytes), files = Some(files)),
            remedy = Some(
              s"rewrite_data_files with rewrite-all, and a where on the ${counted(oldPartitions.toLong, "partition", "partitions")} " +
                s"under ${olderSpecs}, which writes their files under spec ${current.toString}: " + rewriteAll(layout)
            ),
            verify = Some(s"SELECT spec_id, count(*) FROM $table.data_files GROUP BY spec_id")
          )
          CheckResult.Applicable(check, threshold, List(finding), "")

  /** What `rewrite-all` takes with no `where`: every file of the table, by size or not (Iceberg's
    * `SizeBasedFileRewritePlanner` skips both of its filters).
    */
  private def rewriteAll(layout: FileLayout): String =
    s"rewrite-all takes every file the call selects – without a where, all ${count(layout.dataFiles)}, " +
      Render.bytes(layout.dataBytes)

  // ---------------------------------------------------------------- deletes

  private def deleteRatio(facts: HealthFacts, index: PartitionIndex): CheckResult =
    val t = facts.thresholds
    val check = "delete-ratio-threshold"
    val threshold = Threshold(t.deleteRatio.toString, Threshold.Source.Default("iceberg", Some("rewrite_data_files")))
    index.layout match
      case None => CheckResult.NotApplicable(check, "no data files, so no rows deleted to check")
      case Some(_) if index.total.deleteFiles == 0 =>
        CheckResult.NotApplicable(check, "no delete files, so no rows deleted to check")
      // rewrite_data_files weighs only deletes a file has of its own: of the others, the share of a
      // file they delete is not known without reading them, and nothing here says it.
      case Some(layout) if layout.withScopedDeletes == 0 =>
        CheckResult.NotApplicable(
          check,
          "no data file with deletes of its own, the only ones rewrite_data_files weighs"
        )
      case Some(layout) if layout.highDeleteRatio == 0 =>
        val p = percent(t.deleteRatio)
        CheckResult.Applicable(
          check,
          threshold,
          Nil,
          if layout.withScopedDeletes == 1 then
            s"the one data file with deletes of its own has under $p % of its rows deleted"
          else
            s"none of the ${count(layout.withScopedDeletes)} data files with deletes of their own has $p % or more " +
              "of its rows deleted"
        )
      case Some(layout) =>
        val finding = Finding(
          check,
          threshold,
          Finding.Table,
          headline = s"${counted(layout.highDeleteRatio, "data file", "data files")} with " +
            s"${percent(t.deleteRatio)} % or more of ${
                if layout.highDeleteRatio == 1 then "its" else "their"
              } rows deleted",
          what =
            s"${count(layout.highDeleteRatio)} of the ${counted(layout.withScopedDeletes, "data file", "data files")} " +
              s"with deletes of their own, ${Render.bytes(layout.highDeleteRatioBytes)}; delete-ratio-threshold is an " +
              "option of each rewrite_data_files call, and a call that sets another is not seen here",
          impact = Impact(bytes = Some(layout.highDeleteRatioBytes), files = Some(layout.highDeleteRatio)),
          remedy = Some("rewrite_data_files, which takes them whatever their size")
        )
        CheckResult.Applicable(check, threshold, List(finding), "")

  // ---------------------------------------------------------------- metadata

  private def snapshotAge(facts: HealthFacts): CheckResult =
    val age = facts.thresholds.maxSnapshotAgeMs
    val check = age.key
    val threshold = Threshold(Render.span(age.value), age.source)
    val snapshots = facts.history.snapshots
    facts.expiry match
      case Expiry.Refuses(reason) => CheckResult.NotApplicable(check, reason)
      case Expiry.Removes(0, _) =>
        CheckResult.Applicable(
          check,
          threshold,
          Nil,
          s"no snapshot that expire_snapshots would remove" + facts.history.oldestMs.fold("")(oldest =>
            s": the oldest of ${count(snapshots.toLong)} is ${Render.span(facts.nowMs - oldest)} old"
          )
        )
      case Expiry.Removes(removed, oldest) =>
        val past = oldest.map(ms => facts.nowMs - ms - age.value).filter(_ > 0)
        val finding = Finding(
          check,
          threshold,
          Finding.Table,
          headline = s"${counted(removed.toLong, "snapshot", "snapshots")} older than ${Render.span(age.value)}, " +
            "which expire_snapshots would remove",
          what = s"${count(removed.toLong)} of ${count(snapshots.toLong)} snapshots, as expire_snapshots counts them" +
            past.fold("")(p => s"; the oldest has been past the max age for ${Render.span(p)}"),
          remedy = Some("expire_snapshots")
        )
        CheckResult.Applicable(check, threshold, List(finding), "")

  /** A merging commit packs each spec's manifests to the target and merges the bins it may
    * (`ManifestMergeManager`): what it would merge now is what the merge has not kept up with –
    * written by fast appends, which never merge. Manifests merged as far as they go are under the
    * target by construction, and no finding.
    */
  private def manifests(facts: HealthFacts, table: String): CheckResult =
    val t = facts.thresholds
    val check = t.manifestTarget.key
    val threshold = Threshold(Render.bytes(t.manifestTarget.value), t.manifestTarget.source)
    facts.manifests match
      case None => CheckResult.NotApplicable(check, "no snapshot, so no manifests to check")
      case Some(_) if !t.manifestMergeEnabled.value =>
        CheckResult.NotApplicable(
          check,
          s"${t.manifestMergeEnabled.key} is false: appends do not merge manifests, so nothing to check against"
        )
      case Some(m) =>
        val of = counted(m.dataManifests.toLong, "data manifest", "data manifests")
        val merging = m.merges.filter(_.merged > 0)
        if merging.isEmpty then
          CheckResult.Applicable(check, threshold, Nil, s"a merging commit would merge none of the $of")
        else
          val merged = merging.map(_.merged).sum.toLong
          val into = counted(merging.map(_.into).sum.toLong, "manifest", "manifests")
          val finding = Finding(
            check,
            threshold,
            Finding.Table,
            headline = s"a merging commit would merge ${count(merged)} of the $of into $into",
            what = s"${count(merged)} of the $of, ${Render.bytes(m.medianBytes)} the median, packed to " +
              s"${Render.bytes(t.manifestTarget.value)} as a merging commit packs them; the newest's bin " +
              s"merges once it holds ${t.manifestMinCountToMerge.key}, ${t.manifestMinCountToMerge.value.toString}, " +
              "any other with two",
            where = Some(
              merging
                .map(spec =>
                  s"spec ${spec.spec.toString}: ${count(spec.merged.toLong)} into ${count(spec.into.toLong)}"
                )
                .mkString("; ") +
                m.reach.fold("")(r =>
                  s"; a filter on ${r.partition} reads ${count(r.read.toLong)} of its " +
                    counted(r.of.toLong, "data manifest", "data manifests")
                )
            ),
            remedy = Some("rewrite_manifests"),
            verify = Some(s"SELECT path, length, partition_spec_id FROM $table.manifests")
          )
          CheckResult.Applicable(check, threshold, List(finding), "")

  // ---------------------------------------------------------------- words

  /** The sort order a data file records: `in sort order 0, unsorted`. */
  private def written(id: Option[Int]): String = id match
    case None => "with none recorded"
    case Some(0) => "in sort order 0, unsorted"
    case Some(other) => s"in sort order ${other.toString}"

  private[iceberg] def count(value: Long): String = Render.count(value)

  /** `1 data file`, `2 data files`. */
  private[iceberg] def counted(value: Long, one: String, many: String): String = Panels.counted(value, one, many)

  private[iceberg] def share(part: Long, whole: Long): String =
    if whole <= 0 then "–" else s"${Render.tenths(100.0 * part / whole)} %"

  private[iceberg] def percent(ratio: Double): String = math.round(ratio * 100).toString
