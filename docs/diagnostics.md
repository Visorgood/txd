# Diagnostics

What `txd` checks in a table, and the rule every check follows. Today that is each Iceberg
table's `health` node; the diagnostics to come follow the same rule.

## The rule: conformance only

A check asks one question: **does the table's state match what the table itself declares?**
Every threshold is the table's own or its format's documented default, and a finding says which:

| Source | Meaning |
|---|---|
| `table-property` | the table sets it |
| `table-metadata` | a field of the table's metadata declares it: `default-spec-id` |
| `iceberg-default` | Iceberg's default, or that of the procedure that fixes it: `iceberg-default of rewrite_data_files` |

Defaults are read at run time from Iceberg's own constants, never written into `txd`; those below
are Iceberg 1.12's. No threshold of the tool's own, and no score – a "62/100" cannot be verified
and teaches nothing. A file format has no thresholds of its own: how large a row group should be is
the table's (`write.parquet.row-group-size-bytes`). `table-property` means *the value is in the
table's properties*, not *someone chose it*: writers store some at creation that nobody set.

## A finding

- **Named by what it checks**, as the format spells it – `write.target-file-size-bytes`, not
  `SMALL_FILES` – so it can be looked up in the format's documentation.
- **What, where, against what, and the fix**, the fix named as the format names it:
  `rewrite_data_files`, `expire_snapshots`.
- **Verifiable by hand**: a query on the format's metadata tables reproduces it.
- **One of four results**, so that "checked and fine" and "could not check" never look alike:

| Mark | Result |
|---|---|
| `!` | a finding: the table does not match what it declares |
| `✗` | could not check: the read failed – a missing manifest fails the checks that read the files, naming it, and no others |
| `✓` | passed: the line says what was seen |
| `–` | not applicable: nothing to check |

## Health

The first node under each Iceberg table, in seven tabs. The Summary lists every check a line each, findings first and largest first, with the tab that
tells more. A tab shows each check in rows: `against` (the threshold and where it came from),
`what`, `where`, `fix`; or `seen`, `why`, `error`.

| Tab | Checks | Facts |
|---|---|---|
| Summary | all | data, partitions, the week's writes; delete files that apply to no live data file; files named but missing, once `storage` is listed; the write modes declared |
| Metadata | `commit.manifest.target-size-bytes` | manifests; `metadata.json` and its log; column bounds and statistics |
| Data | `write.target-file-size-bytes` | files in the bands of the table's thresholds; sizes as bars |
| Partitioning | `default-spec-id` | files by spec; files and bytes per partition |
| Sorting | `default-sort-order-id` | files by sort order |
| Deletes | `delete-ratio-threshold`, the write modes | delete files by kind; those that apply to no live data file, which `rewrite_data_files` with `remove-dangling-deletes` removes |
| History | `history.expire.max-snapshot-age-ms` | snapshots, refs; the week's commits by engine |

Bars run from the 1st percentile to the 99th, in five rows; values within a tenth of their
median are one bar. That is drawing, not a threshold.

### The checks

#### `write.target-file-size-bytes`

Data files outside the range `rewrite_data_files` leaves alone: 75 % to 180 % of the target
(default 512 MiB), in partitions that hold at least 75 % of it. In a smaller partition no rewrite
can make a file in the range, so its files are counted apart. They are still a finding when
`rewrite_data_files` would merge them – fewer files, though none reaches the range; a table of small
partitions where it would not passes, and says why. The finding says how many are under `read.split.open-file-cost`
(4 MiB, the least a split counts a file as) and in how many partitions. **Fix**: `rewrite_data_files`,
with an estimate by its planner's rule – a partition's files are taken when there are
`min-input-files` (5) of them, or more than one with more bytes than the target, or more bytes
than 180 % of it; files under an older spec are one group.

#### `default-sort-order-id`

Data files that do not record the table's sort order. A file records the order its writer
declares; Spark records it only from Iceberg 1.11, so an older runtime writes 0 even when it sorts,
and the metadata cannot tell the two apart. Not applicable without a sort order. **Fix**:
`rewrite_data_files` with `strategy => 'sort'`, `rewrite-all` and a `where` on the partitions –
`rewrite-all` takes every file the call selects, the whole table without a `where`.

#### `default-spec-id`

Data files still under an older partition spec, which a filter on the current spec prunes by the
older spec's fields only. **Fix**: `rewrite_data_files` with `rewrite-all` and a `where` on the
partitions under the older spec; the fix says how many there are.

#### `delete-ratio-threshold`

Data files with 30 % or more of their rows deleted, counting only deletes a file has of its own –
a deletion vector, or position deletes that name it alone – as `rewrite_data_files` counts them.
Not applicable when no file has deletes of its own. The threshold is an option of each
`rewrite_data_files` call, so a call that sets another is not seen. **Fix**: `rewrite_data_files`.

#### `write.delete.mode`; `write.update.mode, write.merge.mode`

Commits kept that wrote delete files while the table declares `copy-on-write` (the default): a
`delete` commit for the first, an `overwrite` for the second – a snapshot does not say whether it
was an update or a merge, so both modes are checked together. Not applicable on format v1, with no
snapshot, or where a mode is `merge-on-read`. The finding names each engine with its commits.
**Fix**: the writer, if it does not follow the mode; none, if the mode changed since; the mode,
if the table is to be written merge-on-read.

#### `history.expire.max-snapshot-age-ms`

Snapshots `expire_snapshots` would remove now: Iceberg's own `expire_snapshots`, applied to the
metadata in memory and never committed, with `min-snapshots-to-keep` and the refs' retention.
Default 5 days. Not applicable when `gc.enabled` is false. **Fix**: `expire_snapshots`.

#### `commit.manifest.target-size-bytes`

Data manifests a merging commit would merge now, packed as Iceberg packs them
(`ManifestMergeManager`): each spec's manifests apart, to the target (8 MiB); the newest
manifest's bin merges once it holds `commit.manifest.min-count-to-merge` (100), any other at two.
Being under the target is no finding: manifests merged as far as they go are. Most often a finding
means fast appends with no merging commit since. Not applicable when
`commit.manifest-merge.enabled` is false. **Fix**: `rewrite_manifests`.
