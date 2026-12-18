# A table's health

What `explore`'s `health` node (`R17`) checks, check by check. The rule every check follows –
conformance only, every threshold the table's own or its format's documented default – is
[diagnostics.md](diagnostics.md)'s; where health sits among the formats is decision 14 of
[architecture.md](architecture.md). This page is the reference for what one line in the Summary
means. Iceberg is the only format with a health node so far.

## How a check reads

Each check is named by the property or metadata field it measures against, spelled as Iceberg
spells it – `write.target-file-size-bytes`, `default-sort-order-id`. Its result is one of four:

| Mark | Result | Meaning |
|---|---|---|
| `!` | a finding | the table does not match what it declares |
| `✗` | could not check | a read failed; the error is shown |
| `✓` | passed | it does; the line says what was seen |
| `–` | not applicable | there is nothing to check: no data files, no sort order declared, no delete files |

The Summary's CHECKS lists every check a line each, in that order – findings largest first – with
the tab that tells more. Each line says what was checked, so it reads alone. The tab shows each
of its checks as a block of labelled rows, each a line or two however large the table:

| Row | What it holds |
|---|---|
| `against` | the threshold, and where it came from: `table-property`, `table-metadata`, or `iceberg-default` – with the procedure option it belongs to, when it is one (`iceberg-default of rewrite_data_files`) |
| `what` | what was measured: how many files or snapshots, how many bytes |
| `where` | how widely it is spread: in how many of the table's partitions |
| `fix` | the Iceberg procedure that fixes it, and what it would do |
| `seen` | for a check that passed: what it saw |
| `why`, `error` | for a check not applicable, or not checked |

**Thresholds come from Iceberg's own constants**, read at run time from the Iceberg library `txd`
is built with, never written out in `txd`'s code. The defaults below are Iceberg 1.12.0's. A
table property overrides a default when the table sets it and its value parses; otherwise the
default is used, and the line says so.

**Only checks that can fail, and that run.** A check that reads more than the manifests – the
overlap of files in the sort key, a sample of footers, the bytes `expire_snapshots` would free –
is listed once it can be asked for. The location against the metadata is the `storage` node of
the tree (`R16`).

## The tabs

| Tab | Checks | Facts |
|---|---|---|
| Summary | every check, a line each | how much data, in how many partitions; the week's commits, the last replace; the write modes the table declares for deletes, updates and merges |
| Metadata | `commit.manifest.target-size-bytes` | the current manifests, how many are under the target, and what a merging commit would merge; `metadata.json` and its log against `write.metadata.previous-versions-max`; column bounds and statistics |
| Data | `write.target-file-size-bytes` | the files in the four bands of the table's own thresholds; their sizes in five rows of bars from the 1st percentile to the 99th |
| Partitioning | `default-spec-id` | data files by spec; data files and bytes per partition: min, median, p90, max, and five rows of bars of each |
| Sorting | `default-sort-order-id` | data files by sort order |
| Deletes | `delete-ratio-threshold`, `write.delete.mode`, `write.update.mode, write.merge.mode` | delete files by kind; the data files with deletes of their own against the threshold |
| History | `history.expire.max-snapshot-age-ms` | snapshots kept, refs, retention; the week's commits by engine and operation |

Every check that counts files waits for the planning pass – the same pass `partitions` makes –
and its tab says `loading…` until then. History and Metadata read only `metadata.json` and the
manifest list, and show at once.

**Bars** are fitted to the files, not drawn from 0, and every histogram has five rows. Percentiles
are by nearest rank – the least value with that share of them at or below it – so of three values
the 90th and the 99th are the greatest. The bars
are equal, of a round width – 1, 1.5, 2, 2.5, 3, 4, 5, 6 or 8 of a unit, ten or a hundred of it –
from a multiple of it at or below the 1st percentile, far enough to hold the 99th. What is smaller
or larger has a row of its own, when there is any, and the bars are as many as leave room for
those rows: five, four or three. A table whose files are all over 200 MiB gets bars from 200 MiB;
one whose files are all under 100 MiB, bars of 20 MiB from 0. Values all alike – each within a
tenth of their median – are one bar, from the least to the greatest, and the note says so:
"every partition holds 8 data files". The tenth is how the bars are drawn, not a threshold: no
check fires on it.

**Width.** A check's rows wrap at the pane's width, under the start of their value, and a note under
a title wraps too; a grid's columns of words give up their end before a number gives up anything.
The tab bar keeps the current tab in sight, with `‹` and `›` where tabs are out of it.

**Colours.** Yellow marks what asks for attention or a fix – a finding – and nothing else; what is
only worth noticing – `current`, a ref, the tab to see – is a soft blue, and bars have a colour of
their own.

## Data files

### `write.target-file-size-bytes`

**Measures** the live data files of the current snapshot against the range `rewrite_data_files`
leaves alone: from its `min-file-size-bytes` to its `max-file-size-bytes`, by default 75 % and
180 % of the target.

**Threshold**: `write.target-file-size-bytes` – the table property, or Iceberg's default, 512 MiB.
The range's ratios are `rewrite_data_files`' defaults (`SizeBasedFileRewritePlanner`), since its
options are given per call and the table does not store them.

**Fires** when any data file is outside the range. The finding counts them, with how many are
under `read.split.open-file-cost` (default 4 MiB) – files a split counts as 4 MiB however small
they are, since planning weighs a file as at least its open cost (`TableScanUtil`) – and in how
many partitions they are.

**Why it matters**: a file under the range costs a file open and a manifest entry for little data;
a file over it is rewritten whole by every copy-on-write change to one of its rows.

**Fix**: `rewrite_data_files`. The line estimates the files and bytes it would rewrite, and in how
many partitions, by its planner's rule for a group of such files (`SizeBasedFileRewritePlanner`):
a partition's are taken when there are `min-input-files` of them (default 5, and at least two),
or more than one with more bytes than the target, or more bytes than `max-file-size-bytes` – a
single file over 180 % of the target included. Files under an older spec are one group, as the
planner groups them (`BinPackRewriteFilePlanner`): their values may fall in several of the
current spec's partitions. The rule is applied to a partition as a whole, not to each group of
`max-file-group-size-bytes` (default 100 GiB), and deletes are left aside: an estimate, hence
`≈`. When no partition qualifies, the fix says so: by its defaults,
`rewrite_data_files` would rewrite nothing.

**Verify**:

```sql
SELECT count(*), sum(file_size_in_bytes) FROM <table>.data_files
WHERE file_size_in_bytes < <min> OR file_size_in_bytes > <max>
```

### `default-sort-order-id`

**Measures** each data file's `sort_order_id` against the table's default sort order.

**Threshold**: `default-sort-order-id`, a field of `metadata.json`.

**Not applicable** when the table declares no sort order.

**Fires** when any data file records another sort order, or none: "N data files do not record sort
order 1". A file records the order its writer declares, which is not the same as being sorted. A
writer that does not sort records order 0, unsorted, or nothing at all; Spark records the table's
order only from Iceberg 1.11 (`SparkWriteConf.outputSortOrderId`), so files that an older runtime
wrote sorted – a sort rewrite's included – record 0. The table's metadata does not say which
version wrote a file, so the check cannot tell the two apart, and the fix says so.

**Why it matters**: files not in the table's order overlap in its sort key, so a filter on it
prunes fewer files and fewer row groups.

**Fix**: `rewrite_data_files` with `strategy => 'sort'` and `rewrite-all`, and a `where` on the
partitions to sort. By its defaults the planner takes a file only for its size or its deletes, with
any strategy: a file of the right size in no sort order stays as it is
(`BinPackRewriteFilePlanner.filterFiles`; Spark's sort strategy plans with a subclass that keeps its
selection). `rewrite-all` skips both of the planner's filters (`SizeBasedFileRewritePlanner`), so it
takes every file the call selects: without a `where`, the whole table. The fix says how much that
is – the table's data files and bytes.

**Verify**: `SELECT sort_order_id, count(*) FROM <table>.data_files GROUP BY sort_order_id`

### `default-spec-id`

**Measures** each data file's spec against the table's default partition spec.

**Threshold**: `default-spec-id`, a field of `metadata.json`.

**Fires** when any live data file was written under an older spec: "1 193 data files, 527.6 GiB,
still under old spec 0: month(event_ts)".

**Why it matters**: a filter written for the current spec prunes files of an older one by the
older spec's fields only, so they are read more often than they need be.

**Fix**: `rewrite_data_files` with `rewrite-all`, and a `where` on the partitions under the older
spec, which writes their files under the current one. By its defaults it takes a file only for its
size or its deletes, so a file of the right size under an older spec stays as it is; `rewrite-all`
takes every file the call selects, so without a `where` it rewrites the whole table, and the fix
says how much that is. It names how many partitions hold files of the older spec.

**Verify**: `SELECT spec_id, count(*) FROM <table>.data_files GROUP BY spec_id`

## Deletes

### `delete-ratio-threshold`

**Measures** each data file with deletes of its own – a deletion vector, or position deletes
that name that file alone – by the share of its rows they delete, counted as
`rewrite_data_files`' planner counts it (`ContentFileUtil.isFileScoped`). Equality deletes and
position deletes over several files are not counted: their share of one file is not known
without reading them.

**Threshold**: `rewrite_data_files`' `delete-ratio-threshold`, by default 0.3
(`BinPackRewriteFilePlanner`).

**Not applicable** when the current snapshot has no delete files, or no data file has deletes of
its own: those are the only deletes `rewrite_data_files` weighs, and of the others the share of a
file they delete is not known without reading them.

**Fires** when any data file has 30 % or more of its rows deleted. `delete-ratio-threshold` is an
option of each `rewrite_data_files` call, not of the table, so a call that sets another value is not
seen here; the finding says so.

**Why it matters**: every read of such a file reads the rows it deletes, then drops them.

**Fix**: `rewrite_data_files`, which takes such a file whatever its size.

### `write.delete.mode`

**Measures** the commits `metadata.json` keeps that deleted rows by writing delete files – merge-on-read
– from their summaries: a `delete` commit with `added-delete-files`, which is what a row delta that
adds only deletes is (`BaseRowDelta`).

**Threshold**: `write.delete.mode` – the table property, or Iceberg's default, `copy-on-write`. The
Summary shows it with the other two modes.

**Not applicable** on a format v1 table, which has no row-level deletes; on a table with no
snapshot; and where the mode is `merge-on-read`: a copy-on-write delete rewrites data files as any
overwrite does, and a snapshot does not tell the two apart, so nothing can be found against it.

**Fires** when the table declares copy-on-write and a commit kept wrote delete files: "11 delete
commits wrote delete files; write.delete.mode is copy-on-write". The check sets past commits against
the mode as it is now: either the writer did not follow it – an engine that does not read the mode,
or one told otherwise – or the mode was changed since those commits. Spark reads the mode at every
write, so a Spark commit points to the second. The finding names each engine, by the snapshot's
`engine-name`, with its commits and the delete files it wrote, and when the last was.

**Why it matters**: what is read and what maintenance a table needs differ by mode. Under
copy-on-write a reader merges nothing; under merge-on-read every read applies the deletes until
`rewrite_data_files` takes them.

**Fix**: the writer, if it does not follow the mode; none, if the mode was changed since these
commits; the mode, if the table is to be written merge-on-read.

**Verify**: `SELECT committed_at, summary['engine-name'], summary['added-delete-files'] FROM
<table>.snapshots WHERE operation = 'delete' AND summary['added-delete-files'] IS NOT NULL`

### `write.update.mode, write.merge.mode`

As `write.delete.mode`, for an `overwrite` commit that wrote delete files – an UPDATE or a MERGE
under merge-on-read, which adds data files and deletes together. A snapshot does not say which of
the two it was, so the two modes are checked together: the check applies when both are
`copy-on-write`.

## History

### `history.expire.max-snapshot-age-ms`

**Measures** the snapshots `expire_snapshots` would remove now. `txd` applies Iceberg's own
`expire_snapshots` to the table's metadata in memory and never commits it, so the count is
Iceberg's, `history.expire.min-snapshots-to-keep` and the refs' own retention included.

**Threshold**: `history.expire.max-snapshot-age-ms` – the table property, or Iceberg's default,
5 days.

**Not applicable** when `gc.enabled` is false: Iceberg refuses to expire such a table.

**Fires** when `expire_snapshots` would remove any snapshot. The finding says for how long the
oldest has been past its age – how long no expiry has run by the table's own retention.

**Why it matters**: every snapshot kept keeps its manifests and the data files only it still
names; `metadata.json` grows with each.

**Fix**: `expire_snapshots`.

**Verify**: `SELECT committed_at, snapshot_id, operation FROM <table>.snapshots ORDER BY committed_at`

## Metadata

### `commit.manifest.target-size-bytes`

**Measures** what a merging commit would merge of the current snapshot's data manifests, by
Iceberg's own packing (`ManifestMergeManager.mergeGroup`, with `BinPacking.ListPacker`): each spec's
data manifests apart, in the manifest list's order, packed from the end to the target with a
lookback of one. A bin of one manifest is kept as it is. The bin that holds the list's first
manifest – the newest – is merged once it holds `commit.manifest.min-count-to-merge`; any other bin
of two or more is merged. The question is asked of the manifests as they are, not with the next
commit's own manifest in front of them: it is what the merge has not kept up with, not what the next
commit happens to do.

Manifests merged as far as they go sit between half the target and the target – two of them do not
fit a bin – so "under the target" says nothing on its own, and is not what fires. The Metadata tab
shows the count under the target as a fact, beside what a merge would do.

**Threshold**: `commit.manifest.target-size-bytes` – the table property, or Iceberg's default,
8 MiB – and `commit.manifest.min-count-to-merge`, default 100. Every commit but a fast append merges
(`MergingSnapshotProducer`: an append, an overwrite, a row delta, a rewrite); a fast append only
adds its manifest (`FastAppend`).

**Not applicable** when `commit.manifest-merge.enabled` is false: appends then merge nothing, and
there is nothing to check against.

**Fires** when a merging commit would merge any data manifests: "a merging commit would merge 182 of
the 183 data manifests into 1 manifest". Most often they were written by fast appends, with no
merging commit since. The finding says how many of each spec it would merge, into how many, and
how many data manifests a filter on one partition value – the newest value of the spec's first
field – still reads.

**Why it matters**: planning a scan reads every manifest whose partition bounds a filter does not
exclude.

**Fix**: `rewrite_manifests`.

**Verify**: `SELECT path, length, partition_spec_id FROM <table>.manifests`

### `write.metadata.previous-versions-max` – a fact, not a check

Iceberg trims the metadata log to it at every commit, so the log is never longer and a check
could never fire. The Metadata tab shows how close the log is to it.
