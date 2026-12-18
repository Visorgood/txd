# Diagnostics

Design for `R9` – the `diagnose` command. This is the feature the project is named after, so it
gets its own document.

It was written for Iceberg, the first format, and its examples are Iceberg's. Every other format
follows the same rule in its own terms ([architecture.md](architecture.md), decisions 1 and 14).
`explore`'s health node (`R17`) shows the same findings that `diagnose` will print: a finding is a
value of `core`'s, `Finding`, which knows no format.

## Governing principle

**Do not build a vocabulary on top of any format's.** Everything a user sees – the thing being
checked, the threshold, the evidence, the fix – is expressed in terms the format already defines.
For Iceberg: snapshots, manifests, manifest lists, data files, delete files, partition specs, sort
orders, refs, sequence numbers, and table properties by their real names. For Delta, its versions,
checkpoints and `delta.*` properties; for Hudi, its timeline, file groups and `hoodie.*`.

The tool navigates and measures. It does not reinterpret. A user who learns `txd`
should come away knowing their format better, not knowing `txd` better.

## Scope: conformance checks only

A **conformance check** asks one question:

> Does the table's actual state match what the table itself declares it wants?

Nothing else ships in the first versions. Two other kinds of check are deliberately deferred:

- **Policy** – "does this table meet *our* standards?" Thresholds come from the user, not the
  table. Needs a config format and a scoping model; not yet.
- **Sanity** – "is the declared intent itself suspicious?" (`gc.enabled=false`,
  `write.metadata.metrics.default=none`). These are the tool's opinion. Valuable, but opinion has
  to be earned; conformance has to be trusted first.

The payoff of this restriction is large: **conformance checks have no thresholds of the tool's
own.** Every threshold is the table's own or its format's documented default, and the finding
always says which:

| `threshold.source` | Meaning |
|---|---|
| `table-property` | The table set this value explicitly |
| `table-metadata` | A field of the table's metadata declares it: `default-spec-id`, `default-sort-order-id` |
| `<format>-default` | The table did not set it; this is its format's documented default – `iceberg-default`, `delta-default` |

A default that belongs to the procedure which would fix the finding names the option it is:
`iceberg-default`, of `rewrite_data_files`' `min-file-size-bytes` – 75 % of
`write.target-file-size-bytes`. A default that the format's protocol leaves open and only an
implementation picks says so: Delta's protocol requires no checkpoint interval, and 10 commits is
its reference implementation's.

There is no other source. Nothing is invented, so nothing is arguable except the facts.

**A file format has no thresholds of its own.** How large a Parquet row group or an ORC stripe
should be is declared by the table – Iceberg's `write.parquet.row-group-size-bytes`,
`write.orc.stripe-size-bytes` – and passed to the file format in `FileHints.properties`, with
where it came from. The file format compares and reports; a table that declares nothing gets its
files' facts and no verdict.

**One caveat on `table-property`.** "The table set this explicitly" is softer than it sounds:
writers put properties into `metadata.json` at creation time that nobody chose. Creating a table
through `HadoopCatalog` with two properties of our own produced three – Iceberg had written
`write.parquet.compression-codec: zstd` itself, stored identically to the ones we set and
indistinguishable from them afterwards.

None of the properties the conformance checks read appeared this way, so the design holds. But
the claim a finding makes is precisely *this value is in the table's properties*, not *someone
deliberately chose it*. Each check should confirm, when it is implemented, that its property is
not one a writer injects – otherwise the tool measures conformance to a default the owner never
saw.

## A check is identified by what it checks

A conformance check does not get a made-up code. **Its identity is the format's property or
metadata field it measures conformance against.**

```
write.target-file-size-bytes           not  SMALL_FILES
history.expire.max-snapshot-age-ms     not  SNAPSHOT_BLOAT
default-spec-id                        not  STALE_PARTITION_SPEC
```

This costs some verbosity on the command line. It buys three things: the user can look the
identifier up in the format's documentation, suppression files reference real properties rather
than our labels, and no glossary has to be maintained.

## Every finding is verifiable by hand

Each finding names how a user could reproduce it by hand – for Iceberg, the metadata table to
query; for Delta, the log file to read:

```
verify: SELECT file_path, file_size_in_bytes FROM prod.events.clicks.files
```

This is the principle made concrete. The tool is a faster path to an answer the user could always
have reached themselves – not a black box with its own truth.

## Finding structure

```
check        what is checked: the property or metadata field, by its format's name
subject      where: a path in the format's terms – the table, a partition, a ref; a Delta
             version; a Hudi file group in a partition
measurement  the observed facts, in the format's units
threshold    value + source (table-property | table-metadata | <format>-default, of an option)
impact       bytes, or a unit of the format's own cost model – Iceberg's file opens (see below)
severity     derived, never assigned by the check
remedy       the operation that fixes it, named as the format names it
verify       how to reproduce the measurement: a metadata-table query, a log file
depth        which layer of the format's metadata was read to produce this
```

The first cut was Iceberg's alone – `subject` was one of table, partition, ref and spec; the
source one of two. Writing out a finding of Delta, of Hudi and of a Parquet file in an Iceberg
table changed both ([architecture.md](architecture.md), decision 14).

### Severity is derived, not written by the check

A check produces measurement, threshold and impact. The engine derives severity from deviation
(measured ÷ threshold) and absolute impact. A table ten times past target but 100 MB in total is
not urgent; a table twice past target but 40 TB is.

Keeping this out of the checks matters for two reasons: the scale stays consistent across checks,
and severity never appears without the raw numbers beside it. The label is a sort key for
automation, not the thing the user is meant to read.

### Impact is measured in Iceberg's own cost model

Two currencies, both grounded in the format rather than invented:

- **Bytes** – storage retained beyond what the table's declared retention allows.
- **File opens** – Iceberg declares `read.split.open-file-cost` (default 4 MB): its own estimate
  of what opening a file costs, expressed in bytes of scanning. A file smaller than that costs
  more to open than to read. So the waste from small files is
  `Σ max(0, open-file-cost − file_size)` – Iceberg's arithmetic, not ours.

A monetary figure, if shown, is derived from bytes with a user-supplied rate. It is not a third
measurement.

Another format's impact is in bytes, and in a second unit only where that format's own workings
give one – for Delta, the commits a reader replays after the last checkpoint. None is borrowed
from Iceberg's.

### Where opinion unavoidably leaks, make it visible

"Small file" needs a cutoff, and `write.target-file-size-bytes` alone does not give one – almost
every file is below target. Two responses, both staying inside Iceberg:

1. Report the **distribution relative to target** (p50, p95 as a ratio) and let the deviation
   speak, rather than classifying each file.
2. Count files below `read.split.open-file-cost` separately. That is not a judgement – by
   Iceberg's own cost model such a file is pathological.

Any cutoff beyond these is a named parameter printed in the output, never a hidden constant.

## A check result is three-valued

```
Applicable(findings)      checked; an empty list means the table conforms
NotApplicable(reason)     e.g. format v1 has no delete files
Failed(error)             a manifest could not be read
```

For a human the difference between the last two is cosmetic. For an Airflow DAG it is critical:
"checked and fine" and "could not check" must never collapse into the same result.

## Depth

Layers are named after the structures each format reads. Iceberg's:

| Depth | Reads | Example check |
|---|---|---|
| `metadata` | `metadata.json` only | `history.expire.max-snapshot-age-ms` |
| `manifest-lists` | + manifest lists | `commit.manifest.target-size-bytes` |
| `manifests` | + manifests | `write.target-file-size-bytes` |
| `data` | + data files | actual sortedness of file contents |

`diagnose` reads to `manifests` by default; `--deep` permits `data`. Each finding reports the
depth it came from, because "estimated from manifest-list summaries" and "counted exactly" are
different claims.

The same question can be two checks at different depths. Sort order is the clearest case:
comparing each data file's `sort_order_id` against the table's `default-sort-order-id` is a
manifest-level field lookup and catches most real problems; verifying that the rows inside a file
are actually ordered requires reading the file.

## Automation contract

`diagnose` is an interface other systems build on, so it is versioned like one.

1. **Identifiers are stable.** They are the format's property names, so they change only when the
   format changes them. Adding a check is a minor version; changing what one means is breaking.
2. **`schema_version` is present in JSON output from the first release of `diagnose`.**
3. **Exit codes**: `0` nothing at or above the gate, `1` findings at or above it, `2` the tool
   itself failed. The gate is a flag.
4. **Remedies are structured**, so a DAG branches on the operation instead of parsing prose. The
   operation is named as the format names it – Iceberg's `rewrite_data_files`, `expire_snapshots` –
   which is also the command that performs it, so there is nothing to translate.
5. **Suppressions** map table + property to a reason and an expiry. Without them a DAG drowns in
   known findings within a month and stops being read.
6. **Findings are pinned to the version they describe, and report it** – Iceberg's snapshot id,
   Delta's version. A diagnosis taken while writes are landing describes a state that no longer
   exists. Any action taken in response must carry that version and confirm it is still current
   before acting.

Point 6 is the one that makes `diagnose` safe to automate rather than merely convenient.

## The first checks

| Property or field | Depth | Compares |
|---|---|---|
| `write.target-file-size-bytes` | manifests | data file size distribution against target |
| `write.delete.target-file-size-bytes` | manifests | delete file sizes against target |
| `commit.manifest.target-size-bytes` | manifest-lists | manifest sizes against target |
| `commit.manifest.min-count-to-merge` | manifest-lists | manifest count against merge threshold |
| `history.expire.max-snapshot-age-ms` | metadata | snapshot ages against retention, per ref |
| `history.expire.min-snapshots-to-keep` | metadata | snapshot count against the floor |
| `write.metadata.previous-versions-max` | metadata | metadata log length against the cap – a fact, not a check: Iceberg trims the log to it at each commit ([health.md](health.md)) |
| `default-spec-id` | manifests | files written under a non-current partition spec |
| `default-sort-order-id` | manifests | files written under a non-current sort order |

Refs carry their own `max-snapshot-age-ms` and `min-snapshots-to-keep`, which override the table
property for snapshots reachable from that ref. Retention checks are therefore per-ref, not
per-table.

**Build order:** two or three checks with the full frame around them – threshold provenance,
derived severity, three-valued results, depth reporting, the output contract – before adding the
rest. The frame has to settle on a small number of cases. Once it has, each further check is one
file.

## Vocabulary

Everything above is the format's – Iceberg's, in the examples – except three words. Adding a
fourth requires a reason.

| Term | Why it exists |
|---|---|
| **finding** | The unit of output. No format has a word for it. |
| **check** | A single conformance question. |
| **severity** | An ordering, needed only so automation has a gate to compare against. Never shown without the measurement beside it. |

Deliberately **not** introduced: a health score. A number like "62/100" cannot be verified,
cannot be argued with, and teaches the user nothing about their table. Findings and their impact
are the output; a summary line counts them, and stops there.
