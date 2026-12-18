# Roadmap

What txd is for, who it is for, and the order it is built in. What already works is in
[usage.md](usage.md).

The use-case IDs – `R1`-`R18` for reading, `W1`-`W10` for writing – are stable: issues, commits
and the design documents refer to them.

**Where it stands.** The first release, 0.1, has `explore` with `R1`-`R5`, `R6` per partition,
`R7`, `R12` for one commit, `R13` (a table by its path), `R15` (Parquet and Puffin files down to
the page index) and `R16` as a report. 0.2 adds ORC data files to `R15`, down to the row index;
the next release, Hive Metastore as a catalog.
Next: `R17`, `R18` and `R14` – see [the plan](#the-plan).

## Personas

| | Persona | What they own | What they ask the tool |
|---|---|---|---|
| **DE** | Data engineer | Pipelines that write to tables | Did my write do what I expected? Why is this table degrading? |
| **PE** | Platform engineer | The lakehouse and its storage bill | Which tables are unhealthy? What is wasted storage costing? Is maintenance actually running? |
| **AE** | Analytics engineer | Transformations and models built on tables | How is this table partitioned and sorted? Will filtering on this column help? |
| **DC** | Data consumer | Nothing – reads what others produce | What tables exist? What is in them? How fresh are they? |

`DE` is the primary persona and the one the MVP is designed around. `PE` is served next, and is
where the tool becomes something an organisation adopts rather than an individual. `AE` is served
largely by the same read commands. `DC` is served incidentally – most data consumers live in
notebooks and BI tools rather than terminals, so this persona shapes defaults (readable output,
sensible summaries) rather than driving features of its own.

---

## Use cases – read path

Read commands never modify a table. The **Reads** column says how deep into the metadata tree a
command has to go, which is what determines whether it answers in milliseconds or minutes.

| ID | Use case | Personas | Reads | When |
|---|---|---|---|---|
| **R1** | **Browse the catalog.** List namespaces (including nested ones), tables and views; filter by pattern. | all | catalog | 0.1 |
| **R2** | **Describe logical shape.** Schema with field IDs, types, nullability, docs and identifier fields; current partition spec; sort order; table properties. | all | metadata | 0.1 |
| **R3** | **Describe physical shape.** Format version, location, uuid, last updated, snapshot and ref counts, and the current snapshot with the file, record and byte totals Iceberg keeps in its summary. Manifest count and metadata file size cost a level deeper and are not part of the metadata-only answer. | DE, PE | metadata | 0.1 |
| **R4** | **Snapshot history.** Timeline of snapshots: operation, timestamp, parent, rows and files added or removed, writing engine, and which refs point at it. | DE, PE | metadata | 0.1 |
| **R5** | **List refs.** Branches and tags with their target snapshot and retention settings. | DE | metadata | 0.1 |
| **R6** | **File statistics.** File count, total size, size distribution (min / p50 / p95 / max), breakdown by format. Surfaces the small-file tail. | DE, PE | manifest lists | 0.1, per partition |
| **R7** | **Partition statistics.** Per-partition file count, record count, bytes and delete count; skew between partitions; files still written under a non-current spec. Restrictable to a subset of partitions. | DE, AE | manifests | 0.1 |
| **R8** | **Column statistics.** Per-column null counts, value counts, size on disk, and min/max bounds; distinct-value estimates where a Puffin sketch exists. | AE, DE | manifests | later |
| **R9** | **Diagnose.** Check the table against the thresholds it declares in its own properties, and report where it does not conform – with the evidence, the property the threshold came from, the impact, and the fix. Designed in [diagnostics.md](diagnostics.md). | DE, PE | manifests | for scripts |
| **R10** | **Write-pattern analysis.** Over the last N days: commits per day, operation mix, rows and bytes per commit, files added per commit, writing engines, time-of-day distribution. Answers "how is this table actually being written?" | DE, PE | metadata | for scripts |
| **R11** | **Delete-file analysis.** Position deletes vs equality deletes vs deletion vectors; delete-to-data ratio; which data files carry the most deletes; accumulation of unmerged deletes. | DE, PE | manifests | later |
| **R12** | **Snapshot diff.** Between two snapshots or refs: files added and removed, row deltas, partitions touched. For incident forensics. | DE | manifests | 0.1, one commit |
| **R13** | **Offline inspection.** Read a table directly from a `metadata.json` path with no catalog involved – for when the catalog is unavailable or all you have is a storage path. | DE, PE | metadata | 0.1 |
| **R14** | **Query pruning simulation.** Given a predicate over columns (`id = 157 and event_time >= X and event_type in ('a', 'b')`), walk it through every stage of data skipping and show what survives each: manifests by the partition summaries in the manifest list, files by their partition values and column bounds, then, inside each Parquet file left, row groups by their statistics, dictionaries and bloom filters, and pages by the column index. The answer is the list of files and row groups a reader would open. Engines agree on the first stages, which are Iceberg's own evaluators, and differ inside the file, where each has its own reader: what is shown is what Iceberg's and parquet-java's readers would do, and where engines are known to differ is said. Answers "will filtering on this column actually help, and did I lay the table out for it?" | AE, DE | manifests, footers | next |
| **R15** | **File internals.** Inspect a single Parquet file (row groups, column chunks, encodings, compression, page statistics), ORC file (stripes, columns, encodings, streams, the row index) or Puffin file (blob types, referenced fields, sketch contents). | DE | data files | 0.1; ORC 0.2 |
| **R16** | **Orphan file report.** List files under the table location that no retained snapshot references, with an age threshold. Reports only; deleting is a separate operation. | PE | storage listing | 0.1, a report |
| **R17** | **Health overview.** The first thing an engineer looks at when a table misbehaves: its shape in a screen, and where it is out of balance – file sizes against `write.target-file-size-bytes`, the small-file tail, files whose bounds overlap on the sort columns (a sort order not kept), skew between partitions and between files, metadata growing (`metadata.json` size, manifests per snapshot, snapshots retained). Distributions and signals are shown as facts; a verdict only against a threshold the table has – its own property or its format's default – which is `R9`'s rule. Each format has a health of its own, in its own terms ([architecture.md](architecture.md), decision 14). | DE, PE | manifests | a prototype in `explore` |
| **R18** | **Time travel.** Browse the table as of a snapshot, a timestamp or a ref – partitions, files, manifests and metrics as they were – not only list the snapshots. The schema is the one the snapshot was written with. | DE | manifests | next |

## Use cases – write path

Write commands are grouped by what they actually do, because the three kinds differ in how
reversible they are. A **metadata commit** can be undone – the previous metadata document still
exists. **File deletion** cannot. **Data rewriting** additionally needs an execution engine, which
is the one capability this tool may reasonably lack.

| ID | Use case | Kind | Personas | Order |
|---|---|---|---|---|
| **W1** | **Ref management.** Create, drop and fast-forward branches and tags. | metadata commit | DE | first |
| **W2** | **Rollback.** Move a ref back to an earlier snapshot. | metadata commit | DE | first |
| **W3** | **Table properties.** Set and unset table properties. | metadata commit | DE, PE | first |
| **W4** | **Expire snapshots.** Drop snapshots past a retention policy, and optionally delete the files that become unreachable. | metadata commit + file deletion | PE | second |
| **W5** | **Rewrite manifests.** Recluster manifests to reduce the metadata scanned per query. Moves no data. | metadata commit | PE | first |
| **W6** | **Remove orphan files.** Delete the unreachable files identified by R16. | file deletion | PE | second |
| **W7** | **Rewrite data files.** Combine small data files into larger ones. | data rewrite | DE, PE | third |
| **W8** | **Rewrite position delete files.** Fold position deletes and deletion vectors back into their data files. | data rewrite | DE, PE | third |
| **W9** | **Copy table.** Copy a whole table, or a subset of partitions, to a new table. | data rewrite | DE | later |
| **W10** | **Table DDL.** Create tables; evolve schema and partition spec. | metadata commit | DE | later |

---

## Cross-cutting requirements

Not features to schedule, but properties every command must have, because retrofitting them is
expensive.

- **`--json` on every command meant for a script.** Human-readable output is the default;
  machine-readable output is what lets the tool be called from Airflow, CI and alerting. It comes
  with the first such command – 0.1 is `explore`, and four commands that print what it shows.
- **`--dry-run` on every write command, and never writing without an explicit intent.** Anything
  that deletes files states what it would delete and requires confirmation.
- **Catalog profiles in a config file.** Connection details are named once, not passed on every
  invocation. Built: `~/.config/txd/catalogs.yaml` and `-c <name>`
  ([usage.md](usage.md#the-catalogs-file)).
- **Meaningful exit codes.** `diagnose` can fail a CI job when a table is unhealthy.
- **Read-only by default.** The tool must be safe to point at production before it is trusted to
  change anything there.

## Non-goals

- **Not a query engine, and no embedded one.** DuckDB, Polars and DataFusion already do this well.
  The domain here is metadata, health and maintenance – not `SELECT`. Integration runs the other
  way: structured output that those tools consume.
- **Not a catalog server.** It connects to catalogs; it does not become one.
- **Not a web UI.** Terminal first, and interactive there: `explore` is a TUI (see
  [tui.md](tui.md)). A browser will not follow.
- **Not a replacement for Spark or Flink for data rewriting.** Operations that need an execution
  engine are the last tier deliberately, and may delegate rather than reimplement.

---

## The plan

**The read path grows in `explore`**, not in commands: the CLI keeps `ls`, `describe`, `snapshots`
and `refs`, and the reads are walked in the tree instead ([architecture.md](architecture.md),
decision 11).

**0.1 – `explore` against a real lakehouse.** An Iceberg table in a REST catalog, its data in
Parquet on S3, reached the way a company reaches it, Lakekeeper first:

- the reads marked 0.1 above, on tables of a million files in a few seconds and a few dozen MiB
  (decision 6), and any table by its directory or metadata file, local or in S3, with no catalog;
- named catalogs in a config file, their secrets from the environment, never the command line;
- catalog authentication with Iceberg's own `rest.auth.type` managers – none, basic, a bearer
  token, OAuth2 client credentials, AWS SigV4 – checked before connecting and kept valid for a long
  session;
- the table's files read with credentials the catalog vends, renewed before they expire, or with
  the client's own keys – a profile signed in to with `aws sso login` or `aws login` among them;
- an archive per platform, with its own Java runtime, on GitHub Releases, and a Homebrew tap
  ([releasing.md](releasing.md));
- proven on a real stack: Lakekeeper behind Keycloak on EC2, tables in S3, explored from a laptop
  – real STS, IAM, latency and a network between the two
  ([dev/lakekeeper-aws](../dev/lakekeeper-aws/README.md)); 0.1.1 passed its checks there on
  13 December 2026, all but the run with no AWS keys of the laptop's own, added since.

**0.2 – ORC data files** ([#6](https://github.com/Visorgood/txd/issues/6)): an Iceberg table
migrated from Hive holds ORC. A data file opens onto its stripes, a stripe onto its columns, a
column onto its streams and row index, and the Check tab sets the tail against the table's
metrics.

**Hive Metastore as a catalog** ([#9](https://github.com/Visorgood/txd/issues/9)): Iceberg's tables
in a metastore of Hive 2.x to 4.x, over Thrift, without authentication. Hive's own tables (Parquet,
ORC) and Kerberos come later.

**Next – three reads in `explore`**, in this order: `R17` health, because it is the first screen
an engineer wants when a table misbehaves; `R18` time travel, the cheapest of the three, since
every read starts from one `TableContext`, which would start from the snapshot asked for instead
of the current one; then `R14`, the pruning walk down to row groups. Beside them: remote signing,
how partial permissions show, and the cost of each read over S3.

**For scripts.** `--json`, `diagnose` (`R9`, designed in [diagnostics.md](diagnostics.md)) with
exit codes a CI job can fail on, `R10`'s write patterns, and the commands of [cli.md](cli.md) as
scripts need them. Also **server-side scan planning** (Iceberg 1.11's `/v1/.../plan` endpoint):
the catalog plans the scan and returns filtered scan tasks instead of the tool fanning out over
manifests – minutes into seconds on `R7`, `R8` and `R14`.

**Writes, in order of how reversible they are.** First the metadata commits – `W1`, `W2`, `W3`,
`W5` – which can be undone. Then file deletion, `W4` and `W6`, once the reporting that justifies
it is trusted. Then `W7` and `W8`, which need an execution engine; the tool must still run without
one. `W9` and `W10` later.

**Later.** Catalog-wide diagnosis across many tables, a container image so the tool drops into
Airflow and Dagster as a step, OpenTelemetry export from `diagnose`; a `.deb`. GraalVM
native-image only as an experiment –
Hadoop, the AWS SDK and Iceberg lean on reflection, and a TUI gains little from a faster start.

## Watching

Not scheduled – direction the ecosystem is moving, tracked so the design does not preclude it.

- **File Format API** (shipped in Iceberg 1.11.0) makes file formats pluggable. Consequence today:
  treat `FileFormat` as an open set, never a closed `parquet | orc | avro`, and keep
  format-specific work (`R15`) in a plugin rather than a branch in the core.
- **Vortex** – [PR #15915](https://github.com/apache/iceberg/pull/15915) is open, not merged,
  blocked on how Iceberg should admit new formats. Until it lands, `vortex` is not a legal
  `file_format`, so there is nothing to support. Revisit when it merges. Lance follows for
  AI/ML workloads.
- **Arrow** – not used internally: the data here is metadata rows, and Arrow Java's off-heap
  allocators buy nothing for that. Possible later as an output codec, behind the same pluggable
  interface as NDJSON.
