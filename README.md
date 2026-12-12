# txd

**Table exploration & diagnostics.** A command-line tool for inspecting, diagnosing and
maintaining Apache Iceberg tables.

Working with Iceberg today means hand-writing queries against metadata tables or calling Spark
procedures one at a time, every time. `txd` turns those recurring questions into
commands: navigate a catalog, inspect a table's logical and physical shape, find out why it is
slow or expensive, and fix it.

**Status:** in development. `ls`, `describe`, `snapshots`, `refs` and `explore`, a terminal UI
that walks a table down to its column chunks, work against Hadoop and REST catalogs and against a
table found by its path, locally or in S3. The rest of this document defines what the tool is
meant to do, so that design decisions can be checked against it.

## Install

```bash
brew install visorgood/tap/txd
txd --version
```

Homebrew brings Java 21 with it. Without Homebrew: download `txd-<version>.zip` from the
[releases](https://github.com/Visorgood/txd/releases), unpack it, and run `bin/txd` with Java 21 —
on the `PATH`, or named by `JAVA_HOME`. Newer JDKs are not supported: Iceberg's Hadoop libraries
break on them. Catalogs are named in `~/.config/txd/catalogs.yaml` ([docs/cli.md](docs/cli.md)),
and then:

```bash
txd explore              # the default catalog
txd explore -c lake      # another one
txd explore /tmp/wh      # a warehouse directory, or a table's, with no catalogs file at all
```

---

## Personas

| | Persona | What they own | What they ask the tool |
|---|---|---|---|
| **DE** | Data engineer | Pipelines that write to tables | Did my write do what I expected? Why is this table degrading? |
| **PE** | Platform engineer | The lakehouse and its storage bill | Which tables are unhealthy? What is wasted storage costing? Is maintenance actually running? |
| **AE** | Analytics engineer | Transformations and models built on tables | How is this table partitioned and sorted? Will filtering on this column help? |
| **DC** | Data consumer | Nothing — reads what others produce | What tables exist? What is in them? How fresh are they? |

`DE` is the primary persona and the one the MVP is designed around. `PE` is served next, and is
where the tool becomes something an organisation adopts rather than an individual. `AE` is served
largely by the same read commands. `DC` is served incidentally — most data consumers live in
notebooks and BI tools rather than terminals, so this persona shapes defaults (readable output,
sensible summaries) rather than driving features of its own.

---

## Use cases — read path

Read commands never modify a table. The **Reads** column says how deep into the metadata tree a
command has to go, which is what determines whether it answers in milliseconds or minutes.

| ID | Use case | Personas | Reads | Tier |
|---|---|---|---|---|
| **R1** | **Browse the catalog.** List namespaces (including nested ones), tables and views; filter by pattern. | all | catalog | v0.1 |
| **R2** | **Describe logical shape.** Schema with field IDs, types, nullability, docs and identifier fields; current partition spec; sort order; table properties. | all | metadata | v0.1 |
| **R3** | **Describe physical shape.** Format version, location, uuid, last updated, snapshot and ref counts, and the current snapshot with the file, record and byte totals Iceberg keeps in its summary. Manifest count and metadata file size cost a level deeper and are not part of the metadata-only answer. | DE, PE | metadata | v0.1 |
| **R4** | **Snapshot history.** Timeline of snapshots: operation, timestamp, parent, rows and files added or removed, writing engine, and which refs point at it. | DE, PE | metadata | v0.1 |
| **R5** | **List refs.** Branches and tags with their target snapshot and retention settings. | DE | metadata | v0.1 |
| **R6** | **File statistics.** File count, total size, size distribution (min / p50 / p95 / max), breakdown by format. Surfaces the small-file tail. | DE, PE | manifest lists | v0.1 |
| **R7** | **Partition statistics.** Per-partition file count, record count, bytes and delete count; skew between partitions; files still written under a non-current spec. Restrictable to a subset of partitions. | DE, AE | manifests | v0.1 |
| **R8** | **Column statistics.** Per-column null counts, value counts, size on disk, and min/max bounds; distinct-value estimates where a Puffin sketch exists. | AE, DE | manifests | v0.2 |
| **R9** | **Diagnose.** Check the table against the thresholds it declares in its own properties, and report where it does not conform — with the evidence, the property the threshold came from, the impact, and the fix. Designed in [docs/diagnostics.md](docs/diagnostics.md). | DE, PE | manifests | v0.1 |
| **R10** | **Write-pattern analysis.** Over the last N days: commits per day, operation mix, rows and bytes per commit, files added per commit, writing engines, time-of-day distribution. Answers "how is this table actually being written?" | DE, PE | metadata | v0.1 |
| **R11** | **Delete-file analysis.** Position deletes vs equality deletes vs deletion vectors; delete-to-data ratio; which data files carry the most deletes; accumulation of unmerged deletes. | DE, PE | manifests | v0.2 |
| **R12** | **Snapshot diff.** Between two snapshots or refs: files added and removed, row deltas, partitions touched. For incident forensics. | DE | manifests | v0.2 |
| **R13** | **Offline inspection.** Read a table directly from a `metadata.json` path with no catalog involved — for when the catalog is unavailable or all you have is a storage path. | DE, PE | metadata | v0.1 |
| **R14** | **Query pruning simulation.** Given a predicate over columns (`id = 157 and event_time >= X and event_type in ('a', 'b')`), walk it through every stage of data skipping and show what survives each: manifests by the partition summaries in the manifest list, files by their partition values and column bounds, then, inside each Parquet file left, row groups by their statistics, dictionaries and bloom filters, and pages by the column index. The answer is the list of files and row groups a reader would open. Engines agree on the first stages, which are Iceberg's own evaluators, and differ inside the file, where each has its own reader: what is shown is what Iceberg's and parquet-java's readers would do, and where engines are known to differ is said. Answers "will filtering on this column actually help, and did I lay the table out for it?" | AE, DE | manifests, footers | after MVP |
| **R15** | **File internals.** Inspect a single Parquet file (row groups, column chunks, encodings, compression, page statistics) or Puffin file (blob types, referenced fields, sketch contents). | DE | data files | v0.3 |
| **R16** | **Orphan file report.** List files under the table location that no retained snapshot references, with an age threshold. Reports only; deleting is a separate operation. | PE | storage listing | v0.2 |
| **R17** | **Health overview.** The first thing an engineer looks at when a table misbehaves: its shape in a screen, and where it is out of balance — file sizes against `write.target-file-size-bytes`, the small-file tail, files whose bounds overlap on the sort columns (a sort order not kept), skew between partitions and between files, metadata growing (`metadata.json` size, manifests per snapshot, snapshots retained). Distributions and signals are shown as facts; a verdict only against a threshold the table has — its own property or Iceberg's default — which is `R9`'s rule. | DE, PE | manifests | after MVP |
| **R18** | **Time travel.** Browse the table as of a snapshot, a timestamp or a ref — partitions, files, manifests and metrics as they were — not only list the snapshots. The schema is the one the snapshot was written with. | DE | manifests | after MVP |

## Use cases — write path

Write commands are grouped by what they actually do, because the three kinds differ in how
reversible they are. A **metadata commit** can be undone — the previous metadata document still
exists. **File deletion** cannot. **Data rewriting** additionally needs an execution engine, which
is the one capability this tool may reasonably lack.

| ID | Use case | Kind | Personas | Tier |
|---|---|---|---|---|
| **W1** | **Ref management.** Create, drop and fast-forward branches and tags. | metadata commit | DE | v0.2 |
| **W2** | **Rollback.** Move a ref back to an earlier snapshot. | metadata commit | DE | v0.2 |
| **W3** | **Table properties.** Set and unset table properties. | metadata commit | DE, PE | v0.2 |
| **W4** | **Expire snapshots.** Drop snapshots past a retention policy, and optionally delete the files that become unreachable. | metadata commit + file deletion | PE | v0.3 |
| **W5** | **Rewrite manifests.** Recluster manifests to reduce the metadata scanned per query. Moves no data. | metadata commit | PE | v0.2 |
| **W6** | **Remove orphan files.** Delete the unreachable files identified by R16. | file deletion | PE | v0.3 |
| **W7** | **Rewrite data files.** Combine small data files into larger ones. | data rewrite | DE, PE | v0.4 |
| **W8** | **Rewrite position delete files.** Fold position deletes and deletion vectors back into their data files. | data rewrite | DE, PE | v0.4 |
| **W9** | **Copy table.** Copy a whole table, or a subset of partitions, to a new table. | data rewrite | DE | later |
| **W10** | **Table DDL.** Create tables; evolve schema and partition spec. | metadata commit | DE | later |

---

## Cross-cutting requirements

These are not features to be scheduled — they are properties every command must have from the
first release, because retrofitting them is expensive.

- **`--json` on every command.** Human-readable output is the default; machine-readable output is
  what lets the tool be called from Airflow, CI and alerting. A tool without it stays a toy. Not
  in the MVP, which is `explore` alone; it comes with the first command meant for a script.
- **`--dry-run` on every write command, and never writing without an explicit intent.** Anything
  that deletes files states what it would delete and requires confirmation.
- **Catalog profiles in a config file.** Connection details are named once, not passed on every
  invocation. Built: `~/.config/txd/catalogs.yaml` and `-c <name>` ([docs/cli.md](docs/cli.md)).
- **Meaningful exit codes.** `diagnose` can fail a CI job when a table is unhealthy.
- **Read-only by default.** The tool must be safe to point at production before it is trusted to
  change anything there.

## Non-goals

- **Not a query engine, and no embedded one.** DuckDB, Polars and DataFusion already do this well.
  The domain here is metadata, health and maintenance — not `SELECT`. Integration runs the other
  way: structured output that those tools consume.
- **Not a catalog server.** It connects to catalogs; it does not become one.
- **Not a web UI.** Terminal first, and interactive there: `explore` is a TUI (see
  [docs/tui.md](docs/tui.md)). A browser will not follow.
- **Not a replacement for Spark or Flink for data rewriting.** Operations that need an execution
  engine are the last tier deliberately, and may delegate rather than reimplement.

---

## Roadmap

**Since 2026-12-11 the read path grows in `explore`**, not in commands: the CLI keeps `ls`,
`describe`, `snapshots` and `refs`, and the reads below are walked in the tree instead
([docs/architecture.md](docs/architecture.md), decision 11). `R6`, `R7`, `R15` and `R16` (as a
report) and `R12` for one commit are there already, and `R13`: any command, `explore` included,
takes a table's directory or metadata file, local or in S3, instead of a catalog (decision 12).
A table of a million files explores in a few seconds and a few dozen MiB (decision 6).

**MVP — `explore` against a real lakehouse.** An Iceberg table in a REST catalog, its data in
Parquet on S3, reached the way a company reaches it: Lakekeeper first. In order:

1. ✅ **Named catalogs in a config file**, so a catalog is named once and its secrets come from the
   environment, never from the command line (cross-cutting requirement; the file's name and
   contents are decision 4 in [docs/architecture.md](docs/architecture.md)).
2. ✅ **Catalog authentication**: no auth, a bearer token, OAuth2 client credentials (Keycloak in
   front of Lakekeeper), AWS SigV4 (Glue's and S3 Tables' REST endpoints) — Iceberg's own
   `rest.auth.type` managers, named in a profile, checked before connecting, and kept valid for a
   long session.
3. ✅ **Access to the table's files**: vended credentials finished — renewed before they expire,
   where the catalog serves a refresh endpoint — and static keys of the client's own, with nothing
   delegated.
4. **Releases an engineer can install**: a tagged build, its archive on GitHub Releases, and a
   Homebrew tap whose formula depends on Java 21 — one archive for every platform, since the
   tool is a JVM application. The distribution keeps nothing it does not use, as long as cutting
   costs nothing else. The repository turns public before the first release. Built: the
   workflows, the formula and `txd --version` ([docs/releasing.md](docs/releasing.md)); the
   first release is a tag away.
5. **Proven on a real stack**, once the above is built: Lakekeeper in Docker on a small EC2
   instance, a bucket in S3 and a couple of tables, explored from a laptop — real STS, IAM,
   latency and network between the two.

Out of scope for the MVP: `--json`, and every command but `explore` (`ls`, `describe`,
`snapshots` and `refs` stay as they are). Soon after it: AWS SSO profiles (the SDK's `sso` and
`ssooidc` modules are not in the build), remote signing, how partial permissions show (when met
in practice), and the cost of each read over S3 (threads for I/O, the manifest cache).

**After the MVP — three reads in `explore`**, in this order: `R17` health, because it is the
first screen an engineer wants when a table misbehaves; `R18` time travel, the cheapest of the
three, since every read starts from one `TableContext`, which would start from the snapshot asked
for instead of the current one; then `R14`, the pruning walk down to row groups.

**Releases, later.** Archives with a JDK of their own, built by jlink per platform, so nothing
has to be installed first; a `.deb` attached to each release, and an apt repository if asked
for; GraalVM native-image only as an experiment — Hadoop, the AWS SDK and Iceberg lean on
reflection, and a TUI gains little from a faster start.

**v0.1 — read-only inspection.** `R1`–`R7`, `R9`, `R10`, `R13`. Hadoop and REST catalogs, JSON
output, profiles. No writes at all: the tool has to be indispensable at reading before it earns
the right to change anything.

These ten commands are less work than they look. They are projections over one loaded metadata
graph, so the marginal cost of each after the first three is small — most of the effort is in the
catalog connection, the metadata reader, and the output layer, all of which they share.

**v0.2 — first writes and deeper reads.** `R8`, `R11`, `R12`, `R16` plus the metadata-commit tier
`W1`, `W2`, `W3`, `W5`. Every one of these writes is reversible, which is what makes them the
right place to start.

Also **server-side scan planning** (Iceberg 1.11's `/v1/.../plan` endpoint): let the catalog plan
the scan and return filtered scan tasks instead of fanning out over manifests ourselves. It turns
minutes into seconds on `R7`, `R8` and `R14` — and the Java client already exists, while
iceberg-go has no support for it at all.

**v0.3 — file deletion.** `R15`, `W4`, `W6`. Irreversible operations
arrive only once the reporting that justifies them is trusted.

**v0.4 — engine-backed maintenance.** `W7`, `W8`. Requires an execution capability; the design has
to allow the tool to run without one.

**Later.** `W9`, `W10`, catalog-wide diagnosis across many tables at once, a container image
so the tool drops into Airflow and Dagster as a step, and OpenTelemetry export from `diagnose` so
`PE` can run it as a fleet health exporter rather than a command.

## Watching

Not scheduled — direction the ecosystem is moving, tracked so the design does not preclude it.

- **File Format API** (shipped in Iceberg 1.11.0) makes file formats pluggable. Consequence today:
  treat `FileFormat` as an open set, never a closed `parquet | orc | avro`, and keep
  format-specific work (`R15`) in a plugin rather than a branch in the core.
- **Vortex** — [PR #15915](https://github.com/apache/iceberg/pull/15915) is open, not merged,
  blocked on how Iceberg should admit new formats. Until it lands, `vortex` is not a legal
  `file_format`, so there is nothing to support. Revisit when it merges. Lance follows for
  AI/ML workloads.
- **Arrow** — not used internally: the data here is metadata rows, and Arrow Java's off-heap
  allocators buy nothing for that. Possible later as an output codec, behind the same pluggable
  interface as NDJSON.

---

## Licence

Copyright 2026 Viacheslav Inozemtsev. Licensed under the [Apache License 2.0](LICENSE) — the
same licence as Apache Iceberg itself. Redistributions must keep the attribution in [NOTICE](NOTICE).

Apache®, Apache Iceberg™ and the Apache Iceberg logo are trademarks of
[The Apache Software Foundation](https://apache.org). This project is an independent tool for
working with Apache Iceberg tables; it is not affiliated with, endorsed by, or sponsored by the
Apache Software Foundation.
