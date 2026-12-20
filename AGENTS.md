# AGENTS.md

Context for AI coding agents working in this repository. For what the product is meant to do,
read `README.md` first – what the tool is – then `docs/roadmap.md`, which defines the personas, the
use cases and the plan, and `docs/usage.md`, what works today.

This file is young and deliberately incomplete. Conventions get added here as they are decided,
not invented ahead of time.

## Project

`txd` – table exploration & diagnostics – explores and diagnoses lakehouse tables in the
terminal: Apache Iceberg with Parquet or ORC, so far. Read-only; writes are planned
(`docs/roadmap.md`).

**Renamed from `iceberg-doctor` on 2026-12-11.** The ASF trademark policy does not allow Apache
product names inside a third-party product's name, so "Iceberg" cannot be in ours; it appears in
descriptions only, as what the tool works with. Commits before that date use the old name, and
the root package was `io.github.visorgood.icebergdoctor`.

**Current status: a working read path, and a TUI over it.** Four commands are implemented –
`ls` (`R1`/`R2`), `describe` (`R3`), `snapshots` (`R4`) and `refs` (`R5`) – over `HadoopCatalog`,
REST catalogs and Hive Metastore, and no more are planned for now: **the read path grows in `explore`**
(`docs/architecture.md`, decision 11). `explore` walks the same reads interactively and goes
below `metadata.json`: the live files of the current snapshot with their metrics and the deletes
that apply to them (`R6`), grouped into partitions (`R7`); each snapshot with the files it
changed (`R12` for one commit); the manifests; what `metadata.json` keeps of the past; the
location against the metadata – orphans and missing files (`R16`, a report); and a Parquet file's
footer down to the page index, or an ORC file's tail down to the row index, checked against what
the table records (`R15`). Each table opens on its **health** (`R17`, a prototype; decision 14):
its file sizes against what it declares, and findings, each against a threshold the table sets
or Iceberg's default. Every command takes
a table by path instead of a catalog – its directory or a metadata file, local or in S3 (`R13`,
decision 12). A table of a million files is explored without holding them: partitions are summed,
a partition's files and a file's metrics are read when selected, and the TUI draws only what is
in view, with `/` to search the tree (decision 6). The CLI prints the panels the TUI shows
(decision 7), so a format writes them once. Catalogs are named once in
`~/.config/txd/catalogs.yaml` and chosen with `-c` (decision 4), with the authentication a hosted
REST catalog asks for. A release is a tag (`docs/releasing.md`). 486 tests.
Everything else in `docs/roadmap.md` is still unbuilt – check before referring to a module.

**The source is eight sbt modules** (`docs/architecture.md`, decision 9), under
`modules/<name>/src/`: one per family of dependencies, and `explore` for the TUI's runtime.
Dependencies point one way: `core` ← the implementations ← `app`, and `core` ← `explore` ← `app`.
No implementation depends on another, nor on `explore` – except in its tests, which walk its tree
and read its panels as text.

| Module | Package | What lives there |
|---|---|---|
| `core` | `io.github.visorgood.txd` | The model, and the contract by which a format shows itself. One file per axis: `Catalog.scala`, `Table.scala`, `File.scala`, `Storage.scala`; `Registry.scala` holds the `Registry` of implementations and the `Session`; `LocalStorage.scala`, the local store, on `java.nio`; `Path.scala`, the catalog that is one table found by path (`PathConnector`, R13). `Navigation.scala`: the protocol every format's tree implements (`Node`, `Source`, `Loads`) and the catalog's own nodes. `Tab.scala` (what a panel shows, as values), `Panels.scala` (shared panel pieces), `Health.scala` (a table's health in the tool's own nouns: `Finding`, `Threshold`, `CheckResult`, `SizeBands`, `SizeSketch` and `Bars`, and `HealthPanels` – the index, a tab's details, bars; decision 14), `Render.scala` (the text of `ls` and of failures), `Failure.scala` (exceptions in the user's terms, translated by each module). No library at all. Its surface is settled (decision 10): traits grow by methods with defaults, values by a `properties` map. |
| `explore` | `….txd.explore` | The TUI's runtime, which no format needs: `Explorer.scala` (state and `update`, pure), `Explore.scala` (the loop, on Cats Effect and fs2), `View.scala` (a panel's layout at a width, pure, a line at a time on demand; `View.text`, a panel as the CLI prints it), `Last.scala` (the memo of the last few answers, which keeps a frame from rebuilding a panel). No TamboUI. |
| `iceberg` | `….txd.iceberg` | Split by purity. The reads, one object each, are the only code that reads a table's files: `MetadataReads` (description, history, refs – over metadata already in memory), `ManifestReads`, `PartitionReads`, `StorageReads`, `PuffinReads`. Each takes a `TableContext`, built once per opened table (its metadata, every schema's columns by id, the worker pool). `Decode` is the one place Iceberg's Java values become the model, every nullable getter through `Option`; pure cores sit in the model (`StorageReport.compare`, `PartitionTotals`). `Iceberg.scala` builds and lists catalogs. `Model.scala` and the panels import no Iceberg type (one exception: `IcebergPanels` matches `DataOperations` names). `Catalogs.scala`, `FileIOStorage.scala` and `IcebergPath.scala` build or implement Iceberg's interfaces – the last loads a table found by path. `Model.scala` (Iceberg's own types), `Catalogs.scala` (Hadoop and REST connectors; `RestAuth` and `RestAccess`, the REST strategies, chosen from a reference's properties), `IcebergTree.scala` (the table format and its nodes), `IcebergPanels.scala` (the table and its files), `MetadataPanels.scala` (snapshots, manifests, metadata history, storage), `PuffinTree.scala` (Puffin as a file format: statistics files, deletion vectors), `HealthReads.scala` (a table's health, R17: the thresholds from Iceberg's own constants, the facts of `metadata.json` and the manifest list, `expire_snapshots` applied and never committed, and the counter the planning pass adds each data file to), `HealthChecks.scala` (the checks, pure, and the tab that tells each), `HealthTabs.scala` (Summary, Metadata, Data, Partitioning, Sorting, Deletes, History), `IcebergFailures.scala`, `FileIOStorage.scala` (a table's FileIO as a `Storage`, and a `Storage` as a read-only `FileIO`), `IcebergPath.scala` (a table with no catalog: which metadata file is current, opened with `StaticTableOperations`). |
| `parquet` | `….txd.parquet` | `Parquet.scala`, the only place that calls parquet-hadoop; `ParquetTree.scala` (the file format and its nodes); `ParquetPanels.scala`. Knows no table format. |
| `orc` | `….txd.orc` | `Orc.scala`, the only place that calls orc-core (`nohive`): the tail, a stripe's footer and row index, and `OneFile`, a Hadoop `FileSystem` of one file over `Storage`; `OrcTree.scala` (the file format and its nodes: stripes, then columns); `OrcPanels.scala`. Three loads, each read when shown: the tail; a stripe's footer; one column's row index in a stripe (`RowIndexSource`). Bytes that do not parse are `Corrupt`, the store's failures stay the store's. Knows no table format: ORC has no field id, so the table format names the type attribute it keeps them in (`FileHints.properties`, key `orc.field-id-attribute`; Iceberg's `iceberg.id`). |
| `hive` | `….txd.hive` | `Hms.scala`, Hive Metastore's Thrift API by hand (`HmsClient`: databases, table names, tables; the `_req` calls, then the old ones where a metastore does not know them); `HiveCatalog.scala` (`HiveConnector`, `HiveConnection`, `HiveFailures`). Hands an Iceberg table's `metadata_location` over as a `LocatedTableRef`; knows no table format beyond the two parameters Iceberg writes. Tests run Hive 4.1's own generated server (`Metastore`, test scope). |
| `aws` | `….txd.aws` | `AwsFailures.scala` (a SigV4 catalog's missing keys told from storage's by the signer's frames; a sign-in profile with no session told which command starts one); `S3Storage.scala`, the S3 `StorageProvider` over `S3FileIO`, for a table by path; the AWS SDK – with its SSO, SSO-OIDC and Sign-In modules, for the profiles people sign in to – and iceberg-aws. |
| `app` | `….txd.app` | `Main.scala` (resolves the catalog the command line names, then runs), `Cli.scala` (`Target`: a location or a name; `Invocation[C]`, mapped from a `Target` to a `CatalogRef`), `CatalogsFile.scala` (the catalogs file: YAML's node tree into catalogs, every problem at once, references read for the one used), `Tui.scala` (the only place that imports TamboUI), `Modules.scala` (the composition root: every implementation in this build). |

**A production catalog: credentials, built (decision 4).** A catalog is named once in the
catalogs file (`CatalogsFile`, in `app`) and its secrets are references there. In `iceberg`,
`RestConnector` chooses two strategies from a reference's properties: `RestAuth` (`CatalogAuth`) –
none, basic, a bearer token, OAuth2 client credentials, SigV4 – and `RestAccess`
(`AccessDelegation`) – vended credentials, which Iceberg renews where the catalog says how, or the
client's own keys. Each names what it is missing before a request is sent. Still to come: remote
signing, and what partial permissions look like. Without a catalog, a table is read by path
(`R13`): `PathConnector` comes before `HadoopCatalog`, and S3 is then reached with the client's
own keys – the SDK's default chain, SSO and `aws login` profiles included.

## Toolchain

| | Version | Pinned in |
|---|---|---|
| Scala | 3.10.1 | `build.sbt` |
| sbt | 2.1.2 | `project/build.properties` |
| JDK | 21 | `.java-version` (jenv) |

**Scala is on the `Next` line, not LTS, and that is deliberate.** The LTS line is 3.3 (nine
patches and still receiving them); `Next` minors move forward instead. Do not "fix" this by
dropping to 3.3.x. Do keep up with `Next`: 3.9 was abandoned after 3.9.0 with no patch at all,
so standing still on a `Next` minor means standing on an unmaintained one.

- Organisation / groupId: `io.github.visorgood`
- Root package: `io.github.visorgood.txd`, which is `core`'s; every other module has a
  subpackage of its own name
- Licence: Apache 2.0

**Do not bump the JDK.** 21 is deliberate: Apache Iceberg targets 11/17/21, and the Hadoop client
libraries needed for `HadoopCatalog` and S3A break on newer JDKs. A JDK 26 is present on the
development machine and must not be selected.

## Commands

```bash
sbt compile            # compile every module
sbt core/compile       # one module: core, explore, iceberg, parquet, orc, hive, aws, app
sbt test               # run AFFECTED tests only – sbt 2 delegates this to testQuick
sbt "testOnly *"       # run every test, in every module
sbt "iceberg/testOnly *"  # every test of one module
sbt "run ls /tmp/wh"   # run the application (the root delegates to app/run)
sbt stage              # the launcher, with its jre/: target/out/jvm/scala-3.10.1/txd/universal/stage/bin/txd
sbt app/Universal/packageBin  # the release archive, for this machine's platform: target/out/jvm/scala-3.10.1/txd/universal/txd-<version>.zip
sbt app/console        # REPL with the whole application on the classpath
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Warehouse /tmp/wh"  # the fixture warehouse, on disk
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.BigTable /tmp/big 1000000 5000 1000"  # a million files, metadata only
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.BigFile /tmp/bigfile 2048 16"  # one real 2 GiB Parquet file, 16 MiB row groups
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Lake /tmp/wh 20000"  # lake.pageviews into the warehouse: 20 000 real files, three months of history
sbt "app/Test/runMain io.github.visorgood.txd.app.OrcTable /tmp/wh"  # staging.events_orc into the warehouse: one ORC file of six stripes
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.ProductionTable /tmp/prod"  # prod.events, metadata only, written every way a production table is: for its health
sbt "app/Test/runMain io.github.visorgood.txd.app.ScaleBench /tmp/big/big/events"  # what exploring it costs; any table
sbt dependencyUpdates  # dependency versions vs the repositories – plugins are NOT covered
sbt scalafmtAll        # format every module's sources (build.sbt is excluded on purpose)
sbt scalafmtCheckAll   # fail instead of rewriting – for CI
```

## Design documents

- `README.md` – the product page: what txd is, install, a quick start, screenshots
  (`docs/images/`, rendered from `explore` running in tmux by `docs/images/render.py`; the demo by
  `demo.py`; the coverage card by `coverage.py`, from the axes in `docs/architecture.md`). Kept
  short; detail goes to `docs/`.
- `docs/usage.md` – the user's guide to what exists: naming a catalog, the catalogs file and
  authentication, `explore`'s tree and keys, the commands, errors, limits.
- `docs/roadmap.md` – personas, use cases (`R1`-`R18`, `W1`-`W10`), cross-cutting requirements,
  non-goals, the plan, and what is watched in the ecosystem.
- `docs/model.md` – the conceptual model: entities, attributes, actions, and the seam between
  the catalog plane and the table plane.
- `docs/diagnostics.md` – design of `diagnose` (`R9`), and the rule `explore`'s health (`R17`)
  follows: findings, their thresholds and where each came from.
- `docs/health.md` – every check of a table's health, by its name: what it measures, against
  which threshold and where that comes from, when it fires, why it matters, the fix, the query
  that verifies it. A new check is added there with its code.
- `docs/cli.md` – the command surface planned for scripts, and its output shapes. Read commands
  are named after Iceberg's metadata tables; write commands after Iceberg's operations.
- `docs/tui.md` – `explore`: why a TUI, why TamboUI and only its immediate mode, the libraries
  that were weighed, the rules the event loop keeps, how loads are keyed and panels are built.
- `docs/releasing.md` – a release is a tag: what the workflow does, the version from git, the
  Homebrew formula and the tap, what to do when a release fails.
- `dev/lakekeeper-aws/README.md` – a test stand on AWS: Lakekeeper behind Keycloak on one EC2
  instance, tables in S3 written by PyIceberg, and the checks to run on it with `txd`.
- `dev/hive-metastore/README.md` – a test stand on the laptop: Hive 4.1 and 3.1 metastores in
  Docker, the fixture warehouse's tables registered in them (`Register`), and the checks. Without
  Docker, `sbt "hive/Test/runMain io.github.visorgood.txd.hive.Metastore 9083"` runs the tests'
  metastore until stopped, and `Register` fills it the same way.
- `docs/architecture.md` – the axes the tool varies along (catalog, table format, file format,
  storage, scale), the seams between them, and the decisions that shape them; read before
  adding a format, a store or a catalog.

## Intended architecture

Decided in principle, not yet implemented. Treat as direction, not as fact on disk.

- **Iceberg Java `iceberg-core`** is the metadata layer. This is the project's main differentiator:
  the Java implementation is the reference one, so format v3 features (deletion vectors, row
  lineage, `variant` and geospatial types) are available here before they reach PyIceberg or
  iceberg-go. Prefer core APIs over reimplementing spec logic.
- **Typelevel stack** for the application layer: `cats`, `cats-effect`, `fs2`, `decline-effect`.
  **Introduce each piece only when a task needs it, never in advance.** Cats Effect was added and
  removed again on 2026-09-06: for listing a catalog it bought `Resource` over
  `scala.util.Using`, `traverse_` over `foreach` and an `IO.blocking` that guarded nothing,
  while making the code harder to read. Because learning is the point, applying a tool before
  the problem it solves exists is worse than not applying it – the tool becomes ritual instead
  of a decision. Concrete triggers to bring it back: `parTraverseN` with a `Semaphore` when
  `R6`/`R7` read hundreds of manifests against object storage; `Resource` when catalog, FileIO
  and an HTTP client have to nest; cancellation when a scan needs a timeout; `fs2` when a
  listing stops fitting in memory. Plain Scala and the standard library until then.
  **Cats Effect and fs2 returned on 2026-12-10, for `explore` only**, on the cancellation
  trigger: a load the user has walked away from has to stop, and a `Future` cannot be stopped.
  The one-shot commands stay plain Scala; `Main` enters the runtime for `explore` alone.
- **Catalogs**: Hadoop (filesystem) and REST first. Polaris, Lakekeeper, Unity, Nessie and
  Gravitino all speak the REST spec, so REST support covers all of them.
- The imperative Iceberg Java API is expected to be wrapped in a typed, `IO`-based facade written
  by hand. That wrapper is intentional, not accidental complexity – see below.

### Design constraints

**Generalised to every table format** (`docs/architecture.md`, decided 2026-12-11): each format
is modelled, shown and named in its own terms – nothing is translated into another format's –
and the axes (catalog, table format, file format, storage) are traits with one implementation per
case, wired in `app`'s `Modules`. The skeleton landed the same day. The constraints below describe
Iceberg, the one format implemented; read "Iceberg" in them as "the format at hand".

- **Command names are Iceberg names, spelled exactly.** Read commands take the names of Iceberg's
  metadata tables (`snapshots`, `manifests`, `files`, `partitions`, `refs`, `history`,
  `metadata_log_entries`); write commands take the names of its stored procedures
  (`expire_snapshots`, `rewrite_data_files`, `rewrite_manifests`, `rollback_to_snapshot`,
  `fast_forward`). Canonical spelling is Iceberg's `snake_case`, with `kebab-case` accepted as an
  alias. No friendlier synonyms – an alias has to be explained, translated in every remedy, and
  remembered as a second name. Only `catalogs`, `ls`, `describe`, `properties`, `commits`,
  `diagnose` and `diff` have no Iceberg counterpart; the last three are derived and say so.
- **Do not build a vocabulary on top of Iceberg's.** Users work in Iceberg's own terms –
  snapshots, manifests, data files, partition specs, sort orders, refs, and table properties by
  their real names. The tool navigates and measures; it does not rename or reinterpret. Before
  introducing any new noun, check whether Iceberg already has one. `docs/diagnostics.md` lists
  the three exceptions and the bar for a fourth.
- **`diagnose` (`R9`) ships conformance checks only** in the first versions: does the table match
  the thresholds it declares in its own properties. Every threshold is the table's own – a
  property or a metadata field – or Iceberg's documented default, and each finding says which.
  Policy and sanity checks – anything where the threshold is the tool's or the user's opinion –
  are deferred. See `docs/diagnostics.md`. `explore`'s health (`R17`) shows the same findings, and
  each format has its own (`docs/architecture.md`, decision 14).

Decided 2026-09-06 while reviewing which ecosystem technologies to adopt. All three cost nothing
now and prevent a refactor later.

- **`FileFormat` is an open set**, never a closed `parquet | orc | avro`. Iceberg 1.11.0 shipped
  the File Format API, which makes formats pluggable – Vortex and Lance are queued behind it.
  Keep format-specific work (`R15`) in a module of its own, not a branch in the core: `FileFormat`
  is the trait, and `parquet` and `orc` the modules behind it.
- **Output format is a pluggable codec**, not a `--json` flag branching inside each command.
  NDJSON ships first; Parquet and Arrow IPC become leaves added later.
- **Catalogs are modelled by capability, not assumed uniform.** The REST spec standardises the
  wire protocol – namespaces, commits, credential vending – but not RBAC, masking, lineage or
  federation. Ask what a catalog supports (nested namespaces, views, credential vending,
  server-side scan planning); do not assume.

No new build dependency follows from any of this. Adding one requires a reason beyond the
technology being current.

## Working with the author

The author is an experienced data engineer returning to hands-on programming, and is using this
project to learn Scala and the Typelevel stack in depth. **Learning is the primary goal; shipping
speed is not.** This changes what good help looks like here:

- Explain the space of options and the trade-offs rather than producing a finished answer.
  Where a fast path and an instructive path diverge, name both.
- Do not reach for a library that hides a mechanism worth understanding. Hand-writing the
  wrapper, the parser or the renderer is often the point.
- Prefer showing why a decision is made over asserting what to do.
- Leave the mechanical steps – `git commit`, project scaffolding, IDE setup – to the author.
  Prepare the change and hand over the command.

## Conventions

Not yet established. To be filled in as decisions are made:

- Names say what a thing is to the tool (`docs/architecture.md`, decision 2). An address is a
  `…Ref` and a value: `CatalogRef`, `TableRef`. A name in a catalog is structured, never a dotted
  string: `Namespace` (levels), `TableName` (a namespace and a name). A factory is named for its axis:
  `CatalogConnector`, `TableFormat`, `FileFormat`, `StorageProvider`. What it opens is named for
  what it does: `CatalogConnection` (JDBC's `Driver.connect` → `Connection`), `TableReader`,
  `File`, `Storage`. An implementation is prefixed with its format or library:
  `IcebergConnection`, `IcebergTableRef`, `IcebergTable`, `ParquetFile`. `core` takes no name a
  wrapped library uses for something else – Iceberg's `Table` and `Catalog` stay Iceberg's – but
  does take a library's name for the same thing: `SeekableInputStream`, `FileInfo` and
  `ContentFile` are Iceberg's.
- Test framework – **`munit` 1.3.6**, plain `FunSuite` and `FunFixture`; `munit-cats-effect`
  2.2.1 (`CatsEffectSuite`, `ResourceFunFixture`) for tests that run the `explore` loop.
- Tests live in the module that owns what they test. `core`'s tests define `Toy`: a catalog, a
  table format and a file format with no library behind them, and `explore`'s test the explorer
  on those seams alone. `iceberg`'s build the fixture warehouse (`Warehouse`) and serve it over HTTP
  (`RestCatalog`); `parquet`'s write their own file with parquet-hadoop, `orc`'s with orc-core.
  What needs two modules – Iceberg's files read as Parquet or ORC, the whole CLI, `explore` end
  to end, S3 – is tested in `app`,
  which sees every module's tests through `test->test`.
- Code style / formatting – **`scalafmt`**, configured in `.scalafmt.conf`: `maxColumn = 120`,
  `align.preset = none`, scaladoc never re-wrapped, and `.sbt` files excluded so `build.sbt`
  keeps its hand-aligned dependency columns. Run `sbt scalafmtAll` before committing.
- Compiler flags – written by hand in `build.sbt`, not delegated to `sbt-tpolecat`. Since
  Scala 3.10 a single `-Wall` enables every `-W` setting the compiler has, which was most of
  what the plugin bought. `-Werror` is always on, so CI (`.github/workflows/ci.yml`) fails on a
  warning as a local build does.
- Error modelling – libraries throw, and each module's `FailureTranslation` turns what its
  library throws into a `Failure`, once, at the edge. A check of the tool's own throws
  `FailureException` with the `Failure` already stated.
- Effect abstraction – concrete `IO`, in `explore` only. No tagless final: there is one
  interpreter and nothing to abstract over yet
- Output rendering – must support both human-readable and `--json` from the first command
- Licence header – every source file starts with these two lines, new files included:
  `// Copyright 2026 Viacheslav Inozemtsev` and `// SPDX-License-Identifier: Apache-2.0`, then a
  blank line. Apache 2.0 obliges anyone who redistributes the code to keep such notices and the
  contents of `NOTICE`; a file without one carries no attribution when copied on its own. Keep
  the year at 2026, the year of first publication; do not bump it per edit.

When referring to functionality, use the use-case IDs from `docs/roadmap.md` (`R1`-`R18` for read path,
`W1`-`W10` for write path). They are stable identifiers and are used in issues and design notes.

## Gotchas

Things that have already cost time, or will.

- **A big table's partitions and files are three reads, never one** (decision 6):
  `PartitionReads.partitions` (planning without metrics, summed per partition, plus Iceberg's
  delete matching), `PartitionReads.files` (one partition, manifests pruned by
  `ManifestEvaluator`, entries matched with a `PartitionSet`, read in the table's worker pool with
  `invokeAll`, so an interrupt cancels the rest), `PartitionReads.metrics` (one file, from its
  manifest). Tests that
  want every file at once use `Gathered`, in iceberg's tests – the tool itself never does.
  `ManifestReader.select` takes `data_file` field names; leaving the metrics out is what makes a
  read cheap. A reader reuses the partition struct it hands out: copy values out of it
  (`PartitionTuple`), `Utf8` included. A partition is keyed by spec id and those values
  (`PartitionKey`), never by `partitionToPath`: a path spells a null and the string `"null"` alike.
- **A file node's identity is its storage, path and session – never its hints.**
  `ParquetFile(storage, path, session)(hints)`, and `OrcFile` alike: a case class leaves a second parameter list out
  of `equals` and `hashCode`. With the hints in, a node under a file of 2 000 columns hashed every
  column's metrics on each key press (275 ms, against 2.4 ms), and a footer read for the table
  and for the file were two loads. So the panel memo ignores hints too: it keys a panel by its
  node, and a node under a file compares as the file does. A panel built with one set of hints is
  served for an equal node with another. Harmless while a session opens a file one way – a table
  format hands the same hints for the same file each time – but the Check tabs and ORC's field
  ids read hints. If a second way to open a file with other hints appears, put what differs
  into the file's identity: `hints.properties` is small.
- **A table's first child is its health** (decision 14): `TableNode` puts `TableReader.health`
  before the format's own children. Tests that walk a tree by keys step past it – `ExplorerSuite`,
  `ExploreSuite` – and `PanelReadsSuite` walks seven children wide so that `refs` is still
  reached. Selecting it starts the planning pass `partitions` shares, as opening `partitions` does.
- **The explorer forgets answers.** After each key and each answer it drops what no selected or
  open node reads, past `Retained`'s budgets: 32 answers, and 4 more that took a second or more.
  A node is safe when its children come from its own `feeds` and its tree label from its parent's;
  a label that reads a load of its own loses that detail once the load is dropped.
- **A panel is kept for what it reads**, by identity: the node, and how each source in its
  `needs` and `feeds` stands (`PanelKey`). A node whose title or tabs read a source it does not
  name there shows a stale panel – the one rule that keeps the memo right. The memo
  (`PanelMemo`) is carried in the state and shared by its copies; it compares by identity, so
  two states of one exploration are equal when their other fields are. The tabs a screen lays out
  are kept by the screen (`Tui.Kept`), not by a global.
- **Every cancellable load waits `Explore.Settle` (120 ms) before it reads.** A test that wants a
  load to be cancelled mid-read has to wait until the read has started, not only until the load
  is `Loading` – `ExploreSuite`'s slow catalog says when it has.
- **Hadoop's local file system starts a process per file it lists** (`ls -ld`, for permissions,
  without Hadoop's native library): 77 s to list `lake.pageviews` through `HadoopFileIO`, 3 s
  through `java.nio`. So `IcebergTable.storage` reads local paths with `LocalStorage` whatever
  FileIO the catalog gave the table (`LocalFirst`).
- **The JDK's `%,d` and `%.1f` follow the locale**: a dot for thousands and a comma for decimals
  in German. `Render.count` and `Render.tenths` format by hand. **So do `toLowerCase` and
  `toUpperCase`**: under Turkish, `PUFFIN` lowers to `puffın`, and deletion vectors have no
  reader. Every conversion names `Locale.ROOT`; `LocaleSuite` reads the sources for one that
  does not.
- **Whoever opens a `Storage` closes it.** A store may hold a client – S3's has a connection
  pool. `Session.storage` opens one per provider and properties and closes them with the
  session; a connector that opens one to look at a location closes it after. A table's own
  `FileIO` belongs to its catalog: `FileIOStorage` never closes it.
- **A failure is a value until a panel shows it.** `Source.failure` translates what a read threw
  into a `Failure`; the state keeps that (`Loadable.Failed`), and `Panels.failed` renders it as
  the CLI would. A test feeds a `Failure`, and compares a panel with `Render.failure.lines` of it.
- **Every warning fails the build** (`-Werror`). sbt 2 caches a compilation that succeeded and
  does not print its warnings again, so a warning that did not fail it would be seen once. E235 on
  enum cases is a false positive in Scala 3.10 and is silenced by message (`-Wconf`).
- **Properties where examples miss.** `munit-scalacheck`: `RenderSuite` (number formatting),
  `ExplorerProperties` (random walks over `Toy`: after any keys and answers, the selection is a
  row, scroll is in range, every load in flight was asked for), and `PanelReadsSuite` (every
  node of the fixture warehouse builds the same tabs from its named sources alone). Aim
  generators at boundaries: drawn evenly, the values that broke `Render` were never drawn.
- **Quitting does not wait for a read.** Cancelling `IO.interruptible` waits for the blocking call
  to return, and a socket read may ignore the interrupt; each fetch runs on a fiber of its own
  whose cancel is started, not awaited (`Explore.abandonable`). `ExploreSuite`'s deaf catalog
  ignores interrupts until it is closed.

- **sbt 2 changed the output layout.** Compiled classes land in
  `target/out/jvm/scala-<version>/<project>/classes/`, not sbt 1's `target/scala-<version>/classes/`.
  Recipes found online that reference the old path are for sbt 1.
- **`sbt test` does not run every test.** In sbt 2 it delegates to `testQuick`, which runs only
  what changed since the last run, and its record lives in the shared cache under
  `~/Library/Caches/sbt/v2/` – so it survives `clean`. A suite that is already green is simply
  skipped, which reads as "the tests disappeared". Use `sbt "testOnly *"` for a full run.
- **Most sbt documentation online is for sbt 1.** Simple settings are identical, but custom task
  definitions differ. Check which major version a source is describing before following it.
- **`scala-library` is now published at the Scala 3 version.** Since Scala 3.8 the standard
  library is compiled with Scala 3 and published as `org.scala-lang:scala-library:3.x`, not
  `2.13.x`. Advice about a `scala-library:2.13.x` on the classpath predates this and does not
  apply.
- **`sbt-tpolecat` and `sbt-native-image` do have sbt 2 releases** (0.5.7 and 0.5.0, checked
  2026-10-24). Neither is adopted: `scalacOptions` are still written by hand and nothing builds
  a native image yet. This entry previously claimed they were unavailable – verify before
  repeating a "no sbt 2 release" claim about any plugin.
- **`reload plugins` poisons the sbt server, and does not audit plugins anyway.** `sbt-updates`
  reports library dependencies only; the sbt 1 recipe `reload plugins; dependencyUpdates` fails
  under sbt 2 – the key is undefined there even with the plugin added to
  `project/project/plugins.sbt`. Worse, each `reload plugins` descends one more meta level and
  the running server keeps that state, so later commands silently target
  `txd-build-build-build` – no sources, default Scala version. Symptoms: `testOnly *`
  says "No tests match", `about` names the wrong project. Fix: kill the sbt server process and
  `rm -rf project/project`. Plugin versions must be checked by hand against Maven Central.
- **`Partition` is not an entity in the Iceberg spec.** Partitions are derived by grouping live
  files by partition tuple under a given spec. A table with evolved specs has files under several
  specs at once, so any table-wide aggregate must be spec-aware.
- **Column identity is the field ID, not the name.** Every metric map, bound map, partition
  source and sort source keys on field ID. Indexing by name breaks silently after a rename, and
  renames are free in Iceberg.
- **Nothing in the metadata has to be parsed by hand.** `TableMetadata`, `ManifestFile`,
  `DataFile` / `DeleteFile` and `PuffinReader` (all in `iceberg-core`) expose every field of
  `metadata.json`, manifest lists, manifests and Puffin files. The `metadata → manifest-lists →
  manifests → data` depth axis is a **cost model** – how much I/O the API is asked to do – not a
  parsing plan.
- **`total-records` is not the number of live rows.** It sums the record counts of data
  files, so under merge-on-read every deleted row is still in it, and counted again in
  `total-position-deletes`. Position and equality deletes are never summed either: an equality
  delete is a predicate, not a row. The fixture table `staging.events_v3` exists to keep both
  facts under test.
- **`ManifestEntry` is package-private.** `ManifestFiles.read(manifest, io)` yields the files but
  not the entry `status` (`ADDED` / `EXISTING` / `DELETED`), which is what decides whether a file
  is live at a snapshot. Use the metadata tables instead:
  `MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.ENTRIES)` is public and
  is the same mechanism behind Spark's `tbl.entries`. `FILES`, `MANIFESTS`, `PARTITIONS`,
  `HISTORY`, `SNAPSHOTS` and `REFS` are available the same way – which is also why the read
  commands are named after those tables. Scanning them with `IcebergGenerics` needs the
  `iceberg-data` module; `DataTask.rows()` works with `iceberg-core` alone.
  For the *current* snapshot's files the status is not needed: `ManifestReader`'s iterator
  yields live entries only (`liveEntries()` in its source), and scan planning yields live data
  files with the delete files that apply to each. `PartitionReads.partitions` uses the second for data
  files and reads the delete manifests directly, since planning omits a delete file that applies
  to nothing.
- **A REST catalog sends table metadata inline.** `loadTable` returns the whole
  `TableMetadata` in its response, so every command that reads only `metadata.json` – `describe`,
  `snapshots`, `refs` – needs no storage access over REST. The test server `RestCatalog` proves
  it: it hands the client `NoStorage`, a FileIO that throws on any file, and `RestSuite` checks
  that reading a manifest list does throw. `explore`'s files and footers are the first reads that
  need a real FileIO; `ExploreSuite` checks that over `RestCatalog` they fail with that error in
  the panel. `RestCatalog.serve` with `Storage.Vended` instead imposes no FileIO and sends a
  table `config` – vended keys for `S3Server` – which is how `StorageSuite` reads over S3. `RestCatalog` serves only
  the routes the CLI calls and answers 501 to the rest, so a new command that needs a new route
  fails there until the route is added.
- **sbt 2's thin client joins quoted commands into one.** `sbt "run ls …" "run describe …"`
  passes everything after the first `run` as arguments to it. Run one command per `sbt` call,
  or build the launcher once with `sbt stage` and call
  `target/out/jvm/scala-<version>/txd/universal/stage/bin/txd` directly.
- **An enum case cannot have a field called `ordinal`.** Every Scala 3 enum case already has
  `ordinal`, its position in the enum, and the compiler reports "conflicting definitions". The
  row-group index was named `group` for that reason when nodes were one enum, and
  `ParquetNode.RowGroup` keeps the name.
- **`dependsOn(m % "compile->compile")` leaves `m`'s runtime-only dependencies out of the
  distribution.** `iceberg` and `parquet` declare `hadoop-client-runtime % Runtime`; mapped
  `compile->compile`, `app`'s staged `lib/` lacked it, and the first `HadoopCatalog` failed with
  `NoClassDefFoundError: org/apache/hadoop/shaded/com/ctc/wstx/…`. Every test passed meanwhile,
  because `test->test` does bring the runtime dependencies in. `app` therefore depends on the
  modules with `"compile;test->test"`: plain `compile` means `compile->default(compile)`, and
  `default` includes runtime.
- **Hadoop prints an `IllegalAccessError` or `NoClassDefFoundError` for `ShutdownHookManager$2`
  after `sbt run` and `sbt test`.** Harmless, and older than the modules: Hadoop registers a JVM
  shutdown hook from a class loader that sbt has closed by the time the hook runs. The staged
  launcher does not do it.
- **ORC counts values without nulls, and keeps only whether a column has one.** Nulls are rows
  less values, and below a list or a map they are not known (ORC counts the elements). A field
  of a struct that is null has no value and no null written, so its `hasNull` is false: Iceberg's
  `OrcMetrics` (1.12.0) takes that at its word and records 0 nulls, so `isNull` on the field
  prunes the file. `IcebergOrcSuite` pins this; the Check tab shows it.
- **`FileHints.properties` keys are named by the format that reads them**, prefixed with its
  name (`orc.field-id-attribute`), and set by the table format, which knows how it writes its
  files. `iceberg` may not depend on `orc`, so the key is spelled in both: the one contract
  between modules the compiler does not check. `IcebergOrcSuite` checks it.
- **Hive Metastore's Thrift API changed under Hive's own client.** Hive 2.3 added `get_table_req`
  and `get_table_objects_by_name_req`; Hive 4.0 removed `get_table` and
  `get_table_objects_by_name`. Iceberg's `HiveCatalog` is built against Hive 2.3.10, which calls
  the old ones – so `hive` calls the new ones first, and the old on `UNKNOWN_METHOD`. A Thrift
  socket is one call at a time: `HiveConnection` calls under a lock, and opens the connection
  again once when a call finds it broken. Hive 4.1's generated classes and libfb303 are test
  dependencies only, intransitive.
- **ORC's row index stride is at least 1 000** (orc-core refuses less), and Iceberg's writer
  cuts a stripe only between batches of 1 024 rows: tests that want several stripes set
  `orc.rows.between.memory.checks` and a small stripe size (`OrcTable`, `Written`).
- **parquet-mr writes no bloom filter for a chunk whose data pages are all dictionary-encoded**
  (`ParquetFileWriter`, 1.17.1): the dictionary already answers membership exactly. A column
  with a bloom filter enabled can therefore show none. And without an expected NDV
  (`write.parquet.bloom-filter-ndv.column.<name>`), a filter is allocated at
  `write.parquet.bloom-filter-max-bytes` – 1 MiB by default – per column, per row group: on
  small files that is most of the file. The fixture sets the NDV for that reason.
- **The fixture writes real Parquet only for `staging.pageviews`.** `iceberg-data` and
  `iceberg-parquet` are test dependencies for that alone; the main code reads footers with
  parquet-hadoop directly. Every other fixture table points at files that do not exist.
  `pageviews` also has a partition statistics file and three files nothing names (orphans for
  `storage`, two of them dated ten days back); `staging.raw` (`Warehouse.evolved`) has schema,
  spec and sort-order changes, an overwrite (a manifest with a deleted and an existing entry), a
  rollback and two Puffin statistics files (for `metadata`); `staging.events_v3` has a column
  with a v3 default.
- **A manifest's entries are read twice**: through Iceberg's reader for the live files, and as
  plain Avro for every entry's status – `ManifestReader.entries()` is package-private. A null
  snapshot id or sequence number in an entry is inherited from the manifest, as the spec says.
- **`iceberg-aws` brings no AWS SDK at all**, and `S3FileIO` needs more of it than S3. The SDK
  is compile-only in its pom, so each module is named in `build.sbt`: `s3`, and also `kms` and
  `sts` although neither service is called – `AwsProperties`, which every `S3FileIO` builds,
  holds a KMS enum as a static default and converts assume-role tags to STS model objects in its
  constructor. Without them the first `s3://` read fails with `NoClassDefFoundError`. The HTTP
  client is the SDK's Apache 5 client (`apache5-client`), which is what Iceberg 1.12 configures
  by default too. `iceberg-aws-bundle` would bring everything, at 69 MB.
- **Iceberg's Java REST client asks for no access delegation unless told to.** A catalog property
  named `header.<Name>` becomes an HTTP header on every request, which is how
  `RestAccess.VendedCredentials` (in `Catalogs.scala`) sends `X-Iceberg-Access-Delegation: vended-credentials`.
  Lakekeeper 0.14.1 decides for a client that sends nothing – vended credentials when the
  warehouse has STS enabled, remote signing otherwise – and falls back the same way when the
  method asked for is disabled (`generate_table_config` in its `service/storage/s3.rs`). The keys
  arrive in the table's `config` and reach `S3FileIO` through the table's FileIO properties.
- **Iceberg renews an OAuth2 token by token exchange unless told otherwise**
  (`token-exchange-enabled`, default true), and most identity providers refuse a client that
  exchange – Keycloak among them, unless the client is set up for it. The renewal fails, its five
  retries end long before a token of minutes does, and the session dies with its first token.
  `RestAuth.ClientCredentials` sets it to false, so renewal asks again with the credentials; a
  token that has already expired is fetched that way in any case. `AuthSuite` shows the grant
  each setting sends, against `RestCatalog`'s token endpoint, which issues JWT-shaped tokens
  because Iceberg reads a renewed token's lifetime from its `exp` claim.
- **The catalogs file is read with snakeyaml-engine's `Compose`, never `Load`.** `Load` builds Java
  objects: `warehouse: 0123` would come back as the number 123, and the line of every value is
  lost. The node tree keeps the text as written and each node's position; a
  duplicate key, which the composer lets through and a map would silently resolve, is checked by
  hand.
- **The version comes from git, and `txd --version` from the jar's manifest.** sbt-dynver sets it
  from the last `v*` tag (`0.1.0`, or `0.1.0+3-1a2b3c4d` after it, a date appended when files are
  uncommitted), so it is never edited by hand and a release is a tag (`docs/releasing.md`). A clone
  without tags builds `0.0.0+…`; CI checks out with `fetch-depth: 0` for that reason. Run from
  classes, `Main.version` is `unknown`.
- **The archive carries its own Java, and only the modules listed.** `JlinkPlugin` makes `jre/`
  from the build's JDK with the modules `jlinkModules` names in `build.sbt`, and the launcher uses
  it before any `JAVA_HOME`. A dependency that needs a module not listed fails at run time with
  `NoClassDefFoundError` for a `java.*` or `jdk.*` class, and only from the archive – `sbt run` and
  the tests use the full JDK. The list is jdeps' over every jar's classes – extracted first: as
  jars, the modular ones stop jdeps – plus what is loaded by name, which jdeps cannot see:
  `jdk.crypto.ec` (TLS fails without it), `jdk.security.auth` (Hadoop's login). Check a new
  dependency from `stage`, with no other Java on the `PATH`.
- **The AWS SDK comes without Netty**, its asynchronous HTTP client: excluded on each SDK
  dependency in `build.sbt`, not with `excludeDependencies` on the project, which `app` – resolving
  the modules' dependencies again – would not see. S3FileIO reads with the synchronous Apache 5
  client; something that builds an `S3AsyncClient` would fail with `NoClassDefFoundError`.
- **`StorageSuite` runs S3 without S3.** `S3Server` is a JDK `HttpServer` answering the `HEAD`
  and ranged `GET` that `S3FileIO` reads with, from what Iceberg's `InMemoryFileIO` holds – one
  static map for the whole JVM, so a table written into an `InMemoryCatalog` under `s3://` is
  served as written. It checks the access key and session token of each request, not the
  signature. It answers `ListObjectsV2` too, for `PathSuite`'s table by path: `InMemoryFileIO`
  cannot list, so its private map is read by reflection – a test fixture's shortcut, which breaks
  if Iceberg renames the field.
- **A table by path picks its metadata file by number** (`IcebergPath`): `version-hint.text` if
  there is one (Hadoop tables only), else the highest `vN.` or `NNNNN-` prefix, then the newest.
  A failed commit can leave a higher-numbered file no catalog points at; naming the metadata file
  is the way around it. `LocalStorage` hides Hadoop's `.<name>.crc` checksums, as Hadoop's own
  listing does – without that, every metadata file's checksum is an orphan three days later.
- **TamboUI's Panama backend is compiled for Java 22** (class version 66) and fails to load on
  JDK 21. Everything else in TamboUI targets Java 8. Use `tamboui-jline3-backend`.
- **`iceberg-arrow` constrains the JDK.** It pulls in Arrow's Netty and unsafe allocators, which
  [break on Java 25](https://github.com/apache/iceberg/issues/15930). Another reason not to reach
  for Arrow internally.
- **Do not embed DuckDB, Polars or DataFusion.** They are Rust/C++, so linking them means JNI or
  a native driver, which rules out a GraalVM native-image build. It also puts the project head to
  head with TableSleuth on its strongest axis. Emit output those tools consume instead.

## Related projects

Checked when scoping, worth knowing before claiming novelty:

- [TableSleuth](https://github.com/jamesbconner/TableSleuth) – the closest neighbour, and worth
  reading before claiming anything here is new. Python (PyIceberg 0.11, DuckDB, PyArrow),
  read-only forensics across Parquet, Iceberg and Delta, delivered as a Textual TUI *and* a
  FastAPI/Next.js web UI. Catalogs: SQLite, Glue, S3 Tables – **no REST**. No maintenance
  operations: it recommends, it does not execute.
  Its Iceberg analysis is ahead of ours on substance – MOR delete-file inspection with read
  amplification, performance attribution across snapshots, and compaction advice with
  thresholds of its own. That last part is the deliberate fork in the road: `docs/diagnostics.md`
  takes the opposite stance, conformance only, every threshold from the table or from Iceberg.
  **Dormant.** Last code push and last release both 2026-02-24 (v0.6.1); repository created
  2025-11-15, so roughly three months of work and then silence. 9 stars, 2 forks, 7 open issues
  with no replies (checked 2026-10-25). Not a moving target – but nine stars for a tool that
  covers three formats with a TUI and a web UI is also a reading on how big this niche is.
- `apache/iceberg-go` – official Go CLI. Has expire-snapshots, orphan cleanup, rollback. No
  compaction, no rewrite-manifests.
- PyIceberg CLI – read-mostly, no maintenance operations.
