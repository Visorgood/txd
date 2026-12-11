# AGENTS.md

Context for AI coding agents working in this repository. For what the product is meant to do,
read `README.md` first – it defines the personas, the use cases and the roadmap.

This file is young and deliberately incomplete. Conventions get added here as they are decided,
not invented ahead of time.

## Project

`txd` — table exploration & diagnostics — is a CLI for inspecting, diagnosing and maintaining
Apache Iceberg tables.

**Renamed from `iceberg-doctor` on 2026-12-11.** The ASF trademark policy does not allow Apache
product names inside a third-party product's name, so "Iceberg" cannot be in ours; it appears in
descriptions only, as what the tool works with. Commits before that date use the old name, and
the root package was `io.github.visorgood.icebergdoctor`.

**Current status: a working read path, and a TUI over it.** Four commands are implemented —
`ls` (`R1`/`R2`), `describe` (`R3`), `snapshots` (`R4`) and `refs` (`R5`) — over `HadoopCatalog`
and REST catalogs. `explore` walks the same reads interactively, and goes below `metadata.json`
where no command does yet: the live files of the current snapshot with their metrics and the
deletes that apply to them (`R6`), grouped into partitions (`R7`), and a Parquet file's footer —
row groups and column chunks — which is part of `R15`, planned for v0.3. 177 tests.
Source lives in thirteen files under `src/main/scala/io/github/visorgood/txd/`:
`Iceberg.scala` is the only place that calls the Iceberg Java API, `Parquet.scala` the only one
that calls parquet-hadoop, `Model.scala` holds the domain types, `Cli.scala` parses,
`Render.scala` prints, `Failure.scala` translates exceptions, `Main.scala` glues them. `explore`
adds five: `Explorer.scala` (its state and `update`, pure), `Panels.scala` (what each node's
panel holds, pure), `View.scala` (panels as values and their layout, pure), `Explore.scala` (the
loop and the loads, on Cats Effect and fs2) and `Tui.scala`, the only place that imports TamboUI.
Everything else in `README.md` is still unbuilt — check before referring to a module.

**A production catalog is one step away: credentials.** A REST catalog that asks for none —
Lakekeeper in its default setup — works end to end. Files and footers in `s3://` are read with
`S3FileIO` (iceberg-aws) and the keys the catalog vends with each table: `StorageAccess` in
`Model.scala` is the strategy, and vended credentials are the one built. Still to come: the two
other strategies — remote signing, and keys from the client's environment — and authentication
to the catalog itself, which hosted catalogs require: an OAuth2 or bearer token (Polaris, Unity)
or an AWS SigV4 signature (Glue, S3 Tables). Hosted catalogs ask for an OAuth2 or bearer
token (Polaris, Unity) or an AWS SigV4 signature (Glue, S3 Tables), and the tool cannot send
either yet. Without a catalog, `HadoopCatalog` still needs `version-hint.text`, which tables
managed by REST or Glue do not have; `R13` (reading a `metadata.json` by path) is that way in.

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
- Root package: `io.github.visorgood.txd`
- Licence: Apache 2.0

**Do not bump the JDK.** 21 is deliberate: Apache Iceberg targets 11/17/21, and the Hadoop client
libraries needed for `HadoopCatalog` and S3A break on newer JDKs. A JDK 26 is present on the
development machine and must not be selected.

## Commands

```bash
sbt compile            # compile
sbt test               # run AFFECTED tests only — sbt 2 delegates this to testQuick
sbt "testOnly *"       # run every test
sbt run                # run the application
sbt console            # REPL with the project on the classpath
sbt dependencyUpdates  # dependency versions vs the repositories — plugins are NOT covered
sbt scalafmtAll        # format every source under src/ (build.sbt is excluded on purpose)
sbt scalafmtCheckAll   # fail instead of rewriting — for CI
```

## Design documents

- `docs/model.md` — the conceptual model: entities, attributes, actions, and the seam between
  the catalog plane and the table plane.
- `docs/diagnostics.md` — design of `diagnose` (`R9`).
- `docs/cli.md` — the `v0.1` command surface and output shapes. Read commands are named after
  Iceberg's metadata tables; write commands after Iceberg's operations.
- `docs/tui.md` — `explore`: why a TUI, why TamboUI and only its immediate mode, the libraries
  that were weighed, the rules the event loop keeps, how loads are keyed and panels are built.
- `docs/architecture.md` — the axes the tool varies along (catalog, table format, file format,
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
  the problem it solves exists is worse than not applying it — the tool becomes ritual instead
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

**Being generalised to every table format** (`docs/architecture.md`, decided 2026-12-11): each
format is modelled, shown and named in its own terms — nothing is translated into another
format's — and the axes (catalog, table format, file format, storage) become traits with one
implementation per case. Until that skeleton lands, the constraints below describe Iceberg, the
one format implemented; read "Iceberg" in them as "the format at hand".

- **Command names are Iceberg names, spelled exactly.** Read commands take the names of Iceberg's
  metadata tables (`snapshots`, `manifests`, `files`, `partitions`, `refs`, `history`,
  `metadata_log_entries`); write commands take the names of its stored procedures
  (`expire_snapshots`, `rewrite_data_files`, `rewrite_manifests`, `rollback_to_snapshot`,
  `fast_forward`). Canonical spelling is Iceberg's `snake_case`, with `kebab-case` accepted as an
  alias. No friendlier synonyms — an alias has to be explained, translated in every remedy, and
  remembered as a second name. Only `catalogs`, `ls`, `describe`, `properties`, `commits`,
  `diagnose` and `diff` have no Iceberg counterpart; the last three are derived and say so.
- **Do not build a vocabulary on top of Iceberg's.** Users work in Iceberg's own terms —
  snapshots, manifests, data files, partition specs, sort orders, refs, and table properties by
  their real names. The tool navigates and measures; it does not rename or reinterpret. Before
  introducing any new noun, check whether Iceberg already has one. `docs/diagnostics.md` lists
  the three exceptions and the bar for a fourth.
- **`diagnose` (`R9`) ships conformance checks only** in the first versions: does the table match
  the thresholds it declares in its own properties. Every threshold is either a table property or
  Iceberg's documented default, and each finding says which. Policy and sanity checks — anything
  where the threshold is the tool's or the user's opinion — are deferred. See
  `docs/diagnostics.md`.

Decided 2026-09-06 while reviewing which ecosystem technologies to adopt. All three cost nothing
now and prevent a refactor later.

- **`FileFormat` is an open set**, never a closed `parquet | orc | avro`. Iceberg 1.11.0 shipped
  the File Format API, which makes formats pluggable — Vortex and Lance are queued behind it.
  Keep format-specific work (`R15`) in a plugin, not a branch in the core.
- **Output format is a pluggable codec**, not a `--json` flag branching inside each command.
  NDJSON ships first; Parquet and Arrow IPC become leaves added later.
- **Catalogs are modelled by capability, not assumed uniform.** The REST spec standardises the
  wire protocol — namespaces, commits, credential vending — but not RBAC, masking, lineage or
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
- Leave the mechanical steps — `git commit`, project scaffolding, IDE setup — to the author.
  Prepare the change and hand over the command.

## Conventions

Not yet established. To be filled in as decisions are made:

- Test framework – **`munit` 1.3.6**, plain `FunSuite` and `FunFixture`; `munit-cats-effect`
  2.2.1 (`CatsEffectSuite`, `ResourceFunFixture`) for tests that run the `explore` loop.
- Code style / formatting – **`scalafmt`**, configured in `.scalafmt.conf`: `maxColumn = 120`,
  `align.preset = none`, scaladoc never re-wrapped, and `.sbt` files excluded so `build.sbt`
  keeps its hand-aligned dependency columns. Run `sbt scalafmtAll` before committing.
- Compiler flags – written by hand in `build.sbt`, not delegated to `sbt-tpolecat`. Since
  Scala 3.10 a single `-Wall` enables every `-W` setting the compiler has, which was most of
  what the plugin bought. No `-Werror` yet: add it to CI only, when there is a CI.
- Error modelling – exceptions surface for now; typed errors when there is something to
  distinguish
- Effect abstraction – concrete `IO`, in `explore` only. No tagless final: there is one
  interpreter and nothing to abstract over yet
- Output rendering – must support both human-readable and `--json` from the first command
- Licence header – every source file starts with these two lines, new files included:
  `// Copyright 2026 Viacheslav Inozemtsev` and `// SPDX-License-Identifier: Apache-2.0`, then a
  blank line. Apache 2.0 obliges anyone who redistributes the code to keep such notices and the
  contents of `NOTICE`; a file without one carries no attribution when copied on its own. Keep
  the year at 2026, the year of first publication; do not bump it per edit.

When referring to functionality, use the use-case IDs from `README.md` (`R1`–`R16` for read path,
`W1`–`W10` for write path). They are stable identifiers and are used in issues and design notes.

## Gotchas

Things that have already cost time, or will.

- **sbt 2 changed the output layout.** Compiled classes land in
  `target/out/jvm/scala-<version>/<project>/classes/`, not sbt 1's `target/scala-<version>/classes/`.
  Recipes found online that reference the old path are for sbt 1.
- **`sbt test` does not run every test.** In sbt 2 it delegates to `testQuick`, which runs only
  what changed since the last run, and its record lives in the shared cache under
  `~/Library/Caches/sbt/v2/` — so it survives `clean`. A suite that is already green is simply
  skipped, which reads as "the tests disappeared". Use `sbt "testOnly *"` for a full run.
- **Most sbt documentation online is for sbt 1.** Simple settings are identical, but custom task
  definitions differ. Check which major version a source is describing before following it.
- **`scala-library` is now published at the Scala 3 version.** Since Scala 3.8 the standard
  library is compiled with Scala 3 and published as `org.scala-lang:scala-library:3.x`, not
  `2.13.x`. Advice about a `scala-library:2.13.x` on the classpath predates this and does not
  apply.
- **`sbt-tpolecat` and `sbt-native-image` do have sbt 2 releases** (0.5.7 and 0.5.0, checked
  2026-10-24). Neither is adopted: `scalacOptions` are still written by hand and nothing builds
  a native image yet. This entry previously claimed they were unavailable — verify before
  repeating a "no sbt 2 release" claim about any plugin.
- **`reload plugins` poisons the sbt server, and does not audit plugins anyway.** `sbt-updates`
  reports library dependencies only; the sbt 1 recipe `reload plugins; dependencyUpdates` fails
  under sbt 2 — the key is undefined there even with the plugin added to
  `project/project/plugins.sbt`. Worse, each `reload plugins` descends one more meta level and
  the running server keeps that state, so later commands silently target
  `txd-build-build-build` — no sources, default Scala version. Symptoms: `testOnly *`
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
  manifests → data` depth axis is a **cost model** — how much I/O the API is asked to do — not a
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
  `HISTORY`, `SNAPSHOTS` and `REFS` are available the same way — which is also why the read
  commands are named after those tables. Scanning them with `IcebergGenerics` needs the
  `iceberg-data` module; `DataTask.rows()` works with `iceberg-core` alone.
  For the *current* snapshot's files the status is not needed: `ManifestReader`'s iterator
  yields live entries only (`liveEntries()` in its source), and scan planning yields live data
  files with the delete files that apply to each. `Iceberg.files` uses the second for data files
  and reads the delete manifests directly, since planning omits a delete file that applies to
  nothing.
- **A REST catalog sends table metadata inline.** `loadTable` returns the whole
  `TableMetadata` in its response, so every command that reads only `metadata.json` — `describe`,
  `snapshots`, `refs` — needs no storage access over REST. The test server `RestCatalog` proves
  it: it hands the client `NoStorage`, a FileIO that throws on any file, and `RestSuite` checks
  that reading a manifest list does throw. `explore`'s files and footers are the first reads that
  need a real FileIO; `ExploreSuite` checks that over `RestCatalog` they fail with that error in
  the panel. `RestCatalog.serve` with `Storage.Vended` instead imposes no FileIO and sends a
  table `config` — vended keys for `S3Server` — which is how `StorageSuite` reads over S3. `RestCatalog` serves only
  the routes the CLI calls and answers 501 to the rest, so a new command that needs a new route
  fails there until the route is added.
- **sbt 2's thin client joins quoted commands into one.** `sbt "run ls …" "run describe …"`
  passes everything after the first `run` as arguments to it. Run one command per `sbt` call,
  or build the launcher once with `sbt stage` and call
  `target/out/jvm/scala-<version>/txd/universal/stage/bin/txd` directly.
- **An enum case cannot have a field called `ordinal`.** Every Scala 3 enum case already has
  `ordinal`, its position in the enum, and the compiler reports "conflicting definitions". The
  row-group index in `Node.RowGroup` is `group` for that reason.
- **parquet-mr writes no bloom filter for a chunk whose data pages are all dictionary-encoded**
  (`ParquetFileWriter`, 1.17.1): the dictionary already answers membership exactly. A column
  with a bloom filter enabled can therefore show none. And without an expected NDV
  (`write.parquet.bloom-filter-ndv.column.<name>`), a filter is allocated at
  `write.parquet.bloom-filter-max-bytes` — 1 MiB by default — per column, per row group: on
  small files that is most of the file. The fixture sets the NDV for that reason.
- **The fixture writes real Parquet only for `staging.pageviews`.** `iceberg-data` and
  `iceberg-parquet` are test dependencies for that alone; the main code reads footers with
  parquet-hadoop directly. Every other fixture table points at files that do not exist.
- **`iceberg-aws` brings no AWS SDK at all**, and `S3FileIO` needs more of it than S3. The SDK
  is compile-only in its pom, so each module is named in `build.sbt`: `s3`, and also `kms` and
  `sts` although neither service is called — `AwsProperties`, which every `S3FileIO` builds,
  holds a KMS enum as a static default and converts assume-role tags to STS model objects in its
  constructor. Without them the first `s3://` read fails with `NoClassDefFoundError`. The HTTP
  client is the SDK's Apache 5 client (`apache5-client`), which is what Iceberg 1.12 configures
  by default too. `iceberg-aws-bundle` would bring everything, at 69 MB.
- **Iceberg's Java REST client asks for no access delegation unless told to.** A catalog property
  named `header.<Name>` becomes an HTTP header on every request, which is how
  `StorageAccess.VendedCredentials` sends `X-Iceberg-Access-Delegation: vended-credentials`.
  Lakekeeper 0.14.1 decides for a client that sends nothing — vended credentials when the
  warehouse has STS enabled, remote signing otherwise — and falls back the same way when the
  method asked for is disabled (`generate_table_config` in its `service/storage/s3.rs`). The keys
  arrive in the table's `config` and reach `S3FileIO` through the table's FileIO properties.
- **`StorageSuite` runs S3 without S3.** `S3Server` is a JDK `HttpServer` answering the `HEAD`
  and ranged `GET` that `S3FileIO` reads with, from what Iceberg's `InMemoryFileIO` holds — one
  static map for the whole JVM, so a table written into an `InMemoryCatalog` under `s3://` is
  served as written. It checks the access key and session token of each request, not the
  signature.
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

- [TableSleuth](https://github.com/jamesbconner/TableSleuth) — the closest neighbour, and worth
  reading before claiming anything here is new. Python (PyIceberg 0.11, DuckDB, PyArrow),
  read-only forensics across Parquet, Iceberg and Delta, delivered as a Textual TUI *and* a
  FastAPI/Next.js web UI. Catalogs: SQLite, Glue, S3 Tables — **no REST**. No maintenance
  operations: it recommends, it does not execute.
  Its Iceberg analysis is ahead of ours on substance — MOR delete-file inspection with read
  amplification, performance attribution across snapshots, and compaction advice with
  thresholds of its own. That last part is the deliberate fork in the road: `docs/diagnostics.md`
  takes the opposite stance, conformance only, every threshold from the table or from Iceberg.
  **Dormant.** Last code push and last release both 2026-02-24 (v0.6.1); repository created
  2025-11-15, so roughly three months of work and then silence. 9 stars, 2 forks, 7 open issues
  with no replies (checked 2026-10-25). Not a moving target — but nine stars for a tool that
  covers three formats with a TUI and a web UI is also a reading on how big this niche is.
- `apache/iceberg-go` — official Go CLI. Has expire-snapshots, orphan cleanup, rollback. No
  compaction, no rewrite-manifests.
- PyIceberg CLI — read-mostly, no maintenance operations.
