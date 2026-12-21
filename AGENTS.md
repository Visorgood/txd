# AGENTS.md

Context for AI coding agents working in this repository. Read `README.md` first – what the tool
is – then `docs/usage.md`, what works today, and `docs/architecture.md` before adding a format, a
store or a catalog.

## Project

`txd` – table exploration & diagnostics – explores lakehouse tables in the terminal and checks
their health: Apache Iceberg with Parquet or ORC, so far. Read-only.

**Renamed from `iceberg-doctor` on 2026-12-11**: the ASF trademark policy keeps Apache product
names out of a third-party product's name. Commits before then use the old name and the package
`io.github.visorgood.icebergdoctor`.

**What is built.** `explore` – a tree from the catalog down to a Parquet page or an ORC row index,
each table opening on its health (decision 14) – and four commands that print what it shows: `ls`,
`describe`, `snapshots`, `refs` (decision 7). `txd demo` makes a table to try it on. Catalogs:
Hadoop, REST with its authentication, Hive Metastore, a table by path (decision 12); storage:
local and S3. A million-file table is explored without holding its files (decision 6). The read
path grows in `explore`, not in commands (decision 11). 516 tests.

Code comments still name use cases by old ids (`R6`, `R17`); the roadmap no longer defines them.
Docs do not use them.

## Modules

Eight sbt modules under `modules/<name>/src/` (decision 9). Dependencies point one way: `core` ←
the implementations ← `app`, and `core` ← `explore` ← `app`. No implementation depends on another
or on `explore`, except in its tests.

| Module | What lives there |
|---|---|
| `core` (`io.github.visorgood.txd`) | The model and the contract a format implements, one file per axis (`Catalog`, `Table`, `File`, `Storage`); `Navigation` (`Node`, `Source`, `Loads`); `Tab`, `Panels`; `Health` (`Finding`, `Threshold`, `CheckResult`, `Bars`); `Render`; `Failure`; `Path` (a table by path); `LocalStorage`. No library. Its surface is settled (decision 10). |
| `explore` | The TUI's runtime: `Explorer` (state and `update`, pure), `Explore` (the loop, Cats Effect and fs2), `View` (layout at a width, pure), `Last` (the panel memo). No TamboUI. |
| `iceberg` | Reads, one object each and the only code that reads a table's files: `MetadataReads`, `ManifestReads`, `PartitionReads`, `StorageReads`, `PuffinReads`, over a `TableContext`. `Decode`, the one place Iceberg's Java values become the model. `Catalogs` (`RestAuth`, `RestAccess`), `IcebergTree`, `IcebergPanels`, `MetadataPanels`, `PuffinTree`, `IcebergPath`, `FileIOStorage`. Health: `HealthReads`, `HealthChecks` (pure), `HealthTabs`. `Lake`, the demo's table. |
| `parquet` | `Parquet` (the only caller of parquet-hadoop), `ParquetTree`, `ParquetPanels`. Knows no table format. |
| `orc` | `Orc` (the only caller of orc-core `nohive`), `OrcTree`, `OrcPanels`. Knows no table format. |
| `hive` | `Hms` (the metastore's Thrift API by hand), `HiveCatalog`. Hands an Iceberg table's `metadata_location` on. |
| `aws` | `S3Storage`, `AwsFailures`; the AWS SDK with SSO and Sign-In, and iceberg-aws. |
| `app` | `Main`, `Cli`, `Demo`, `CatalogsFile`, `Tui` (the only place that imports TamboUI), `Modules` (the composition root). |

## Toolchain

| | Version | Pinned in |
|---|---|---|
| Scala | 3.10.1 | `build.sbt` |
| sbt | 2.1.2 | `project/build.properties` |
| JDK | 21 | `.java-version` (jenv) |

- **Scala is on the `Next` line, not LTS, deliberately.** Do not drop to 3.3.x; do keep up with
  `Next` minors – 3.9 got no patch after 3.9.0.
- **Do not bump the JDK.** Iceberg targets 11/17/21 and Hadoop's client breaks on newer ones. A
  JDK 26 on the development machine must not be selected.
- groupId `io.github.visorgood`; every module has a subpackage of its own name; Apache 2.0.

## Commands

```bash
sbt compile               # every module; sbt core/compile for one
sbt "testOnly *"          # every test – `sbt test` is testQuick in sbt 2
sbt "iceberg/testOnly *"  # one module's
sbt "run ls /tmp/wh"      # the application
sbt stage                 # the launcher: target/out/jvm/scala-3.10.1/txd/universal/stage/bin/txd
sbt app/Universal/packageBin  # the release archive for this platform
sbt scalafmtAll           # format; scalafmtCheckAll for CI
sbt dependencyUpdates     # libraries only, not plugins
```

Tables to try things on:

```bash
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Warehouse /tmp/wh"               # the fixture warehouse
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Lake /tmp/wh 20000"              # lake.pageviews, real files (txd demo makes it at 3 000)
sbt "app/Test/runMain io.github.visorgood.txd.app.OrcTable /tmp/wh"                        # staging.events_orc
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.BigTable /tmp/big 1000000 5000 1000"  # a million files, metadata only
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.BigFile /tmp/bigfile 2048 16"     # one 2 GiB Parquet file
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.ProductionTable /tmp/prod"       # prod.events, for its health
sbt "app/Test/runMain io.github.visorgood.txd.app.ScaleBench /tmp/big/big/events"           # what exploring a table costs
```

## Docs

- `README.md` – the product page. Images in `docs/images/` are rendered from `explore` in tmux by
  `render.py`, the GIF by `demo.py`, the coverage card by `coverage.py` (its axes mirror
  architecture.md's table).
- `docs/usage.md` – what works today. `docs/diagnostics.md` – the rule checks follow, and every
  check of the health screen; a new check is added there with its code.
- `docs/roadmap.md` – what comes next, briefly. `docs/architecture.md` – the axes and decisions
  1–14; code refers to decisions by number.
- `docs/model.md` – Iceberg's entities as `txd` reads them. `docs/tui.md` – how `explore` is
  built.
- `dev/lakekeeper-aws/`, `dev/hive-metastore/` – test stands, step by step. Without Docker,
  `sbt "hive/Test/runMain io.github.visorgood.txd.hive.Metastore 9083"` runs the tests' metastore.

## Design constraints

- **Each format in its own terms** (decision 1): nothing is translated into another format's
  vocabulary. The axes – catalog, table format, file format, storage – are traits with one
  implementation per case, wired in `Modules`.
- **Iceberg's names, spelled exactly.** A command that reads a table is named after Iceberg's
  metadata table (`snapshots`, `refs`), one that writes after its procedure. Before introducing a
  noun, check whether the format has one.
- **Conformance only**: every threshold is the table's own or its format's default, and a finding
  says which (`docs/diagnostics.md`). No thresholds of the tool's own, no score.
- **Iceberg Java is the metadata layer**: prefer its APIs to reimplementing the spec.
- **Open sets**: `FileFormat` (Iceberg's File Format API makes formats pluggable), catalogs asked
  for what they support rather than assumed uniform, output as a codec rather than a flag in each
  command.
- **A library only when a task needs it.** Cats Effect was added and removed on 2026-09-06 when it
  bought nothing; it and fs2 came back on 2026-12-10 for `explore` alone, because a load the user
  walked away from has to stop. The one-shot commands are plain Scala. A new dependency needs a
  reason beyond being current.

## Releasing

A release is a tag: `git tag v0.6.0`, `git push origin v0.6.0`. `.github/workflows/release.yml`
tests the commit, builds four archives (macOS arm64 and x64, Linux x64 and arm64), publishes them,
writes the formula into `Visorgood/homebrew-tap` – edit `packaging/homebrew/txd.rb`, never the tap –
and installs from the tap on each platform. The tap token is the Actions secret
`HOMEBREW_TAP_TOKEN`, a fine-grained token with *Contents: Read and write* on `homebrew-tap` alone.
A failure before "Publish the release" published nothing: delete the tag, fix, tag again. A
published version is never replaced: fix, and release the next patch. Before a release that
changes authentication or S3, run the checks of `dev/lakekeeper-aws`.

## Working with the author

The author is an experienced data engineer using this project to learn Scala and the Typelevel
stack. **Learning is the primary goal; shipping speed is not.**

- Explain the options and trade-offs rather than only producing an answer; where a fast path and
  an instructive one diverge, name both.
- Do not reach for a library that hides a mechanism worth understanding.
- Leave `git commit`, tagging and scaffolding to the author: prepare the change, hand over the
  command.

## Conventions

- **Names say what a thing is to the tool** (decision 2). An address is a `…Ref`; a catalog name
  is structured (`Namespace`, `TableName`), never a dotted string. Factories are named for their
  axis (`CatalogConnector`, `TableFormat`, `FileFormat`, `StorageProvider`), what they open for
  what it does (`CatalogConnection`, `TableReader`, `File`, `Storage`); implementations are
  prefixed (`IcebergTable`, `ParquetFile`). `core` takes no name a wrapped library uses for
  something else.
- **Tests**: munit 1.3.6 (`FunSuite`, `FunFixture`), munit-cats-effect for the `explore` loop,
  munit-scalacheck where examples miss – aim generators at boundaries. Tests live in the module
  that owns what they test; `core`'s `Toy` is a format with no library; what spans modules is
  tested in `app` (`test->test`).
- **Formatting**: scalafmt, `maxColumn = 120`; `.sbt` files excluded. Run `sbt scalafmtAll`
  before committing.
- **Compiler flags** by hand in `build.sbt`: `-Wall`, `-Werror`. E235 on enum cases is a false
  positive, silenced by message.
- **Errors**: libraries throw; each module's `FailureTranslation` turns that into a `Failure` once,
  at the edge. A failure is a value (`Loadable.Failed`) until a panel shows it.
- **Effects**: concrete `IO`, in `explore` only. No tagless final.
- **Licence header** on every source file, then a blank line; keep the year 2026:
  `// Copyright 2026 Viacheslav Inozemtsev` and `// SPDX-License-Identifier: Apache-2.0`.

## Gotchas

Things that have cost time.

**sbt 2**
- `sbt test` runs only what changed (testQuick, cached across `clean`). Use `sbt "testOnly *"`.
- The thin client joins quoted commands into one: one command per `sbt` call.
- Output is under `target/out/jvm/scala-<version>/<project>/`; most sbt docs online are sbt 1's.
- It caches a successful compile and does not print its warnings again – hence `-Werror`.
- `reload plugins` leaves the server a meta level down (`testOnly *` finds no tests). Kill the
  server and `rm -rf project/project`.
- `dependsOn(m % "compile->compile")` drops `m`'s runtime dependencies from the archive; `app`
  uses `"compile;test->test"`.
- `scala-library` is published at the Scala 3 version since 3.8. Check plugin claims ("no sbt 2
  release") before repeating them.

**The explorer**
- A table's first child is its health: tests that walk the tree by keys step past it.
- Partitions open a field at a time (`PartitionIndex.levels`), under a node per spec once files are
  under two: a walk to a partition steps through those. `docs/images/demo.py`'s walk does too.
- A panel is kept for what it reads (`PanelKey`): a node whose panel reads a source it does not
  name in `needs` or `feeds` shows a stale panel.
- Answers no open node reads are dropped past `Retained`'s budgets; a tree label that reads a load
  of its own loses that detail.
- A file node's identity is its storage, path and session, never its hints (second parameter
  list); with hints in, a key press hashed 2 000 columns' metrics.
- A cancellable load waits `Explore.Settle` (120 ms): a test cancelling mid-read waits for the read
  to start.
- Quitting starts a fetch's cancel, never awaits it (`Explore.abandonable`): a socket read may
  ignore an interrupt.
- `r` below a table reloads the table (`Source.reopens`, on `Opened`), then walks back down by
  labels (`Explorer.restore`): a node whose label changes on reload is not found again.
- A grid's first column stops shrinking at `View.KeyWidth`; `optional` columns are left out from
  the right when the rest still do not fit, then any column but the first, whole. A new grid names
  its optional columns, so that what matters most – a verdict – is not the first to go.

**Iceberg**
- A deletion vector is told apart by `FileRow.ref` – its Puffin path and content offset – never
  by path: one Puffin file holds the vectors of many data files.
- A table opened at an older `metadata.json` is pinned (`PinnedOperations`); `storage` counts the
  newest version's files as named too, or the live files would be orphans.
- A big table is three reads, never one: `PartitionReads.partitions`, `.files`, `.metrics`. The
  reader reuses its partition struct – copy values out; key partitions by spec id and values,
  never `partitionToPath`.
- `ManifestEntry` is package-private: entries' status is read as plain Avro, beside Iceberg's
  reader for live files. Nothing else needs parsing by hand.
- `total-records` counts deleted rows under merge-on-read; deletes are never summed into rows.
- A REST catalog sends metadata inline: `describe` needs no storage. `RestCatalog` (tests) serves
  only the routes used and answers 501 to the rest.
- The REST client asks for no access delegation unless told: `RestAccess.VendedCredentials` sends
  the `X-Iceberg-Access-Delegation` header.
- OAuth2 renewal by token exchange fails on most identity providers: `RestAuth.ClientCredentials`
  sets `token-exchange-enabled` false.
- A table by path picks its metadata file by number; `LocalStorage` hides `.crc` files, or each
  is an orphan.
- Hadoop's local file system starts a process per file listed: local paths are read with
  `LocalStorage` (77 s against 3 s).
- `Lake` dates its commits over the three months up to yesterday: Iceberg stamps a commit with the
  clock, so `Lake.backdate` moves every stamp of each `metadata.json` afterwards, by the step it
  was written in, and writes it again with its checksum.
- Only `staging.pageviews` and `Lake` write real Parquet; other fixture tables name files that do
  not exist. `iceberg-data` and `iceberg-parquet` are main dependencies for `Lake` alone (+2.9 MB);
  every footer read is parquet-hadoop's.

**Files**
- Bounds are spelled by `core`'s `Bounds` on both sides of a Check tab – `Decode.human`,
  `Parquet.minMax`, `Orc.statsOf` – and compared by the table's type name.
- A `file:` location is taken as written (`LocalStorage.pathOf`): PyIceberg writes `%3D` in a
  path and means it.
- ORC counts values without nulls, keeps only `hasNull`, and Iceberg records 0 nulls for a null
  struct's field (`IcebergOrcSuite` pins it). Its row index stride is at least 1 000.
- `FileHints.properties` keys (`orc.field-id-attribute`) are spelled in two modules – the one
  contract the compiler does not check.
- parquet-mr writes no bloom filter for a fully dictionary-encoded chunk, and without an NDV
  allocates 1 MiB per column per row group.

**Catalogs and storage**
- Hive 4 removed `get_table`; Hive 2.3 added the `_req` calls. `hive` tries the new first. A
  Thrift socket is one call at a time.
- `iceberg-aws` brings no SDK: `s3`, `kms` and `sts` are named in `build.sbt`; Netty is excluded
  per dependency. Something building an `S3AsyncClient` would fail.
- `StorageSuite`'s `S3Server` serves `InMemoryFileIO`'s map, read by reflection for listing.
- Whoever opens a `Storage` closes it; a table's own `FileIO` belongs to its catalog.
- The catalogs file is read with snakeyaml-engine's `Compose`, never `Load` (`0123` stays text,
  lines are kept); duplicate keys are checked by hand.

**Packaging and the JVM**
- The archive carries a jlinked Java of the modules `jlinkModules` lists. A missing one fails only
  from the archive: check a new dependency from `stage` with no other Java on the `PATH`.
  `jdk.crypto.ec` and `jdk.security.auth` are loaded by name.
- `THIRD-PARTY-LICENSES.md` in the archive is sbt-license-report's list of what is in `lib/`; the
  texts of licences other than Apache 2.0 are vendored in `packaging/licenses/`. A new dependency
  under another licence needs its text added there by hand.
- The launcher passes every argument to txd: `set -- --` in `bashScriptExtraDefines` ends the
  native-packager script's own options (`-h`, `-v`, `-D…`, `-J…`). JVM options go in `JAVA_OPTS`.
- The version comes from git (sbt-dynver); CI checks out with `fetch-depth: 0`. From classes it
  is `unknown`.
- `%,d`, `%.1f`, `toLowerCase` follow the locale: format by hand, name `Locale.ROOT`
  (`LocaleSuite` checks).
- An enum case cannot have a field named `ordinal`.
- Hadoop's `ShutdownHookManager$2` error after `sbt run` is harmless.
- TamboUI's Panama backend needs Java 22: use `tamboui-jline3-backend`. `iceberg-arrow` breaks on
  Java 25.
- Do not embed DuckDB, Polars or DataFusion: native code rules out a native image.

## Related projects

Checked 2026-12-20; the README's table compares them.

- [TableSleuth](https://github.com/jamesbconner/TableSleuth) – Python (PyIceberg, PyArrow,
  DuckDB), Iceberg and Delta, a Textual TUI and a web UI; no REST catalog. Its compaction advice
  uses thresholds of its own – the opposite of `txd`'s conformance rule. Last release 0.6.1,
  February 2026.
- iceberg-meta (Python, PyIceberg): JSON and CSV output, snapshot diff, a health report of its
  own. 0.2.5, March 2026.
- icepeek (Rust, iceberg-rust): rows with filters, time travel; REST only. 0.1.0, February 2026.
- icefloor (Python, PyIceberg): Parquet footers, Azure, a Unity Catalog guide. 0.2.0, October
  2026.
- PyIceberg CLI: lists and describes, creates and drops, JSON output; no interactive mode.
- `apache/iceberg-go`'s CLI: expire-snapshots, orphan cleanup, rollback.
