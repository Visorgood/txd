# TUI

`txd explore <catalog>` opens a catalog as a tree you walk with the keyboard, and shows
the selected node in a panel beside it. The catalog can be a single table with none behind it – its
directory or one of its metadata files, local or in S3 (`R13`; [usage.md](usage.md)) – and is then a
catalog of that one table. The tree goes from the catalog down to a single column of
a single row group, and to the pages in it:

```
warehouse ▸ namespace ▸ table ▸ metadata
                              ▸ snapshots ▸ snapshot
                              ▸ manifests ▸ manifest
                              ▸ partitions ▸ partition ▸ file ▸ row group ▸ column chunk
                              ▸ storage
                              ▸ refs
```

A table's children follow Iceberg's layers as they stack – `metadata.json`, the snapshots it
lists, their manifests, the files those list, the storage under it all – and then the refs,
which only name snapshots.

`explore` is where the read path grows; the CLI keeps `ls`, `describe`, `snapshots` and `refs`
(docs/architecture.md, decision 11).

| Node | Tabs | What it shows |
|---|---|---|
| table | Overview, Schema, Partitioning & Sorting, Properties | `describe` |
| metadata | Log, Schemas, Specs, Statistics | earlier `metadata.json` files; each move of `main`, rollbacks marked; every schema with what changed; specs and sort orders; Puffin and partition statistics files |
| statistics file | File; then its format's: Blobs, Footer for Puffin, the Parquet tabs for partition statistics | which snapshot it is for, whether that is the current one; the blobs – type, columns, snapshot, offset, length, compression, properties |
| snapshots | – | the history; each snapshot opens on its own |
| snapshot | Snapshot, Changes, Manifests | every summary key; the files it added and removed; its manifest list |
| manifests, manifest | Manifest, Entries | the current manifest list; a manifest's partition summaries, and every entry with its status – added, existing, or deleted (a tombstone) – and the snapshot that wrote it |
| partitions, partition | – | the current snapshot's partitions, summed as Iceberg's `partitions` table sums them; a partition's sums at once, its files once read |
| file | File, Columns, Deletes; then its format's: Row groups, Footer, Check | the manifest entry; the footer; the two set side by side: records, value and null counts, bounds |
| row group | – | its column chunks and their statistics |
| column chunk | Chunk, Pages | storage, statistics, whether the dictionary filled up and fell back to plain; the page index: each page's rows, offset, size, nulls and bounds |
| storage | Summary, Orphans, Missing, Other | the location listed against everything the metadata names (R16, a report only) |
| refs | – | branches and tags |

**A file is named by its name alone.** The table's location is the root, the content and the
partition say where under it, and a full path in every row would push the rest off the pane. The
exceptions are where the path is the point: a file named outside the table's location, and one
spelled with another scheme. Orphans, which have no partition, are shown by directory and name.

**`VS LARGEST`** is the column of bars beside a size: each row's size against the largest in the
same grid – the largest row has the full bar. A bar is never a share of a total, and never a
judgement.

This note records why it is built the way it is, so the next change can be checked against the
reasons.

## Decision

**Terminal, not browser.** Data and platform engineers work over ssh, on bastions and inside
pods, where a terminal is always there and a forwarded port often is not. One binary, keyboard
first. What a terminal does badly – fine charts, very wide tables – is a cost accepted here.

**TamboUI, immediate mode only.** TamboUI draws widgets into a buffer and diffs it onto the
terminal. Its higher layers (`TuiRunner`, the Toolkit DSL, CSS) are not used: the event loop, the
state and the threads are ours, written with Cats Effect and fs2. TamboUI is a Java library, but
the Java is confined to `Tui.scala`, the way the Iceberg API is confined to the iceberg module's
reads.

## The libraries considered

Checked 2026-12-10 against Maven Central and each project's git history.

| Library | Language | What it is | State |
|---|---|---|---|
| **TamboUI** | Java | Ratatui-style: immediate mode, widgets, charts | 0.7.0 (Nov 2026); 31 authors, 155 commits since September |
| TUI4J | Java | port of Bubble Tea, with Bubbles and Lip Gloss | 0.3.5; active, but 448 of 707 commits by one author |
| TermFlow | Scala 3 | Elm architecture, Tree/Table/Tabs widgets | 0.4.0; one main author, no commit since 2026-06-15 |
| layoutz | Scala | static layout DSL plus a small Elm runtime | 0.8.0; active, one main author; raw mode via `stty` (no Windows) |
| tui-scala / jatatui | Scala / Java | ports of Ratatui | 0.0.x, one author |
| Lanterna, Jexer | Java | curses-style and Turbo Vision-style windowing | mature, dated; no charts |
| Mosaic, Kotter | Kotlin | Compose for the terminal; console DSL | not usable from Scala |

Why TamboUI over the Scala-native options:

- **Cancellation.** A load the user has walked away from must stop. TermFlow and layoutz run
  effects as `Future`, which cannot be cancelled; TUI4J brings its own Bubble Tea runtime.
  TamboUI's immediate mode has no runtime at all, so the loop can be fs2 and a load can be a
  cancellable fiber.
- **Charts.** Sparkline, bar chart, line chart and gauge are there for file-size distributions,
  partition skew and row-group fill when the reads below `metadata.json` arrive.
- **Breadth of maintenance.** Every modern JVM option is under two years old and pre-1.0; TamboUI
  is the one with a team rather than a single author.

Known costs:

- **The API is declared unstable.** Pin the version; keep every `dev.tamboui` import in `Tui.scala`.
- **The Panama backend is compiled for Java 22** (class version 66) and does not load on the JDK 21
  this project pins. The JLine 3 backend is used instead.
- **Widget state is mutable** (`ListState`, `TabsState`). Only the tree's scroll offset is kept
  in one across frames, inside `Tui`, because it depends on the pane's height; everything else is
  recomputed from the immutable `Explorer` every frame.

## Architecture

```
 keys, resizes ─┐
                ├─▶ Stream[IO, Msg] ─▶ Explorer.update(state, msg) ─▶ (state', cmds)
 load results ──┘                                                       │        │
        ▲                                                               ▼        ▼
        └──────────────── fiber per load ◀─── Loads.run(cmd)      Tui.draw(state')
```

| File | Module | Role |
|---|---|---|
| `Navigation.scala` | `core` | the protocol: `Node`, `Source`, `Loads`, `Loadable`; the catalog's own nodes and sources |
| `Tab.scala`, `Panels.scala` | `core` | what a panel shows, as values; the pieces every format's panels share – pure |
| `Explorer.scala` | `explore` | state, `Msg`, `Cmd`, `update`, the tree as rows – pure, and generic over `Node` |
| `Explore.scala` | `explore` | the loop, and the loads `Cmd` asks for: it runs any `Source` it is given |
| `View.scala` | `explore` | a panel's layout at a given width – pure |
| `IcebergTree.scala`, `IcebergPanels.scala`, `MetadataPanels.scala` | `iceberg` | Iceberg's nodes and sources, and what their panels hold: the table and its files; the metadata layer |
| `ParquetTree.scala`, `ParquetPanels.scala` | `parquet` | a Parquet file's nodes and its footer load, and their panels |
| `Tui.scala` | `app` | keys in, frames out; the one palette – TamboUI |
| `Main.scala` | `app` | `explore` itself: opens the catalog, then the screen, then the loop at the catalog's root |

The explorer knows no format: it asks the selected node for its title and tabs, each row's node
for its label, hint, tone and children, and runs whatever sources they name. A table is opened by
the format its catalog says it is in, and from there down every node belongs to that format –
and below a file, to the file's format.

**Loads are keyed by where they come from.** A `Source[A]` is a read described as a value – a
Command: it is the key its answer is filed under, and `fetch()` performs it. Its type parameter is
what it yields: `IcebergSource.Partitions(table)` is a `Source[PartitionIndex]`,
`FooterSource(file)` a `Source[ParquetFooter]`. The state keeps one map from source to
`Loadable[A]` (`Loads`), and several nodes read the same entry: every partition of a table draws
from its one `Partitions` load, every file of a partition from that partition's load, and a file's
row groups and column chunks from its one footer load. A node does not own a load; it names the
sources it `needs` for its panel and the one that `feeds` its children.

| Source | Module | Read | Cost |
|---|---|---|---|
| `Listing` | `core` | `listNamespaces`, `listTables` | one catalog call each |
| `Opened` | `core` | `loadTable`, then the table's format opens it | `metadata.json` only – inline over REST |
| `Description`, `History`, `Refs` | `iceberg` | the opened table, in memory | none |
| `Partitions` | `iceberg` | scan planning without column stats, summed per partition, plus the delete matching | every manifest of the current snapshot, once |
| `Partition` | `iceberg` | one partition's live files, without column stats | the manifests of its spec whose bounds include it |
| `FileMetrics` | `iceberg` | one file's column metrics | the one manifest that lists it |
| `Snapshot` | `iceberg` | one snapshot's manifest list, and the manifests it wrote | the manifest list, and its own manifests |
| `Manifests` | `iceberg` | the current manifest list | one file |
| `ManifestEntries` | `iceberg` | one manifest | one file |
| `Metadata` | `iceberg` | the opened table's `TableMetadata` | none |
| `StorageScan` | `iceberg` | the table's location listed, against every manifest of every snapshot | a full listing and every manifest, read in the worker pool: run only on the `storage` node, and cancelled when you move on |
| `FooterSource` | `parquet` | the last bytes of one Parquet file | a length and two reads, through the table's `FileIO` |
| `PageIndexSource` | `parquet` | one column chunk's column and offset index | two small reads near the footer |

**Panels are values.** Each node turns its loaded values into tabs – through its format's
panels object, `IcebergPanels` or `ParquetPanels` – and the explorer titles them into
`Panel(title, tabs)`. A tab is a list of sections – facts, grids, plain text, prose – and every
cell carries a `Tone` (heading, type, path, bad, …) instead of a colour; so does every node, for
its row in the tree. `View.lines(tab, width)` lays a tab out as lines of toned runs:
grid columns sized to their content, then shrunk from the widest shrinkable column down when the
pane is too narrow (a path keeps its end, a value its start, a number never shrinks); prose and a
title's note wrap at the pane's width, which the screen tells the explorer with how many lines fit,
so that scrolling stops at the last line at that width. A tab bar too narrow for every tab keeps
the current one in it, with `‹` and `›` for what is out of sight. `Tui` maps tones to styles in one
function, so the palette is in one place and every panel is tested as plain text: yellow for what
asks for a fix, a soft blue for what is only worth noticing, a colour of their own for bars.

Rules the loop keeps:

- **One writer.** Only `update` changes the state, on one fiber, one message at a time. A load
  never touches the state: it offers a message, and `update` decides what the answer means.
- **Loads are described, not run, by `update`.** It returns `Cmd` values, which is what makes it
  testable without a catalog or a thread.
- **Moving the selection cancels every load nothing still needs.** A load is needed while the
  selected node draws from it or an open node lists its children from it, so opening a file and
  walking past it keeps its footer coming, and walking past a closed one stops it. A source can
  ask not to be cancelled: a catalog's listing does, since it is one cheap call and also builds
  the tree.
- **An answer can reveal more needs.** A table is opened first; only then does its format say
  what its panel reads. So when a load lands, `update` asks for whatever the selected node and
  the open nodes now need – the same rule as when the selection moves.
- **Everything runs under a `Supervisor`.** Leaving `explore` cancels whatever is still in flight;
  then the terminal is given back, and only then are the session's stores and the catalog closed.
- **Cancellation interrupts the thread** (`IO.interruptible`), and does not wait for it. A local
  file read stops; a socket read inside Iceberg's HTTP client may ignore the interrupt, and
  Cats Effect would wait for it to return – on quitting, with the terminal still in raw mode. So
  each fetch runs on a fiber of its own whose cancel is started, not awaited: the answer is
  dropped, and closing the catalog ends the read.
- **A failure is retried by going back to it.** A failed answer stays, so the tree marks it, until
  the user selects or opens its node again; then it is asked for again. Not when another load
  answers: a source that keeps failing would be read in a loop. `r` reads again what the selected
  node reads, answered or not.

## Tests

- `ExplorerSuite` (`explore`) – `update` alone, over `core`'s `Toy`: a catalog, a table format
  and a file format with no library behind them. Navigation, which loads are asked for, which
  are cancelled, tabs; every answer is a message, so nothing is read.
- `ViewSuite` (`explore`) – layout: column widths, shrinking, cutting, heights.
- `IcebergTreeSuite` (`iceberg`) – Iceberg's nodes over made-up files, with a stand-in file
  format: partitions, labels, tags, and the handover of a file to its format.
- `ParquetTreeSuite` (`parquet`) – a Parquet file's row groups and column chunks over a made-up
  footer, and its tabs before, after and instead of the footer.
- `PanelsSuite` (`iceberg`) – what Iceberg's panels say, built from the fixture's real files.
- `FilesSuite` (`iceberg`), `ParquetSuite` (`parquet`) – the reads below a table:
  `PartitionReads.partitions`, `files` and `metrics`, and `Parquet.footer` on a file
  parquet-hadoop writes there.
- `IcebergParquetSuite` (`app`) – Iceberg's files read as Parquet: what the manifests record
  agrees with what the footers say.
- `StorageSuite` (`app`) – the same reads from S3: a REST catalog vending keys, `S3FileIO`
  reading over HTTP from a test S3 endpoint that checks which keys it was sent.
- `TuiSuite` (`app`) – keys, and whole frames drawn into a TamboUI `Buffer` and compared as text.
- `ExploreSuite` (`app`) – the real loop, every real module, driven by a scripted screen: against
  a `HadoopCatalog`, from the warehouse down to one column chunk of a real Parquet file; against
  `RestCatalog`, where the files fail as they should, because its `FileIO` refuses all storage;
  and against a catalog that hangs until interrupted – which proves `Cancel` does the
  interrupting, not the shutdown.

`staging.pageviews` in the fixture is the table with real files: Parquet written by Iceberg's own
writer, small row groups and pages, a partition-spec change, one equality-delete and one
position-delete file. Every other fixture table has metadata for files that do not exist, so a
file below them says `the table names a file storage does not have` – what a real table shows
when its files were deleted outside Iceberg.

Two more fixture tables have something to show above the files:

- `staging.pageviews` also has a partition statistics file, and files nothing names: two old
  enough to be orphans and one too new to tell – its `storage` node.
- `staging.raw` has a past in its `metadata` node: three schema changes (columns added,
  renamed, widened, dropped), a partition spec and a sort order added, an overwrite that leaves a
  manifest with a deleted and an existing entry, a rollback, and a Puffin statistics file for the
  current snapshot and for the one rolled back from.
- `staging.events_v3` has a column with a v3 default (`region`, `eu`).

To see it by hand – `staging.pageviews` is the table to open below its partitions:

```bash
sbt stage
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Warehouse /tmp/wh"
target/out/jvm/scala-3.10.1/txd/universal/stage/bin/txd explore /tmp/wh
```

## Keys

The arrows move in one pane at a time: the tree, or the panel. The pane they move in has the
bright frame, and the status line lists its keys.

| In the tree | Does |
|---|---|
| ↑ ↓ `j` `k`, Home, End | move |
| → `l` Enter | open; on an open node, step into its first child |
| ← `h` | close; on a closed node, go to the parent |
| Tab | the panel takes the arrows |
| `[`, `]` | previous and next tab of the panel |
| Page Up, Page Down | scroll the panel |
| `/` and text | go to the first row on screen whose name holds it, whatever the case; Enter keeps it, Esc goes back |
| `n`, `N` | the next and the previous row the last search finds, round the end |
| `r` | read again what the selected node reads, and close what is open below it; on a table, open it again as its catalog has it now |
| `q`, Esc, Ctrl-C | quit; while a search is typed, `q` is a letter and Esc gives the search up |

The letters act on the same keys in a Cyrillic layout – Russian, Ukrainian, Belarusian: `й` quits,
`к` reloads, `о` `л` move. A terminal sends the letter, not the key, so the explorer reads `й` as
`q`; a search is typed as it is.

| In the panel | Does |
|---|---|
| ↑ ↓ `j` `k` | scroll a line |
| Page Up, Page Down, Home, End | scroll a screenful, or to an end |
| ← → `h` `l`, `[` `]` | previous and next tab |
| Tab, Esc | the tree takes the arrows back; the selection is where it was |
| `/`, `n`, `N` | search the tree, which takes the arrows |
| `r` | reload, as in the tree |
| `q`, Ctrl-C | quit |

A trackpad or wheel scrolls whichever pane has the arrows: Terminal and iTerm2 send it as ↑ and
↓ on the full-screen view.

**Moving is cheap.** A load waits a moment (120 ms) before it reads, and one the selection leaves
in that time is cancelled having read nothing: holding ↓ through a thousand partitions reads
none of them. A panel is kept for what it is drawn from – the node and the answers of the loads
it needs – so going back to a node a moment later shows it at once. Answers are kept for the last
few dozen nodes visited, and a few more of those that took a second or more – storage, a
partition index – so a walk through files does not push those out.

**Big tables** (decision 6). Opening `partitions` sums them in one planning pass and keeps no
file; a partition's files are read when it is selected, and a file's column metrics when it is.
A grid of partitions, files or a storage report's files stops at a thousand rows and says so; the
tree lists every partition and file, and only the rows in view are drawn. Two tables to try it
on: the first lived in, with every file real, added to the fixture's warehouse; the second a
million files of metadata only, whose data files are missing by design.

```
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Lake /tmp/wh 20000"
txd explore /tmp/wh
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.BigTable /tmp/big 1000000 5000 1000"
txd explore /tmp/big/big/events
```

`lake.pageviews` has 20 000 files of 500 rows over 90 days, a manifest per commit, a partition
spec that gains `country` on day 30 and a column `referrer` halfway, position deletes, one
equality delete, the first four days compacted into files of three row groups, statistics files,
tags, and three files no snapshot names.

## Not yet

- **No remote signing.** Partitions, files and footers are read through the table's `FileIO`:
  local paths directly, `s3://` with `S3FileIO` and the keys a REST catalog vends with each table,
  or the client's own (`access: client-keys`, and every table by path). A catalog that only signs
  requests is not supported yet. When storage refuses, the panel says `access denied by storage`,
  with the store's own answer (`Forbidden … Status Code: 403`) under it.
- **No progress for long loads.** Summing a million files' partitions takes seconds, and the
  panel says `loading…` until it is done.
- **Only the current snapshot's files.** A snapshot opens onto the files it changed and its
  manifests, not onto the table as it was then.
- **Pages are known from the page index only.** A file written without one shows no pages: reading
  the page headers themselves means reading the chunk.
- **Parquet, ORC and Puffin only.** Avro files have no blocks shown. An ORC stripe is known from
  its footer and its row index; its bloom filters are not read, and a column below a list or a
  map has no null count, since ORC counts the elements. A Puffin file shows its blobs as its
  footer describes them; a blob's bytes – a sketch, a deletion vector's bitmap – are not decoded.
- **Search finds what is on screen only**: an open node's children, not a closed one's, which may
  not have been read. No filter, no mouse.
- **A grid's header scrolls away** with its rows; it does not stay at the top.
- **A grid wider than the pane even at its narrowest is clipped** at the right edge.
