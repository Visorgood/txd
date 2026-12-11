# TUI

`txd explore <catalog>` opens a catalog as a tree you walk with the keyboard, and shows
the selected node in a panel beside it. The tree goes from the catalog down to a single column of
a single row group:

```
warehouse ▸ namespace ▸ table ▸ partitions ▸ partition ▸ file ▸ row group ▸ column chunk
                              ▸ snapshots
                              ▸ refs
```

This note records why it is built the way it is, so the next change can be checked against the
reasons.

## Decision

**Terminal, not browser.** Data and platform engineers work over ssh, on bastions and inside
pods, where a terminal is always there and a forwarded port often is not. One binary, keyboard
first. What a terminal does badly — fine charts, very wide tables — is a cost accepted here.

**TamboUI, immediate mode only.** TamboUI draws widgets into a buffer and diffs it onto the
terminal. Its higher layers (`TuiRunner`, the Toolkit DSL, CSS) are not used: the event loop,
the state and the threads are ours, written with Cats Effect and fs2. TamboUI is a Java library,
but the Java is confined to `Tui.scala`, the way the Iceberg API is confined to `Iceberg.scala`.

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
  effects as `Future`, which cannot be cancelled; TUI4J brings its own Bubble Tea runtime. TamboUI's
  immediate mode has no runtime at all, so the loop can be fs2 and a load can be a cancellable fiber.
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

| File | Role | Depends on |
|---|---|---|
| `Explorer.scala` | state, `Source`, `Loads`, `Msg`, `Cmd`, `update`, the tree as rows — pure | `Model`, `Panels` |
| `Panels.scala` | what each node's panel holds: tabs of sections of cells — pure | `Model`, `View`, `Render` |
| `View.scala` | the panel as values, and its layout at a given width — pure | nothing |
| `Explore.scala` | the loop, and the loads `Cmd` asks for | Cats Effect, fs2, `Iceberg`, `Parquet` |
| `Tui.scala` | keys in, frames out; the one palette | TamboUI |

**Loads are keyed by where they come from.** `Source[A]` is a GADT: `Source.Files(table)` is a
`Source[TableFiles]`, `Source.Footer(table, path)` a `Source[ParquetFooter]`. The state keeps one
map from source to `Loadable[A]` (`Loads`), and several nodes read the same entry: every
partition, file, row group and column chunk of a table draws from that table's one `Files` load,
and a file's row groups and column chunks from its one `Footer` load. A node does not own a load;
it names the sources it `needs` for its panel and the one that `feeds` its children.

| Source | Read | Cost |
|---|---|---|
| `Listing` | `listNamespaces`, `listTables` | one catalog call each |
| `Description`, `History`, `Refs` | `loadTable` | `metadata.json` only — inline over REST |
| `Files` | scan planning with column stats, plus the delete manifests | every manifest of the current snapshot |
| `Footer` | the last bytes of one Parquet file | two reads of the file, through the table's `FileIO` |

**Panels are values.** `Panels` turns the loaded values into `Panel(title, tabs)`; a tab is a
list of sections — facts, grids, plain text — and every cell carries a `Tone` (heading, type,
path, bad, …) instead of a colour. `View.lines(tab, width)` lays a tab out as lines of toned runs:
grid columns sized to their content, then shrunk from the widest shrinkable column down when the
pane is too narrow (a path keeps its end, a value its start, a number never shrinks). `Tui` maps
tones to styles in one function, so the palette is in one place and every panel is tested as
plain text.

Rules the loop keeps:

- **One writer.** Only `update` changes the state, on one fiber, one message at a time. A load
  never touches the state: it offers a message, and `update` decides what the answer means.
- **Loads are described, not run, by `update`.** It returns `Cmd` values, which is what makes it
  testable without a catalog or a thread.
- **Moving the selection cancels every load nothing still needs.** A load is needed while the
  selected node draws from it or an open node lists its children from it, so opening a file and
  walking past it keeps its footer coming, and walking past a closed one stops it. Listings are
  never cancelled: they are one cheap call each, and a half-finished one is still worth finishing.
- **Everything runs under a `Supervisor`.** Leaving `explore` cancels whatever is still in flight
  before the catalog it reads from is closed.
- **Cancellation interrupts the thread** (`IO.interruptible`). A local file read stops; a socket
  read inside Iceberg's HTTP client ignores the interrupt and finishes, and the cancelled fiber
  drops its answer.

## Tests

- `ExplorerSuite` — `update` alone: navigation, which loads are asked for, which are cancelled,
  tabs; files and footers are made-up values, so no file is read.
- `ViewSuite` — layout: column widths, shrinking, cutting, heights.
- `PanelsSuite` — what panels say, built from the fixture's real files.
- `FilesSuite`, `ParquetSuite` — the two new reads, `Iceberg.files` and `Parquet.footer`.
- `StorageSuite` — the same reads from S3: a REST catalog vending keys, `S3FileIO` reading over
  HTTP from a test S3 endpoint that checks which keys it was sent.
- `TuiSuite` — keys, and whole frames drawn into a TamboUI `Buffer` and compared as text.
- `ExploreSuite` — the real loop driven by a scripted screen: against a `HadoopCatalog`, from the
  warehouse down to one column chunk of a real Parquet file; against `RestCatalog`, where the
  files fail as they should, because its `FileIO` refuses all storage; and against a catalog that
  hangs until interrupted — which proves `Cancel` does the interrupting, not the shutdown.

`staging.pageviews` in the fixture is the table with real files: Parquet written by Iceberg's own
writer, small row groups and pages, a partition-spec change, one equality-delete and one
position-delete file. Every other fixture table has metadata for files that do not exist.

To see it by hand — `staging.pageviews` is the table to open below its partitions:

```bash
sbt stage "Test/runMain io.github.visorgood.txd.Warehouse /tmp/wh"
target/out/jvm/scala-3.10.1/txd/universal/stage/bin/txd explore /tmp/wh
```

## Keys

| Key | Does |
|---|---|
| ↑ ↓ `j` `k`, Home, End | move |
| → `l` Enter | open; on an open node, step into its first child |
| ← `h` | close; on a closed node, go to the parent |
| Tab, Shift-Tab | next and previous tab of the panel |
| Page Up, Page Down | scroll the panel |
| `q`, Esc, Ctrl-C | quit |

## Not yet

- **Storage access is vended credentials only.** Partitions, files and footers are read through
  the table's `FileIO`: local paths directly, `s3://` with `S3FileIO` and the keys a REST
  catalog vends with each table. Remote signing and keys from the client's environment are the
  other two `StorageAccess` strategies, not built yet; nor is authentication to the catalog.
  When storage refuses, the panel shows the store's own answer (`Forbidden … Status Code: 403`).
- **Everything below a table is held in memory.** One `Files` load keeps every live file with
  its column metrics: fine for thousands of files, not for millions. Reading manifest by manifest,
  on demand, is the fix when it is needed.
- **Only the current snapshot.** A snapshot in the history does not open onto its own files yet.
- **Pages are not read.** A column chunk shows where its page index and bloom filter are and how
  big; the per-page minimums, maximums and offsets inside them are the next level.
- **Parquet only.** ORC and Avro files have no row groups shown; a deletion vector's Puffin blob
  is described by its manifest entry, not opened.
- **`loadTable` on every footer.** Each file's footer load fetches the table again for its
  `FileIO`. Cheap against a local or REST catalog; a cache of open tables would remove it.
- **No search or filter** (`/`), no mouse, no focus switching between panes.
- **No debounce.** Holding ↓ starts and cancels a load per row passed; harmless with cancellation,
  wasteful against a slow catalog.
- **A grid wider than the pane even at its narrowest is clipped** at the right edge.
