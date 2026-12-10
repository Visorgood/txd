# TUI

`iceberg-doctor explore <catalog>` opens a catalog as a tree you walk with the keyboard, and shows
the selected node — a namespace, a table, its history, its refs — in a panel beside it. This note
records why it is built the way it is, so the next change can be checked against the reasons.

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
- **Widget state is mutable** (`ListState`, `TreeState`). Only the tree's scroll offset is kept
  in one, inside `Tui`, because it depends on the pane's height; everything else is recomputed
  from the immutable `Explorer` every frame.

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
| `Explorer.scala` | state, `Msg`, `Cmd`, `update`, the tree as rows — pure | `Model`, `Render` |
| `Explore.scala` | the loop, and the loads `Cmd` asks for | Cats Effect, fs2, `Iceberg` |
| `Tui.scala` | keys in, frames out | TamboUI |

Rules the loop keeps:

- **One writer.** Only `update` changes the state, on one fiber, one message at a time. A load
  never touches the state: it offers a message, and `update` decides what the answer means.
- **Loads are described, not run, by `update`.** It returns `Cmd` values, which is what makes it
  testable without a catalog or a thread.
- **Moving off a node cancels its detail load.** Listings are not cancelled: they also build the
  tree, so a half-finished one is still worth finishing.
- **Everything runs under a `Supervisor`.** Leaving `explore` cancels whatever is still in flight
  before the catalog it reads from is closed.
- **Cancellation interrupts the thread** (`IO.interruptible`). A local file read stops; a socket
  read inside Iceberg's HTTP client ignores the interrupt and finishes, and the cancelled fiber
  drops its answer.

## Tests

- `ExplorerSuite` — `update` alone: navigation, which loads are asked for, which are cancelled.
- `TuiSuite` — keys, and whole frames drawn into a TamboUI `Buffer` and compared as text.
- `ExploreSuite` — the real loop driven by a scripted screen, against a `HadoopCatalog`, against
  `RestCatalog`, and against a catalog that hangs until interrupted — which proves `Cancel` does
  the interrupting, not the shutdown.

To see it by hand:

```bash
sbt stage "Test/runMain io.github.visorgood.icebergdoctor.Warehouse /tmp/wh"
target/out/jvm/scala-3.10.1/iceberg-doctor/universal/stage/bin/iceberg-doctor explore /tmp/wh
```

## Not yet

- **Wide panels are clipped.** The `snapshots` table is wider than most panes; it needs horizontal
  scrolling or a column-aware table widget.
- **Nothing below `metadata.json`.** Manifests, data files and Parquet footers need a real FileIO
  (`iceberg-aws`) and `R6`/`R15`; they are the next levels of the tree.
- **No search or filter** (`/`), no mouse, no focus switching between panes.
- **No debounce.** Holding ↓ starts and cancels a load per row passed; harmless with cancellation,
  wasteful against a slow catalog.
