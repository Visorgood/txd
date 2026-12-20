# The TUI

How `explore` is built. Its tree and keys are in [usage](usage.md#explore).

## Why a terminal, and TamboUI

**A terminal, not a browser.** Data engineers work over ssh, on bastions and in pods, where a
terminal is always there and a forwarded port often is not.

**TamboUI, in immediate mode only.** It draws widgets into a buffer and diffs it onto the
terminal; the loop, the state and the threads are `txd`'s own, on Cats Effect and fs2. Chosen in
December 2026 for cancellation – TermFlow and layoutz run effects as `Future`, and TUI4J brings a
runtime of its own, while TamboUI has none, so a load can be a fiber that stops when the user
walks away – and for its charts and a team behind it rather than one author. Its API is declared
unstable, so every `dev.tamboui` import stays in `Tui.scala`; its Panama backend needs Java 22, so
the JLine 3 one is used.

## The loop

```
 keys, resizes ─┐
                ├─▶ Stream[IO, Msg] ─▶ Explorer.update(state, msg) ─▶ (state', cmds)
 load results ──┘                                                       │        │
        ▲                                                               ▼        ▼
        └──────────────── fiber per load ◀─── Loads.run(cmd)      Tui.draw(state')
```

- **One writer.** Only `update` changes the state, one message at a time; a load offers a
  message and never touches the state.
- **`update` describes loads, it does not run them.** It returns `Cmd` values, so it is tested
  without a catalog or a thread.
- **Loads are keyed by what they read.** A `Source` is a read as a value, and the key its answer is
  filed under: every partition of a table draws from one `Partitions` load, every column chunk of
  a file from its one footer load.
- **Moving cancels what nothing needs.** A load is needed while the selected node reads it or an
  open node lists its children from it. A load waits 120 ms before it reads, so holding ↓ through
  a thousand partitions reads none of them.
- **Quitting does not wait.** A socket read may ignore an interrupt, so each fetch runs on a fiber
  of its own whose cancel is started, not awaited.
- **A failure stays until asked again**: by selecting its node again, or `r`.

## Panels

A panel is values: tabs of sections – facts, grids, text, prose – whose cells carry a `Tone`
(heading, path, warn, …) rather than a colour. `View` lays a tab out at the pane's width: grid
columns shrink from the widest shrinkable one, a number never; prose and notes wrap. `Tui` maps
tones to colours in one place – yellow only for what asks for a fix – so every panel is tested as
plain text, and the CLI prints the same panels (architecture, decision 7).

A panel is kept for what it is drawn from – its node and the answers it reads – so going back
to a node shows it at once. Answers are kept for the last few dozen nodes, and a few more that took
a second or more.
