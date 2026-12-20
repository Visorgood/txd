# Architecture

How `txd` is built to read any table format, through any catalog, in any storage, at any size –
and the decisions that shape it. The code refers to the decisions by number.

## Principles

- **Mature libraries, thin adapters.** Each format is read with its own project's library –
  Iceberg Java, parquet-java, ORC. `txd` writes the adapters and the screen, not a format.
- **Each format in its own terms.** Nothing is translated into another format's vocabulary; the
  tool's own nouns are navigation and presentation only – node, load, panel.
- **Open where it grows.** An axis that gains cases is a trait with one implementation per case;
  a fixed set that gains operations is an enum.
- **The build enforces the seams.** A module cannot import what it does not depend on.

## The axes

| Axis | Built | Planned |
|---|---|---|
| **Catalog** | Hadoop directory, Iceberg REST, Hive Metastore, a table by path | Glue, Unity, Nessie |
| **Table format** | Iceberg | Delta Lake, Hudi, Paimon |
| **File format** | Parquet, ORC, Puffin | Avro, Lance, Vortex |
| **Storage** | local, S3 | HDFS, GCS, Azure |
| **Scale** | a million files | progress for long loads; tens of millions of files |

They vary independently: Delta and Hudi hold Parquet as Iceberg does, an Iceberg table migrated
from Hive holds ORC, and every format lives in every store.

How they meet:

- A **`CatalogConnector`** connects, authenticated by a `CatalogAuth`, and asks for storage
  access as an `AccessDelegation` says. It resolves a name – or, for a path, a location – to a
  **`TableRef`**: which format, where, what the catalog said.
- The **`TableFormat`** the reference names opens it into a `TableReader`: the format's model, as
  the root node of its subtree.
- Each file goes to its **`FileFormat`** with the `Storage` to read it through and what the table
  knows of its columns (`FileHints`).
- Every byte goes through a **`Storage`**. A table format supplies its own; a `StorageProvider`,
  chosen by scheme, serves reads with no library behind them.
- The explorer and the CLI walk nodes and run loads, and know no format. `app`'s registry holds
  every implementation in the build.

## Modules

| Module | What |
|---|---|
| `core` | the model and the protocol every format implements; no library |
| `explore` | the TUI's state and loop (Cats Effect, fs2); no TamboUI |
| `iceberg` | Iceberg tables, catalogs, health, Puffin; `Lake`, the demo's table |
| `parquet`, `orc` | the file formats; neither knows a table format |
| `hive` | Hive Metastore, over Thrift by hand |
| `aws` | S3 storage, SigV4, the AWS SDK |
| `app` | the CLI, the catalogs file, the TUI (TamboUI), the composition root |

Dependencies point one way: `core` ← the implementations ← `app`, and `core` ← `explore` ← `app`.

## Decisions

1. **Each table format has its own model** (2026-12-11). Not Iceberg as a lingua franca, not a
   shared skeleton: commits, live files and partitions look alike across formats and part ways up
   close.
2. **Axes are traits, wired by hand** (2026-12-11). Strategies and factories, one composition root
   in `app`; no service loading, which hides discovery and needs configuring for a native image.
3. **Storage is a thin trait of our own** (2026-12-11): length, ranged read, list. Each library's
   own abstraction – Iceberg's `FileIO`, Parquet's `InputFile`, ORC's `FileSystem` – is adapted to
   it, so vended credentials reach every reader.
4. **Catalogs and access are connection strategies** (2026-12-12). `CatalogAuth` – none, basic,
   bearer, OAuth2, SigV4 – and `AccessDelegation` – vended credentials, or the client's own keys –
   each name the properties their library expects, and what is missing before a request is sent.
5. **Formats contribute their trees** (proposed). `Node` is the protocol: children, loads, panel.
   A table format hands over its subtree's root; a file format, the parts below a file.
6. **No load holds more than what is shown** (2026-12-11). Partitions are summed; a partition's
   files and a file's metrics are read when selected. A million files: 4.7 s and 23 MiB.
7. **One view model for the TUI and the CLI** (2026-12-11). A panel is tabs of sections of toned
   cells; the CLI prints it as text. A format writes its panels once.
8. **Commands carry each format's names** (proposed). `snapshots` for Iceberg, `history` for
   Delta; a command whose concept a format lacks says so.
9. **A module per dependency family** (2026-12-11): a family someone may want to leave out, as
   Iceberg publishes `iceberg-aws` or `iceberg-orc`.
10. **`core`'s surface is settled** (2026-12-11). A trait grows only by methods with a default, a
    value by a `properties` map, so a new capability changes one module.
11. **The read path grows in `explore`** (2026-12-11). The CLI keeps `ls`, `describe`,
    `snapshots` and `refs`; a command is a node's panel printed, added when a script needs it.
    `demo` is no read: it makes a warehouse to try the tool on, made on the machine since an
    Iceberg table names its files by absolute paths.
12. **A table by path** (2026-12-11). `PathConnector` asks each format whether it finds a table at
    a location. Iceberg's current metadata file: the one named, else `version-hint.text`, else the
    highest number.
13. **Iceberg's reads split by purity** (2026-12-12). `TableContext` and `Decode` are pure; the
    reads that do I/O are one object each; the panels import no Iceberg type.
14. **Health: the rule shared, the screen each format's own** (2026-12-16). `core` has the
    finding, its threshold and the panels; each format has its checks and tabs. A check fires only
    against what the table declares or its format's documented default – see
    [diagnostics](diagnostics.md) and [health](health.md).
