# Architecture

How `txd` is put together so that it can inspect any open table format, in any storage, reached
through any catalog, at any size — while the first release is still one combination of each:
Iceberg, a REST catalog (Lakekeeper), Parquet, S3.

**Status, 2026-12-11.** Decisions 1, 2, 3 and 9 are decided; 4 to 8 are proposed and wait for the
author. Each decision records the options, the outcome and the reason. Library facts were checked
on that date against Maven Central and the libraries' sources, and say so.

Read with [model.md](model.md), whose "two planes and one seam" this generalises, and
[tui.md](tui.md), whose loop and panels stay as they are.

---

## Principles

**Mature libraries, thin adapters.** Every table format and every file format is read with its own
project's library — Iceberg Java, Delta Kernel, Hudi, parquet-java, ORC, Avro. `txd` writes the
adapters between them and the glue to the screen; it does not re-implement a format.

**Each format in its own terms.** The governing principle was *do not build a vocabulary on top of
Iceberg's*. It now reads: *do not build a vocabulary on top of any format's.* Every format is
modelled and shown in its own terms, nothing is translated into another format's, and the tool's
own nouns are only those of navigation and presentation — node, load, panel — which describe the
tool, not tables. (Decision 1.)

**Open where it grows, closed where it does not.** An axis gains cases — a new format, a new
store — so it is a trait with one implementation per case, and adding one changes no existing code.
A set that is fixed but gains operations — the explorer's messages, a format's own node kinds — is
an enum matched exhaustively. (Decision 2.)

**The seams are enforced by the build.** A module cannot import what it does not depend on, so the
core that knows no format cannot come to know one by accident. (Decision 9.)

---

## The axes

Four things vary independently, and a fifth cuts across them all.

| Axis | The question | Today | Next | Later |
|---|---|---|---|---|
| **Catalog** | Where are the tables, and what are they called? | Hadoop directory, Iceberg REST | a path, no catalog (`R13`) | Hive Metastore, Glue, Unity, Nessie |
| **Table format** | How is a table's metadata laid out? | Iceberg | — | Delta, Hudi; Paimon |
| **File format** | What is inside one file? | Parquet | ORC, Avro, Puffin | Lance, Vortex |
| **Storage** | Where are the bytes, and who may read them? | local, S3 | HDFS | GCS, ADLS |
| **Scale** | How much of it is there? | thousands of files, held in memory | streamed, paged | millions of files, wide and deep schemas |

They are independent in practice, not only in principle:

- Delta and Hudi store data in Parquet, as Iceberg does; an Iceberg table migrated from Hive holds
  ORC; Iceberg's own manifests are Avro files up to v3.
- Every table format lives in every store.
- Catalogs and table formats are the least independent pair — an Iceberg REST catalog serves
  Iceberg tables — but a path needs no catalog at all, and some catalogs serve more than one
  format.

Today the code welds the axes together: the explorer's `Node` names Iceberg's and Parquet's
concepts (`Partitions`, `Snapshots`, `Refs`, `RowGroup`, `ColumnChunk`), its `Source` names
Iceberg's reads, and `Panels` reads Iceberg and Parquet types directly. That was right for one
format. The work this document plans turns each axis into a seam with the current code as its
first case — and leaves the MVP's behaviour exactly as it is while doing so.

## The axes together

The implementations are left out here; each axis has its own diagram below. Diagrams are Mermaid,
which GitHub renders in place; their source is the text below each heading.

```mermaid
flowchart TB
  REG["<b>Registry</b><br/>app's composition root:<br/>the implementations in this build"]

  subgraph CAT["catalog axis"]
    direction LR
    CC["CatalogConnector"] -- authenticates with --> CA["CatalogAuth"]
  end

  TH(["<b>TableHandle</b><br/>format · location · storage"])

  subgraph TF["table format axis"]
    direction LR
    TFM["TableFormat"] -- open --> OT["OpenTable"]
  end

  subgraph FF["file format axis"]
    direction LR
    FFM["FileFormat"] -- open --> OF["OpenFile"]
  end

  subgraph ST["storage axis"]
    direction LR
    SA["StorageAccess"] -- credentials for --> SP["StorageProvider"] -- open --> S["Storage"]
  end

  subgraph CORE["core: navigation and presentation"]
    direction LR
    EX["Explorer · View · CLI"] -- walk --> TR["Tree<br/>nodes · loads · panels"]
  end

  REG -. supplies .-> CAT
  REG -.-> TF
  REG -.-> FF
  REG -.-> ST
  CAT -- resolves a name to --> TH
  TH -- names its format --> TF
  TH -- carries a Storage --> ST
  TF -- hands each file of a table to --> FF
  TF -- reads through --> ST
  FF -- reads through --> ST
  TF -- opens tables as Trees --> CORE
  FF -- opens files as Trees --> CORE
```

- **Registry** — the composition root in `app` builds one value holding every implementation this
  build includes, and hands each axis its own (decision 2).
- **Catalog** — a `CatalogConnector`, authenticated by a `CatalogAuth`, resolves a name — or, for
  the path connector, a location — to a **`TableHandle`**: which format, where, and the `Storage`
  to read it with.
- **Table format** — the `TableFormat` the handle names opens it into an `OpenTable`: the format's
  own model and commands, exposed to the rest of the tool as a `Tree`.
- **File format** — each file of a table goes to the `FileFormat` its table names (`parquet`,
  `orc`, …), which opens it into an `OpenFile`: the file's parts, as a `Tree` too.
- **Storage** — a `StorageProvider`, chosen by the location's scheme, opens a `Storage` with the
  credentials a `StorageAccess` arranges. Every byte any stage reads goes through one.
- **Core** — the explorer, the view and the CLI walk `Tree`s and know nothing else.

`model.md` put the seam between the catalog plane and the table plane at "a table identifier
resolves to a `TableMetadata`". With several formats it moves one step out, to the `TableHandle`:
nothing upstream of a table format knows which format it is. `R13`, a table by path, is then not
a special case but a connector that resolves a location and a format detected from its layout.

## Each axis

In these diagrams, solid boxes are built, or built in the skeleton phase of the order of work at
the end; grey dashed ones come after it. `«trait»` marks the strategy interface of the axis; the
classes below or beside it are its strategies.

### Catalog

```mermaid
classDiagram
  direction LR
  class CatalogConnector {
    <<trait>>
    list(namespace) entries
    resolve(name) TableHandle
  }
  class CatalogAuth {
    <<trait>>
    properties
  }
  CatalogConnector --> CatalogAuth : authenticates with

  class HadoopDir["Hadoop directory"] {
    HadoopCatalog
  }
  class IcebergRest["Iceberg REST"] {
    RESTCatalog
  }
  class PathOnly["a path, no catalog"] {
    format detected by layout
  }
  class HiveMetastore["Hive Metastore"] {
    HiveCatalog
  }
  class Glue["Glue"] {
    GlueCatalog
  }
  class Unity["Unity"] {
    Unity Catalog API
  }
  HadoopDir ..|> CatalogConnector
  IcebergRest ..|> CatalogConnector
  PathOnly ..|> CatalogConnector
  HiveMetastore ..|> CatalogConnector
  Glue ..|> CatalogConnector
  Unity ..|> CatalogConnector

  class NoAuth["none"] {
    rest.auth.type none
  }
  class Basic["basic"] {
    rest.auth.type basic
  }
  class Bearer["bearer token"] {
    oauth2 with a token
  }
  class OAuth2["OAuth2 client credentials"] {
    oauth2 with a credential
  }
  class SigV4["AWS SigV4"] {
    rest.auth.type sigv4
  }
  class Google["Google"] {
    rest.auth.type google
  }
  CatalogAuth <|.. NoAuth
  CatalogAuth <|.. Basic
  CatalogAuth <|.. Bearer
  CatalogAuth <|.. OAuth2
  CatalogAuth <|.. SigV4
  CatalogAuth <|.. Google

  style HiveMetastore fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Glue fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Unity fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Basic fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Bearer fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style OAuth2 fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style SigV4 fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Google fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
```

Two strategies on one axis: where the tables are (`CatalogConnector`), and how the catalog lets
the tool in (`CatalogAuth`). Each implementation is a thin wrapper over a mature client — Iceberg's
`HadoopCatalog`, `RESTCatalog`, `HiveCatalog`, `GlueCatalog` — and each auth strategy only names
the `rest.auth.type` properties Iceberg already implements (decision 4). `resolve` is the factory
method that makes the `TableHandle`.

### Table format

```mermaid
classDiagram
  direction TB
  class TableFormat {
    <<trait>>
    name
    detect(storage, location) Boolean
    open(handle) OpenTable
  }
  class OpenTable {
    <<trait>>
    is a Tree of the format's own nodes
    the format's own model and commands
  }
  TableFormat ..> OpenTable : creates

  class Iceberg["Iceberg"] {
    iceberg-core
  }
  class IcebergTable["Iceberg table"] {
    partitions · snapshots · refs
  }
  class IcebergNode["Iceberg's nodes"] {
    <<enum>>
    Partitions
    Partition
    File
    Snapshots
    Refs
  }
  class Delta["Delta"] {
    Delta Kernel
  }
  class DeltaTable["Delta table"] {
    versions · checkpoints
  }
  class Hudi["Hudi"] {
    hudi-common
  }
  class HudiTable["Hudi table"] {
    timeline · file groups
  }
  TableFormat <|.. Iceberg
  TableFormat <|.. Delta
  TableFormat <|.. Hudi
  OpenTable <|.. IcebergTable
  OpenTable <|.. DeltaTable
  OpenTable <|.. HudiTable
  Iceberg ..> IcebergTable : creates
  Delta ..> DeltaTable : creates
  Hudi ..> HudiTable : creates
  IcebergTable --> IcebergNode : closed inside the format

  style Delta fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style DeltaTable fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Hudi fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style HudiTable fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
```

Each format is a factory for its own table object, with its own model and its own node kinds
(decision 1). Inside a format the node kinds are a closed enum, matched exhaustively; across
formats the only shared contract is `OpenTable` being a `Tree` (decisions 2 and 5).

### File format

```mermaid
classDiagram
  direction TB
  class FileFormat {
    <<trait>>
    name
    open(storage, path) OpenFile
  }
  class OpenFile {
    <<trait>>
    is a Tree of the file's parts
    the format's own panels
  }
  FileFormat ..> OpenFile : creates

  class Parquet["Parquet"] {
    parquet-hadoop
    via ParquetInput
  }
  class ParquetFile["Parquet file"] {
    row groups → column chunks; pages later
  }
  class Orc["ORC"] {
    orc-core
    via a Hadoop FileSystem over Storage
  }
  class OrcFile["ORC file"] {
    stripes → columns, row index
  }
  class Avro["Avro"] {
    avro
    via a SeekableInput over Storage
  }
  class AvroFile["Avro file"] {
    blocks
  }
  class Puffin["Puffin"] {
    iceberg-core PuffinReader
  }
  class PuffinFile["Puffin file"] {
    blobs
  }
  FileFormat <|.. Parquet
  FileFormat <|.. Orc
  FileFormat <|.. Avro
  FileFormat <|.. Puffin
  OpenFile <|.. ParquetFile
  OpenFile <|.. OrcFile
  OpenFile <|.. AvroFile
  OpenFile <|.. PuffinFile
  Parquet ..> ParquetFile : creates
  Orc ..> OrcFile : creates
  Avro ..> AvroFile : creates
  Puffin ..> PuffinFile : creates

  style Orc fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style OrcFile fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Avro fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style AvroFile fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Puffin fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style PuffinFile fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
```

Each format reads through its own project's library, given bytes by an adapter over `Storage`, and
lays out its own parts: row groups for Parquet, stripes for ORC, blocks for Avro, blobs for Puffin
(decision 5).

### Storage

```mermaid
classDiagram
  direction LR
  class StorageProvider {
    <<trait>>
    schemes
    open(access) Storage
  }
  class Storage {
    <<trait>>
    length(path)
    read(path, range)
    list(prefix)
  }
  class StorageAccess {
    <<trait>>
    properties
  }
  class FileIOStorage["FileIO storage"] {
    wraps an Iceberg FileIO
    counts requests and bytes
  }
  StorageProvider ..> Storage : creates
  StorageProvider --> StorageAccess : credentials from
  Storage <|.. FileIOStorage

  class Local["local"] {
    HadoopFileIO
  }
  class Hdfs["HDFS"] {
    HadoopFileIO
  }
  class S3["S3"] {
    S3FileIO
  }
  class Gcs["GCS"] {
    GCSFileIO
  }
  class Adls["ADLS"] {
    ADLSFileIO
  }
  Local ..|> StorageProvider
  Hdfs ..|> StorageProvider
  S3 ..|> StorageProvider
  Gcs ..|> StorageProvider
  Adls ..|> StorageProvider

  class Vended["vended credentials"] {
    asks the catalog for keys
  }
  class Signing["remote signing"] {
    asks the catalog to sign
  }
  class ClientKeys["client's own keys"] {
    from the environment or a profile
  }
  StorageAccess <|.. Vended
  StorageAccess <|.. Signing
  StorageAccess <|.. ClientKeys

  class ParquetInput["ParquetInput"] {
    Parquet InputFile
  }
  class OrcFs["ORC adapter"] {
    Hadoop FileSystem
  }
  class AvroInput["Avro adapter"] {
    SeekableInput
  }
  class DeltaIO["Delta adapter"] {
    Delta Kernel FileIO
  }
  class HudiIO["Hudi adapter"] {
    HoodieStorage
  }
  Storage <-- ParquetInput : adapts
  Storage <-- OrcFs : adapts
  Storage <-- AvroInput : adapts
  Storage <-- DeltaIO : adapts
  Storage <-- HudiIO : adapts

  style Hdfs fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Gcs fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Adls fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Signing fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style ClientKeys fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style OrcFs fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style AvroInput fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style DeltaIO fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style HudiIO fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
```

`Storage` is the one interface every other axis reads through; the adapters on its right are what
the libraries see (decision 3). A provider is chosen by the location's scheme. A table loaded
through a REST catalog is the exception that proves the design: its FileIO arrives from the
catalog already configured with the keys it vended, so its `Storage` wraps that FileIO instead of
one a provider opens — the strategy is the same, only who supplies it differs.

---

## Decisions

### 1. Each table format has its own model — **Decided 2026-12-11**

| Option | What it means |
|---|---|
| A. Iceberg as lingua franca | A Delta version is shown as a "snapshot", an add action as a "data file". |
| B. A model per format | Each format has its own domain model, tree and commands; nothing is shared between formats' models. |
| C. A shared skeleton | Concepts every format seems to have — commit, live file, partition, deletes — get neutral types; each format fills them in. |

**Outcome: B.** The author's reason: a shared skeleton would force the formats into one shape they
do not have. The concepts look parallel from a distance and part ways up close:

| Looks shared | Iceberg | Delta | Hudi | Where the likeness ends |
|---|---|---|---|---|
| commit | snapshot | version: a JSON file of actions in `_delta_log` | instant on the timeline | Iceberg's history is a graph with branches and tags; Delta's is one line; Hudi's instants have states (requested, inflight, completed) and include table services — clean, compaction — that are not data commits. |
| live file | data file of a manifest entry | `add` action | base file and log files of a file slice | Hudi's unit is a file group, whose slices change over time, not a file. |
| partition | tuple under a spec, which can evolve | `partitionValues`, from the columns chosen at creation | a path | In Iceberg a partition is derived, and only meaningful under one spec. |
| deletes | position and equality delete files, deletion vectors | deletion vectors | log files, merged at read | Hudi's log files carry updates as well as deletes. |
| column statistics | manifest metrics, by field id | per-file `stats`, by column name | column stats in the metadata table | Different keys, different granularity. |

What the formats share is therefore not a domain model but **the way the tool walks and shows
them**: a format exposes a table as a tree of nodes, each node names the loads it needs and the
panel it shows, and the explorer, the loop, the view and the CLI's renderer work on that protocol
alone (decision 5). Commands follow each format's own names (decision 8), and `diagnose` checks
each format against its own declared properties — Iceberg's table properties, Delta's `delta.*`,
Hudi's `hoodie.*` — keeping its conformance-only stance.

A question that spans formats — the small-file tail across a lakehouse of mixed tables — is
answered per format and compared, not through a common model. If a concrete use case later needs
a shared projection, it is added for that use case, with the format's own terms beside it.

### 2. Axes are traits: strategies, factories, adapters, one composition root — **Decided 2026-12-11**

| Option | Mechanism | Cost |
|---|---|---|
| A. Closed enums | `enum TableFormat { Iceberg, Delta }`, matched wherever behaviour differs. | A new format edits every match. |
| B. Service loading | A trait per axis; implementations found on the classpath by `java.util.ServiceLoader`. | Discovery is invisible, and a GraalVM native image needs it configured. |
| C. Traits wired by hand | A trait per axis; one place builds the implementations this build includes. | One line per implementation. |

**Outcome: C**, which is the classic patterns, each where it fits:

| Pattern | Where |
|---|---|
| **Strategy** | Each axis is a trait — `CatalogConnector`, `TableFormat`, `FileFormat`, `StorageProvider` and `Storage` — with one class per case. So are the connection strategies, `StorageAccess` and `CatalogAuth` (decision 4). |
| **Factory method** | `CatalogConnector.resolve` makes a `TableHandle`; `TableFormat.open` makes an `OpenTable`; `FileFormat.open` makes an `OpenFile`; `StorageProvider.open` makes a `Storage`. Callers never name a concrete class. |
| **Adapter** | `Storage` is adapted to each library's own I/O interface: Parquet's `InputFile`, ORC's Hadoop `FileSystem`, Avro's `SeekableInput`, Delta Kernel's `FileIO`, Hudi's `HoodieStorage` (decision 3). |
| **Composition root** | `app` builds the registry of concrete strategies once, by hand, and passes it down. Dependency injection without a framework. |

And SOLID, concretely: a new format is a new class plus one registry line, editing nothing else
(open/closed); `core` depends on the traits and the modules depend on `core`, never the reverse
(dependency inversion); the traits are small — a file format does not implement listing (interface
segregation); each class does one axis's job (single responsibility); and a toy implementation of
each trait in the tests proves `core` relies on nothing a real implementation would not provide
(Liskov substitution).

**Where a `match` stays.** The trade-off between the two is the expression problem: an enum makes
a new *operation* cheap and a new *case* expensive; a trait the reverse. Axes grow by cases, so
they are traits. Closed sets that grow by operations stay enums with exhaustive matches — `Msg`,
`Key`, `Loadable`, and each format's own node kinds inside that format, which no other format ever
extends.

One existing piece changes by this rule: `StorageAccess` is an enum matched in
`Iceberg.storageProperties`. It becomes a strategy whose implementations live where the property
names they produce are known — next to Iceberg's REST client — so `core` never spells an Iceberg
property.

Service loading stays possible later, behind the same traits, if third-party plugins become a goal.

### 3. Storage: a thin trait of our own, adapted to every library — **Decided 2026-12-11**

Every format reads bytes, and each library brings its own abstraction for it: Iceberg's `FileIO`;
Delta Kernel's `FileIO` in `delta-kernel-defaults` (4.4.1, with `DefaultEngine.create(FileIO)`);
Hudi's `HoodieStorage` in `hudi-io` (1.2.1). Parquet wants an `InputFile`, ORC a Hadoop
`FileSystem`, Avro a `SeekableInput`.

| Option | The common layer | Cost |
|---|---|---|
| A. Iceberg's `FileIO` directly | `DelegateFileIO`: read, length, `listPrefix` — implemented by `S3FileIO`, `HadoopFileIO`, `ResolvingFileIO`, not by `InMemoryFileIO`. | Iceberg's API at the centre of Delta and Hudi support. |
| B. Hadoop `FileSystem` | S3A, ABFS, the GCS connector; every format supports it. | Heaviest; configured through Hadoop's `Configuration`; credentials a REST catalog vends go to `S3FileIO`, not to S3A. |
| C. A `Storage` trait of our own | Length, ranged read, list — little more. | One more layer, to keep thin. |

**Outcome: C.** `Storage` is a strategy, opened by a `StorageProvider` chosen from the registry by
the location's scheme, and it is the target of the adapters in decision 2. Its first
implementation wraps Iceberg's `FileIO`, so S3, GCS, ADLS and Hadoop come from mature code and
vended credentials keep working. `Parquet.ParquetInput` is already this pattern in miniature.

One layer that sees every read is also where an **I/O meter** belongs: requests and bytes per
load, shown beside the answer. The documents describe cost as depth — `metadata` → `manifests` →
`data` — and the meter makes it a number.

### 4. Catalogs and access: connection strategies — **Proposed**

Connecting to a catalog and reading its tables' files are separate problems with separate
credentials. Both are strategies (decision 2), each producing the connection properties its
library expects:

- **`StorageAccess`** — how files are read: vended credentials (built), remote signing, keys of
  the client's own.
- **`CatalogAuth`** — how the catalog is reached: none (built, implicitly), basic, a bearer
  token, OAuth2 client credentials, AWS SigV4, Google. Iceberg 1.12 implements all of these behind
  `rest.auth.type` (`none`, `basic`, `oauth2`, `sigv4`, `google`) — a static bearer token is the
  `oauth2` manager's `token` property, SigV4 lives in iceberg-aws — so each strategy only names
  its properties.
- **Capabilities are read, not assumed.** A REST catalog lists the routes it serves in its
  `/v1/config` response (`ConfigResponse.endpoints()` in 1.12); a feature it does not serve is
  not offered, rather than failing when used.
- **Profiles.** README's cross-cutting requirement: a named catalog in a config file holds its
  connector, location, auth and storage strategy. Secrets come from the environment or a
  credentials file, never from the command line.

"Any REST catalog" then means: the protocol is shared, and what differs — authentication, what
`warehouse` and `prefix` mean, which access delegation is supported, which optional routes are
served — is covered by these strategies and by capabilities. It is proven per catalog, by a
compatibility table filled in against the real thing.

### 5. The navigation protocol: trees contributed by formats — **Proposed**

Today `Node` is one enum holding every kind of place, Iceberg's and Parquet's alike, and `Source`
one GADT holding every read. With a model per format (decision 1) both become open: **each format
contributes its own subtree.**

- The protocol is `Tree`: a root, and for each node its children, the loads it needs and its
  panel. A table format's `OpenTable` is one; a file format's `OpenFile` is another.
- A table format answers, for a node of its own: its children, the loads it needs, its panel.
  Iceberg's nodes are partitions, snapshots, refs; Delta's would be versions and checkpoints;
  Hudi's the timeline and file groups.
- A file format does the same below a file. Today that tree is Parquet's, typed into `Node`; each
  format has its own:

  | Format | Below the file |
  |---|---|
  | Parquet | row groups → column chunks → (pages, through the page index) |
  | ORC | stripes → columns, with stripe statistics and the row index |
  | Avro | blocks — no footer, so counting them means one pass through the file |
  | Puffin | blobs: deletion vectors, sketches |

- The explorer keeps what it has now — keys, loads keyed by source, cancellation, tabs, scroll —
  and stops knowing what any node means. In the terms of decision 2: the protocol is a trait that
  every format implements, and inside a format its node kinds stay a closed enum.

Reading goes through `Storage`, with one small adapter per library: Parquet's exists; Iceberg's
iceberg-orc has an ORC one (`FileIOFSUtil`, a Hadoop `FileSystem` over an Iceberg `InputFile`),
package-private, so ours is written by hand like the Parquet one. A by-product: Avro as a file
format opens Iceberg's own manifests up to v3, and Parquet the ones the v4 draft writes.

### 6. Scale: no load holds more than what is shown — **Proposed**

Today one `Files` load holds every live file with its column metrics. The rule instead: **a load
holds what is on screen plus running aggregates, never the whole table.**

- Loads that can be large become streams. They answer incrementally — counts so far, partitions
  found so far — so a million-file table shows progress instead of a frozen panel.
- Drill-down loads are scoped. The files of one Iceberg partition come from the manifests that
  can hold it, pruned by the partition summaries in the manifest list, not from a table-wide scan.
- Where a format keeps an index, it is used: Iceberg's partition statistics files, Hudi's
  metadata table, Delta's checkpoints.
- Lists are virtual and searchable: a tree with a hundred thousand partitions renders the rows on
  screen and finds the rest with `/`.
- Wide schemas get column filtering and horizontal scrolling; deep ones fold.

### 7. One view model for the TUI and the CLI — **Proposed**

`View.scala` — panels as tabs of sections of toned cells — already separates what is shown from
how it is drawn. **Proposal:** the CLI renders the same sections as plain text, and `Render.scala`
converges into it; `--json` serialises the domain values, not the view. A format's panels are then
written once and appear in both.

### 8. Command names: each format's own — **Proposed**

Commands are named after Iceberg's metadata tables today: `snapshots`, `refs`, `files`,
`partitions`, `history`. With a model per format (decision 1), the rule extends naturally: **a
format's commands carry that format's names.** `snapshots` and `refs` exist for Iceberg tables;
Delta's `history` lists its versions, as Delta's `DESCRIBE HISTORY` does. A command whose concept
the table's format lacks says so. The same word can then mean different things per format —
`history` is the snapshot log in Iceberg and the version list in Delta — exactly as it does in
each format's own SQL. The tool's own commands, which describe no format's concept — `ls`,
`describe`, `explore`, `diagnose` — work on every table.

### 9. Modules: one per dependency family — **Decided 2026-12-11**

| Option | Layout | Cost |
|---|---|---|
| A. One module, package boundaries | `txd.core`, `txd.iceberg`, `txd.parquet` packages. | Nothing stops `core` importing Iceberg; the seams hold only by discipline. |
| B. sbt subprojects | `core` depends on no format or cloud library; each implementation is a module; `app` wires them. | A multi-project build to learn and keep. |

**Outcome: B.** The criterion for a module is **a family of third-party dependencies that someone
may want to leave out** — not a concept. That gives a module per table format, per file format
and per cloud, which is how Iceberg itself is published: `iceberg-aws`, `iceberg-gcp`,
`iceberg-azure`, `iceberg-parquet`, `iceberg-orc`. A cloud's module holds everything that needs
that cloud's SDK, so `aws` is S3 storage now, and SigV4 catalog authentication and a Glue catalog
later — one SDK, one module. The weight is real: iceberg-aws with the AWS SDK and its HTTP clients
is 18 MB of today's distribution.

| Module | Holds | Depends on |
|---|---|---|
| `core` | axis traits, `Storage`, the navigation protocol, explorer, view, loop | Cats Effect, fs2 |
| `iceberg` | Iceberg as a table format, its Hadoop and REST catalogs, its model and tree | `core`, iceberg-core |
| `parquet` | Parquet as a file format | `core`, parquet-hadoop |
| `aws` | S3 storage; later SigV4 auth, Glue | `core`, iceberg-aws, AWS SDK |
| `app` | CLI, TUI, profiles, the composition root | everything, and TamboUI |

Later, as their axes arrive: `delta`, `hudi`, `orc`, `avro`, `hadoop` (HDFS), `gcp`, `azure`.
Dependencies point one way only — `core` ← implementations ← `app` — and no implementation
depends on another axis's implementation: `iceberg` reads its tables' Parquet files through
`FileFormat`, not by depending on `parquet`.

---

## Order of work

The skeleton phase changes structure, not behaviour. The 177 tests are the proof: they must pass
unchanged, or with mechanical renames only, after every step.

1. **Axis traits and the navigation protocol** in the existing module: `CatalogConnector`,
   `TableHandle`, `TableFormat`, `FileFormat`, `Storage`, and the node/load/panel protocol. The
   explorer becomes generic over it.
2. **The current code behind them:** Iceberg as the first table format — its model as it is now,
   moved, not translated — Hadoop and REST as its catalogs, Parquet as the first file format,
   local and S3 as the first stores, `StorageAccess` as a strategy.
3. **`CatalogAuth`** beside `StorageAccess`; profiles in a config file.
4. **A table by path** (`R13`), with the format detected from the layout; Iceberg the only format
   that answers.
5. **Seams kept honest:** a toy table format and a toy file format in the tests, each a second
   implementation that nothing in `core` may special-case.
6. **sbt modules**, which turns every remaining stray import into a compile error.

Then back to the MVP — Iceberg, Lakekeeper, Parquet, S3 — on the new structure, with the
streaming of decision 6 where the MVP needs it first: the files of a large table.

## Not decided here

- Views (Iceberg and others): still listing only, as in `model.md`.
- Writes (`W1`–`W10`): the write path adopts each format's own commit algebra when it comes.
- Third-party plugins at runtime: possible later behind the same traits (decision 2).
- A native image: kept possible — no runtime discovery, no JNI — not yet attempted.
