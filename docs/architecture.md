# Architecture

How `txd` is put together so that it can inspect any open table format, in any storage, reached
through any catalog, at any size – while 0.1 is one combination of each: Iceberg, a REST catalog
or a directory, Parquet, local disk or S3.

Each decision records the options, the outcome and the reason, and under **Built** what the code
made of it. Decisions 5 and 8 are proposed; the rest are decided. Library facts were checked
against Maven Central and the libraries' sources on the date of the decision.

Read with [model.md](model.md), whose "two planes and one seam" this generalises, and
[tui.md](tui.md), whose loop and panels stay as they are.

---

## Principles

**Mature libraries, thin adapters.** Every table format and every file format is read with its own
project's library – Iceberg Java, Delta Kernel, Hudi, parquet-java, ORC, Avro. `txd` writes the
adapters between them and the glue to the screen; it does not re-implement a format.

**Each format in its own terms.** The governing principle was *do not build a vocabulary on top of
Iceberg's*. It now reads: *do not build a vocabulary on top of any format's.* Every format is
modelled and shown in its own terms, nothing is translated into another format's, and the tool's
own nouns are only those of navigation and presentation – node, load, panel – which describe the
tool, not tables. (Decision 1.)

**Open where it grows, closed where it does not.** An axis gains cases – a new format, a new
store – so it is a trait with one implementation per case, and adding one changes no existing code.
A set that is fixed but gains operations – the explorer's messages, its keys – is an enum matched
exhaustively. A format's own node kinds are neither: the navigation protocol fixes their
operations, so each kind is a case class that answers for itself, and nothing matches on the kind.
(Decision 2.)

**The seams are enforced by the build.** A module cannot import what it does not depend on, so the
core that knows no format cannot come to know one by accident. (Decision 9.)

---

## The axes

Four things vary independently, and a fifth cuts across them all.

| Axis | The question | Today | Next | Later |
|---|---|---|---|---|
| **Catalog** | Where are the tables, and what are they called? | Hadoop directory, Iceberg REST, Hive Metastore, a path with no catalog (`R13`) | – | Glue, Unity, Nessie |
| **Table format** | How is a table's metadata laid out? | Iceberg | – | Delta, Hudi; Paimon |
| **File format** | What is inside one file? | Parquet, ORC, Puffin | Avro | Lance, Vortex |
| **Storage** | Where are the bytes, and who may read them? | local, S3 | HDFS | GCS, ADLS |
| **Scale** | How much of it is there? | a million files: partitions summed, files read one partition at a time | progress for long loads | wide and deep schemas; tens of millions of files |

They are independent in practice, not only in principle:

- Delta and Hudi store data in Parquet, as Iceberg does; an Iceberg table migrated from Hive holds
  ORC; Iceberg's own manifests are Avro files up to v3.
- Every table format lives in every store.
- Catalogs and table formats are the least independent pair – an Iceberg REST catalog serves
  Iceberg tables – but a path needs no catalog at all, and some catalogs serve more than one
  format.

## The axes together

The implementations are left out here; each axis has its own diagram below. Diagrams are Mermaid,
which GitHub renders in place; their source is the text below each heading.

```mermaid
flowchart TB
  REG["<b>Registry</b><br/>app's composition root:<br/>the implementations in this build"]

  subgraph CAT["catalog axis"]
    direction LR
    CA["CatalogAuth"] -- authenticates --> CC["CatalogConnector"]
    CC -- asks for storage access with --> AD["AccessDelegation"]
  end

  TH(["<b>TableRef</b><br/>name · format · location · properties"])

  subgraph TF["table format axis"]
    direction LR
    TFM["TableFormat"] -- open --> OT["TableReader"]
  end

  subgraph FF["file format axis"]
    direction LR
    FFM["FileFormat"] -- open --> OF["File"]
  end

  subgraph ST["storage axis"]
    direction LR
    SP["StorageProvider"] -- open --> S["Storage"]
  end

  subgraph CORE["the tool: navigation and presentation"]
    direction LR
    EX["Explorer · View · CLI"] -- walk --> TR["Tree<br/>nodes · loads · panels"]
  end

  REG -. supplies .-> CAT
  REG -.-> TF
  REG -.-> FF
  REG -.-> ST
  CAT -- resolves a name to --> TH
  TH -- names its format --> TF
  TF -- hands each file, and the Storage to read it with, to --> FF
  TF -- reads through --> ST
  FF -- reads through --> ST
  TF -- opens tables as Trees --> CORE
  FF -- opens files as Trees --> CORE
```

- **Registry** – the composition root in `app` builds one value holding every implementation this
  build includes, and hands each axis its own (decision 2).
- **Catalog** – the `CatalogConnector` the `CatalogRef`'s `type` names, or else the first that
  accepts it, connects to the catalog, authenticated by a `CatalogAuth`, and asks it for access to
  storage the way an `AccessDelegation` says. The `CatalogConnection` lists, and it resolves a
  `TableName` – or, for the path connector, a location – to a **`TableRef`**: which format, where,
  and what the catalog said about the table.
- **Table format** – the `TableFormat` the reference names opens it into a `TableReader`: the
  format's own model and reads, exposed to the rest of the tool as the root `Node` of its
  subtree.
- **File format** – each file of a table goes to the `FileFormat` its table names (`parquet`,
  `orc`, …), with the `Storage` to read it through and what the table knows of its columns
  (`FileHints`). It opens into a `File`: the file's loads, parts and tabs.
- **Storage** – every byte any stage reads goes through a `Storage`. A table format supplies one
  for its files – Iceberg wraps the table's own `FileIO`, keys and all. A `StorageProvider`,
  chosen by the location's scheme and opened with the catalog's properties and the table's (the
  session's `storage`), is for reads that have no library to supply one: a table by path, a format
  whose library takes bytes.
- **The tool** – the explorer (`explore`) and the CLI (`app`) walk `Node`s and run `Source`s, and
  know nothing else; the protocol itself is `core`'s. The CLI prints the panels the TUI shows
  (decision 7). A **`Session`** – the opened catalog and the
  registry – is what every load reads through.

`model.md` put the seam between the catalog plane and the table plane at "a table identifier
resolves to a `TableMetadata`". With several formats it moves one step out, to the `TableRef`:
nothing upstream of a table format knows which format it is. `R13`, a table by path, is then not
a special case but a connector that resolves a location and a format detected from its layout.

## Each axis

In these diagrams, solid boxes are built and grey dashed ones are to come. `«trait»` marks the
strategy interface of the axis; the classes below or beside it are its strategies.

### Catalog

```mermaid
classDiagram
  direction LR
  class CatalogConnector {
    <<trait>>
    name
    accepts(ref) Boolean
    connect(ref) CatalogConnection
  }
  class CatalogConnection {
    <<trait>>
    list(Namespace) entries
    resolve(TableName) TableRef
  }
  CatalogConnection <.. CatalogConnector : connects
  class CatalogAuth {
    <<trait>>
    properties
  }
  class AccessDelegation {
    <<trait>>
    properties
  }
  CatalogConnector --> CatalogAuth : authenticates with
  CatalogConnector --> AccessDelegation : asks for storage access with

  class HadoopDir["Hadoop directory"] {
    HadoopConnector · HadoopCatalog
  }
  class IcebergRest["Iceberg REST"] {
    RestConnector · RESTCatalog
  }
  class PathOnly["a path, no catalog"] {
    PathConnector · format detected by layout
  }
  class HiveMetastore["Hive Metastore"] {
    HiveConnector · Thrift, by hand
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
    Anonymous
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

  class Vended["vended credentials"] {
    the catalog hands out keys
  }
  class Signing["remote signing"] {
    the catalog signs requests
  }
  class ClientKeys["client's own keys"] {
    no delegation
  }
  AccessDelegation <|.. Vended
  AccessDelegation <|.. Signing
  AccessDelegation <|.. ClientKeys

  style Glue fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Unity fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Google fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style Signing fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
```

Three strategies on one axis: where the tables are (`CatalogConnector`), how the catalog lets the
tool in (`CatalogAuth`), and what the catalog is asked to do about storage (`AccessDelegation` –
the REST spec's `X-Iceberg-Access-Delegation`). Each implementation is a thin wrapper over a mature
client – Iceberg's `HadoopCatalog`, `RESTCatalog`, `GlueCatalog` – and each auth
strategy only names the `rest.auth.type` properties Iceberg already implements (decision 4).
`connect` is the factory method for a `CatalogConnection`, and `resolve` the one for a `TableRef`.
Iceberg's two connectors differ only in how they build Iceberg's client; listing and resolving are
shared.

A `CatalogRef` is a map of properties, as Iceberg's own catalog configuration is: `type` picks the
connector, `uri` and `warehouse` are the common ones, and the rest – a Unity workspace, a Glue
account, a Nessie branch – pass to the connector as they are. Names are structured: a `Namespace`
is a list of levels, and a `TableName` a namespace and a name (decision 10).

The path connector is built (step 4, decision 12), with the `StorageProvider`s it was the first to
need. It takes a metadata file, a location in an object store this build reads, or a local
directory a format finds a table in; any other location – `hdfs://`, `abfss://` – is the
directory catalog's, since Hadoop's file systems reach those.

**Built for Hive Metastore** (issue #9), not as a wrapper over Iceberg's `HiveCatalog` – the one
exception to the rule above, for a reason the rule did not foresee:

- **Hive's client of one version reaches only half of the metastores.** Hive 2.3 added
  `get_table_req` and `get_table_objects_by_name_req`; Hive 4.0 dropped `get_table` and
  `get_table_objects_by_name`, the calls they replaced (checked in each release's Thrift IDL).
  Iceberg builds `HiveCatalog` against Hive 2.3.10, whose client calls the old ones, and so fails
  on Hive 4 with `Invalid method name: 'get_table'`; Hive 4's client fails on metastores older
  than 2.3 the other way round (HIVE-24608).
- **So the module speaks the few calls it needs itself**, over libthrift (360 KB): databases, the
  tables in one, tables by name, the new calls first and the old where the metastore does not know
  them. Each struct is decoded only as far as txd reads it, the rest skipped by type, which Thrift
  allows. PyIceberg and iceberg-rust talk to metastores the same way, without Hive's Java client.
- **A metastore is a catalog of many formats.** `resolve` hands over an Iceberg table's
  `metadata_location` as a `LocatedTableRef`, and the format opens it as it opens a table found by
  its path. `hive` depends on `core` only; a Delta or Hudi table in the same metastore will need a
  format, not a change here. By default only Iceberg's tables are listed, as `HiveCatalog` lists
  them; `list-all-tables: true` lists every one.
- **Tested against Hive's own code:** Hive 4.1's generated server runs in the JVM, test scope
  only; a stand-in answers as a metastore older than 2.3; and dev/hive-metastore checks Hive 4.1
  and 3.1 in Docker.
- **Not yet:** Kerberos (SASL) – a metastore that wants it hangs up, and the failure says it may
  be that; HDFS, where many metastores' tables are; Hive's own tables (Parquet, ORC).

### Table format

```mermaid
classDiagram
  direction TB
  class TableFormat {
    <<trait>>
    name
    open(ref, session) TableReader
  }
  class TableReader {
    <<trait>>
    ref
    root Node
  }
  TableFormat ..> TableReader : creates

  class Iceberg["Iceberg"] {
    iceberg-core
  }
  class IcebergTable["Iceberg table"] {
    files · snapshots · refs · manifests
    metadata log · storage report
    storage: the table's FileIO
  }
  class IcebergNode["Iceberg's nodes"] {
    <<sealed>>
    Table
    Partitions · Partition · ContentFile
    Snapshots · Snapshot
    Refs
    Manifests · Manifest
    Metadata
    Storage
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
  TableReader <|.. IcebergTable
  TableReader <|.. DeltaTable
  TableReader <|.. HudiTable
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
(decision 1). The node kinds are a sealed family of case classes, each implementing `Node` for
itself; across formats the only shared contract is `TableReader.root` being a `Node` (decisions 2
and 5). A format also says whether a location holds one of its tables – `detect(storage,
location)`, from the layout – which is how a table by path finds its format (decision 12).

### File format

```mermaid
classDiagram
  direction TB
  class FileFormat {
    <<trait>>
    name
    open(storage, path, hints, session) File
  }
  class File {
    <<trait>>
    needs · feeds
    parts: the file's own nodes
    tabs: its panels
  }
  FileFormat ..> File : creates

  class Parquet["Parquet"] {
    parquet-hadoop
    via ParquetInput
  }
  class ParquetFile["Parquet file"] {
    row groups → column chunks → pages
  }
  class Orc["ORC"] {
    orc-core
    via a Hadoop FileSystem of one file over Storage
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
    via an InputFile over Storage
  }
  class PuffinFile["Puffin file"] {
    blobs: sketches, deletion vectors
  }
  FileFormat <|.. Parquet
  FileFormat <|.. Orc
  FileFormat <|.. Avro
  FileFormat <|.. Puffin
  File <|.. ParquetFile
  File <|.. OrcFile
  File <|.. AvroFile
  File <|.. PuffinFile
  Parquet ..> ParquetFile : creates
  Orc ..> OrcFile : creates
  Avro ..> AvroFile : creates
  Puffin ..> PuffinFile : creates

  style Avro fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style AvroFile fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
```

Each format reads through its own project's library, given bytes by an adapter over `Storage`, and
lays out its own parts: row groups for Parquet, stripes for ORC, blocks for Avro, blobs for Puffin
(decision 5). `open` reads nothing – the file is a value, and its loads run when the explorer asks
– and `hints` carry what the table knows of the file: its columns, by field id or by physical name,
its size, and properties of the format's own. So a file format can show a column under the name the
table gives it now, and skip a request for the size, without knowing which table format that is.

### Storage

```mermaid
classDiagram
  direction LR
  class StorageProvider {
    <<trait>>
    schemes
    open(properties) Storage
  }
  class Storage {
    <<trait>>
    length(path)
    open(path) SeekableInputStream
    list(prefix) Iterator
  }
  class FileIOStorage["FileIO storage"] {
    wraps an Iceberg FileIO
  }
  StorageProvider ..> Storage : creates
  Storage <|.. FileIOStorage

  class Local["local"] {
    LocalStorage, java.nio
  }
  class Hdfs["HDFS"] {
    HadoopFileIO
  }
  class S3["S3"] {
    S3StorageProvider · S3FileIO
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

  class ParquetInput["ParquetInput"] {
    Parquet InputFile
  }
  class OrcFs["OneFile"] {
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
  style AvroInput fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style DeltaIO fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
  style HudiIO fill:#f7f7f7,stroke:#9a9a9a,color:#7a7a7a,stroke-dasharray:4
```

`Storage` is the one interface every other axis reads through; the adapters on its right are what
the libraries see (decision 3). A provider is chosen by the location's scheme. A table loaded
through a catalog supplies its own: its FileIO arrives already configured – for a REST catalog,
with the keys it vended – so its `Storage` wraps that FileIO instead of one a provider opens. The
strategy is the same, only who supplies it differs.

A table a catalog loaded is read that way, through `FileIOStorage`. A table found by path has no
catalog to configure a FileIO, so it is read through the providers: `LocalStorage`, in `core`, on
`java.nio`, and `S3StorageProvider`, in `aws`, over Iceberg's `S3FileIO` with the client's own
keys (decision 12). The others are dashed. A provider is opened with properties, the catalog's and
then the table's, so keys a catalog vends for one table reach the store that reads it.

---

## Decisions

### 1. Each table format has its own model – **Decided 2026-12-11**

| Option | What it means |
|---|---|
| A. Iceberg as lingua franca | A Delta version is shown as a "snapshot", an add action as a "data file". |
| B. A model per format | Each format has its own domain model, tree and commands; nothing is shared between formats' models. |
| C. A shared skeleton | Concepts every format seems to have – commit, live file, partition, deletes – get neutral types; each format fills them in. |

**Outcome: B.** The author's reason: a shared skeleton would force the formats into one shape they
do not have. The concepts look parallel from a distance and part ways up close:

| Looks shared | Iceberg | Delta | Hudi | Where the likeness ends |
|---|---|---|---|---|
| commit | snapshot | version: a JSON file of actions in `_delta_log` | instant on the timeline | Iceberg's history is a graph with branches and tags; Delta's is one line; Hudi's instants have states (requested, inflight, completed) and include table services – clean, compaction – that are not data commits. |
| live file | data file of a manifest entry | `add` action | base file and log files of a file slice | Hudi's unit is a file group, whose slices change over time, not a file. |
| partition | tuple under a spec, which can evolve | `partitionValues`, from the columns chosen at creation | a path | In Iceberg a partition is derived, and only meaningful under one spec. |
| deletes | position and equality delete files, deletion vectors | deletion vectors | log files, merged at read | Hudi's log files carry updates as well as deletes. |
| column statistics | manifest metrics, by field id | per-file `stats`, by column name | column stats in the metadata table | Different keys, different granularity. |

What the formats share is therefore not a domain model but **the way the tool walks and shows
them**: a format exposes a table as a tree of nodes, each node names the loads it needs and the
panel it shows, and the explorer, the loop, the view and the CLI's renderer work on that protocol
alone (decision 5). Commands follow each format's own names (decision 8), and `diagnose` checks
each format against its own declared properties – Iceberg's table properties, Delta's `delta.*`,
Hudi's `hoodie.*` – keeping its conformance-only stance.

A question that spans formats – the small-file tail across a lakehouse of mixed tables – is
answered per format and compared, not through a common model. If a concrete use case later needs
a shared projection, it is added for that use case, with the format's own terms beside it.

### 2. Axes are traits: strategies, factories, adapters, one composition root – **Decided 2026-12-11**

| Option | Mechanism | Cost |
|---|---|---|
| A. Closed enums | `enum TableFormat { Iceberg, Delta }`, matched wherever behaviour differs. | A new format edits every match. |
| B. Service loading | A trait per axis; implementations found on the classpath by `java.util.ServiceLoader`. | Discovery is invisible, and a GraalVM native image needs it configured. |
| C. Traits wired by hand | A trait per axis; one place builds the implementations this build includes. | One line per implementation. |

**Outcome: C**, which is the classic patterns, each where it fits:

| Pattern | Where |
|---|---|
| **Strategy** | Each axis is a trait – `CatalogConnector`, `TableFormat`, `FileFormat`, `StorageProvider` and `Storage` – with one class per case. So are the connection strategies, `AccessDelegation` and `CatalogAuth` (decision 4). |
| **Factory method** | `CatalogConnector.connect` makes a `CatalogConnection`, and its `resolve` a `TableRef`; `TableFormat.open` makes a `TableReader`; `FileFormat.open` makes a `File`; `StorageProvider.open` makes a `Storage`. Callers never name a concrete class. |
| **Adapter** | `Storage` is adapted to each library's own I/O interface: Parquet's `InputFile`, ORC's Hadoop `FileSystem`, Avro's `SeekableInput`, Delta Kernel's `FileIO`, Hudi's `HoodieStorage` (decision 3). |
| **Composition root** | `app` builds the registry of concrete strategies once, by hand, and passes it down. Dependency injection without a framework. |
| **Command** | A `Source` is a read described as a value: a key the loads are filed under, and `fetch()` to perform it. The loop runs any source without knowing its axis. |
| **Chain of responsibility** | Each module's `FailureTranslation` turns its own library's exceptions into the user's terms; the registry tries them in order, the JDK's last. |

And SOLID, concretely: a new format is a new class plus one registry line, editing nothing else
(open/closed); `core` depends on the traits and the modules depend on `core`, never the reverse
(dependency inversion); the traits are small – a file format does not implement listing (interface
segregation); each class does one axis's job (single responsibility); and a toy implementation of
each trait in the tests proves `core` relies on nothing a real implementation would not provide
(Liskov substitution).

**Where a `match` stays.** The trade-off between the two is the expression problem: an enum makes
a new *operation* cheap and a new *case* expensive; a trait the reverse. Axes grow by cases, so
they are traits. Closed sets that grow by operations stay enums with exhaustive matches – `Msg`,
`Key`, `Loadable`.

One existing piece changes by this rule: `StorageAccess` is an enum matched in
`Iceberg.storageProperties`. It becomes a strategy whose implementations live where the property
names they produce are known – next to Iceberg's REST client – so `core` never spells an Iceberg
property.

**Built.** `StorageAccess` became a trait in `core`, renamed `AccessDelegation` and moved to the
catalog axis by decision 10; its implementations are `RestAccess`'s cases, in `iceberg`. A format's
node kinds turned out not to be a set that grows by operations: the navigation protocol fixes the
operations, so each kind is a case class implementing `Node`, and the explorer and the TUI match on
no kind at all.

**Names** say what a thing is to the tool, and borrow no name a wrapped library already uses
for something else – Iceberg's `Table` and `Catalog` stay Iceberg's, so a module imports both
without renaming either.

| Kind | Names |
|---|---|
| An address: what a thing is found by – a value | `CatalogRef` (properties: a type, a uri, a warehouse), `TableRef` (a name, a format, a location, properties) |
| A name in a catalog | `Namespace` (levels), `TableName` (a namespace and a name) |
| A factory, named for its axis | `CatalogConnector`, `TableFormat`, `FileFormat`, `StorageProvider` |
| What it opens, named for what it does | `CatalogConnection` – as a JDBC `Driver` connects to a `Connection` – `TableReader`, `File`, `Storage` |
| An implementation, prefixed with its format or library | `IcebergConnection`, `IcebergTableRef`, `IcebergTable`, `ParquetFile` |

`core` has one file per axis – `Catalog.scala`, `Table.scala`, `File.scala`, `Storage.scala` –
`Registry.scala` for the registry and the session, and `LocalStorage.scala`, the one
implementation that needs no library.

Service loading stays possible later, behind the same traits, if third-party plugins become a goal.

### 3. Storage: a thin trait of our own, adapted to every library – **Decided 2026-12-11**

Every format reads bytes, and each library brings its own abstraction for it: Iceberg's `FileIO`;
Delta Kernel's `FileIO` in `delta-kernel-defaults` (4.4.1, with `DefaultEngine.create(FileIO)`);
Hudi's `HoodieStorage` in `hudi-io` (1.2.1). Parquet wants an `InputFile`, ORC a Hadoop
`FileSystem`, Avro a `SeekableInput`.

| Option | The common layer | Cost |
|---|---|---|
| A. Iceberg's `FileIO` directly | `DelegateFileIO`: read, length, `listPrefix` – implemented by `S3FileIO`, `HadoopFileIO`, `ResolvingFileIO`, not by `InMemoryFileIO`. | Iceberg's API at the centre of Delta and Hudi support. |
| B. Hadoop `FileSystem` | S3A, ABFS, the GCS connector; every format supports it. | Heaviest; configured through Hadoop's `Configuration`; credentials a REST catalog vends go to `S3FileIO`, not to S3A. |
| C. A `Storage` trait of our own | Length, ranged read, list – little more. | One more layer, to keep thin. |

**Outcome: C.** `Storage` is a strategy, opened by a `StorageProvider` chosen from the registry by
the location's scheme, and it is the target of the adapters in decision 2. Its first
implementation wraps Iceberg's `FileIO`, so S3, GCS, ADLS and Hadoop come from mature code and
vended credentials keep working. `Parquet.ParquetInput` is the first adapter: Parquet's
`InputFile` over a `Storage`.

**Built.** `StorageProvider.open(properties)` and `Session.storage(location, properties)`: the
provider for the location's scheme, given the catalog's properties and then the table's. A scheme
no provider serves is `Failure.Unsupported`. `LocalStorage` is the first provider. `list` returns an
`Iterator`, so a prefix holding a million objects is paged as it is read, and `FileInfo` carries the
modification time when the store has one.

One layer that sees every read is also where an **I/O meter** belongs: requests and bytes per
load, shown beside the answer. The documents describe cost as depth – `metadata` → `manifests` →
`data` – and the meter makes it a number. Not built yet: Iceberg's own manifest reads go through
its `FileIO` directly, not through `Storage`, so a meter there has to wrap the `FileIO` too.

### 4. Catalogs and access: connection strategies – **Decided 2026-12-12**

Connecting to a catalog and reading its tables' files are separate problems with separate
credentials. Both are strategies (decision 2), each producing the properties its library expects:

- **`CatalogAuth`** – how the catalog is reached. Iceberg 1.12 implements every kind behind
  `rest.auth.type` (`none`, `basic`, `oauth2`, `sigv4`, `google`); a static bearer token is the
  `oauth2` manager's `token`, SigV4 lives in iceberg-aws. So each strategy only names properties.
- **`AccessDelegation`** – what the catalog is asked to do about the files: vend credentials, sign
  requests, or nothing, for the client's own keys. It is a request to the catalog – the REST
  spec's `X-Iceberg-Access-Delegation` header – so it is on the catalog axis (decision 10).
- **Capabilities are read, not assumed.** A REST catalog lists the routes it serves in its
  `/v1/config` response (`ConfigResponse.endpoints()`); a feature it does not serve is not offered,
  rather than failing when used. Not built yet.

"Any REST catalog" then means: the protocol is shared, and what differs – authentication, what
`warehouse` and `prefix` mean, which delegation is supported, which optional routes are served – is
covered by these strategies and by capabilities, proven per catalog against the real thing.

**Built, for 0.1:**

- **The catalogs file, `~/.config/txd/catalogs.yaml`** (`$XDG_CONFIG_HOME`, or `TXD_CONFIG`). Each
  catalog is the properties Spark and PyIceberg already take, under the same names, so a
  configuration is copied rather than translated; one key, `access`, is txd's own, because Iceberg
  has no property for delegation, only a raw header. YAML because the keys have dots in them: in
  YAML `s3.endpoint` is one key, in TOML and HOCON a path to quote. Read as YAML's node tree with
  snakeyaml-engine, so a value stays the text written (`warehouse: 0123` is not 123) and every
  problem is reported with its line, all at once. Secrets are references – `${env:NAME}`,
  `${file:path}` – read only for the catalog a command uses. Parsing the command line stays pure:
  it gives a `Target`, and `Main.resolve` turns that into a `CatalogRef`.
- **`CatalogAuth`: `none`, `basic`, `oauth2`, `sigv4`** (`RestAuth`), chosen as Iceberg chooses
  when `rest.auth.type` is absent, so a Spark configuration works unchanged. Not `google`: its
  manager is in iceberg-gcp, not in the build. What a strategy cannot do without is named before
  anything is sent. **A session outlives a token:** Iceberg's OAuth2 manager renews by token
  exchange (RFC 8693) by default, which an identity provider refuses unless told to allow it
  (Keycloak does), and the session dies with its first token. So client credentials turn exchange
  off and renew by asking again.
- **`AccessDelegation`: vended credentials, renewed, and client keys** (`RestAccess`). Iceberg's S3
  FileIO renews vended keys only if the catalog sends `s3.session-token-expires-at-ms` and
  `client.refresh-credentials-endpoint` with them; Lakekeeper has since 0.11, Polaris does too.
  Where a catalog sends no route, S3 answers `ExpiredToken`, reported as access denied with the
  remedy: `r` on the table. **Client keys** send no delegation header; the files are read with the
  client's own AWS identity. A catalog that vends unasked is not stopped: Iceberg uses the keys a
  table comes with first. The client's own identity is the SDK's default chain, and the profiles
  people sign in to on a laptop are in it: the SDK reads IAM Identity Center's and `aws login`'s
  only with its `sso`, `ssooidc` and `signin` modules, which the build has for that alone.

Tested in-process – a REST catalog that asks for each kind of credential, an S3 that checks which
keys it was sent – and on a real stack: Lakekeeper behind Keycloak on EC2, a bucket it vends keys
for through STS, explored from a laptop ([dev/lakekeeper-aws](../dev/lakekeeper-aws/README.md)).
SigV4 is proven only against AWS itself.

**Recorded, not built:** remote signing (`s3.remote-signing-enabled`, for stores without STS and
catalogs that do not vend); and what a user without every right sees – today each refusal is
`Failure.AccessDenied` on the panel that hit it.

### 5. The navigation protocol: trees contributed by formats – **Proposed**

Before the skeleton, `Node` was one enum holding every kind of place, Iceberg's and Parquet's
alike, and `Source` one GADT holding every read. With a model per format (decision 1) both become
open: **each format contributes its own subtree.**

- The protocol is `Node`: for each node its children, the loads it needs and its panel. A table
  format's `TableReader` hands over the root of its subtree; a file format's `File` the parts
  below a file and the tabs it adds to the file's panel.
- A table format answers, for a node of its own: its children, the loads it needs, its panel.
  Iceberg's nodes are partitions, snapshots, refs; Delta's would be versions and checkpoints;
  Hudi's the timeline and file groups.
- A file format does the same below a file. Today that tree is Parquet's, typed into `Node`; each
  format has its own:

  | Format | Below the file |
  |---|---|
  | Parquet | row groups → column chunks → (pages, through the page index) |
  | ORC | stripes → columns, with stripe statistics and the row index |
  | Avro | blocks – no footer, so counting them means one pass through the file |
  | Puffin | blobs: deletion vectors, sketches |

- The explorer keeps what it has now – keys, loads keyed by source, cancellation, tabs, scroll –
  and stops knowing what any node means. In the terms of decision 2: the protocol is a trait that
  every format implements.

**Built in the skeleton, as proposed**, with three things learned on the way:

- `Node` and `Source` are traits in `core`; a format's node kinds and reads are sealed families
  of case classes. Nodes and sources are values, compared as keys: they hold names, and objects
  whose identity is stable for a session – the `Session`, an opened table.
- An answer can reveal more needs. A table is opened by its format first; only then does it say
  what its panel reads. So when a load lands, the explorer asks for whatever the selected node
  and the open nodes now need, as it does when the selection moves.
- A source says whether it may be cancelled. A catalog's listing also builds the tree, so it is
  never cancelled; the explorer no longer knows which source that is.

Reading goes through `Storage`, with one small adapter per library: Parquet's exists; Iceberg's
iceberg-orc has an ORC one (`FileIOFSUtil`, a Hadoop `FileSystem` over an Iceberg `InputFile`),
package-private, so ours is written by hand like the Parquet one. A by-product: Avro as a file
format opens Iceberg's own manifests up to v3, and Parquet the ones the v4 draft writes.

**Built for ORC** (issue #6), with orc-core 1.9.9 `nohive`, the version and build Iceberg 1.12
reads with:

- `OneFile` is the adapter: a Hadoop `FileSystem` that holds one file and ignores the path it is
  asked for, so no Hadoop configuration, scheme or cache is involved. Its stream is positioned
  over `Storage`; writes throw.
- ORC has no field id. Iceberg keeps its ids in a type attribute, `iceberg.id`; other writers
  keep none, or their own. So the tail keeps every column's attributes as written, and the table
  format names the one with its ids in `FileHints.properties` (`orc.field-id-attribute`):
  `orc` knows no table format, and neither module depends on the other (decision 9). The rule
  of decision 10 decides the shape – a key, not a field: not every table format writes ORC.
- Three loads, each when it is shown: the tail (postscript, footer, metadata) when the file is
  selected; a stripe's footer when the stripe is, a few hundred bytes whatever the columns; one
  column's row index in a stripe when that column is – the decision 6 rule, which reading every
  column's index with the footer did not keep: a wide stripe's whole index held, to show one
  column's. The tail is two requests – four bytes
  that say the file ends as ORC, then ORC's 16 KiB guess – and the footer and the row index one
  each, by offset. Bloom filters and data streams are never read. `OrcSuite` counts the requests.
- Bytes that do not parse – a protobuf that does not decode, a length past the end – make the
  file `Corrupt`; the store's failures stay the store's. A tail is tried at the table's size,
  then at the store's, so a file cut short shows as one, not as an unreadable store.
- ORC's numbers are not Iceberg's. ORC counts values without nulls, and keeps only whether a
  column has a null; nulls are rows less values, and below a list or a map they are not known.
  A field of a struct that is null has no value and no null written, so ORC says it has none –
  and Iceberg's `OrcMetrics` records 0 nulls for it, where Parquet's metrics count them. The
  Check tab shows the difference.

### 6. Scale: no load holds more than what is shown – **Decided 2026-12-11**

One `Files` load used to hold every live file with its column metrics. The rule instead: **a load
holds what is on screen plus running aggregates, never the whole table.**

**Built**, for Iceberg, measured on tables `BigTable` generates (metadata only, metrics on ten
columns, manifests that each span every partition, two cores; `ScaleBench` prints the numbers):

| | 100 000 files, 2 000 partitions | 1 000 000 files, 5 000 partitions |
|---|---|---|
| before: every file with its metrics | 5.9 s, 343 MiB kept | out of memory at 3 GiB |
| the partitions, summed | 1.5 s, 4 MiB | 4.7 s, 23 MiB |
| one partition's files | 0.35 s | 1.8 s |
| one file's metrics | 0.5-0.9 s | 0.6 s |
| a frame, once its panel is built | 1-3 ms | 1-3 ms |
| going back to a node a moment later | the same | the same |

- **Partitions are summed while planning**, with no column metrics – decoding them is most of
  what reading a manifest costs – and each file is dropped once it is added up
  (`PartitionIndex`). What is kept per file is only Iceberg's matching of deletes to data files,
  for the data files that have any.
- **A partition's files are read when it is selected**, from the manifests of its spec whose
  partition bounds include its values – Iceberg's own pruning – in the worker pool. Each entry is
  matched to the partition by its spec and values (`PartitionKey`), so the pruning only decides
  how much is read. Not by the path Iceberg would write the partition to: a path spells a null and
  the string `"null"` alike, and two partitions were one.
- **A file's metrics are read when it is selected**, from the one manifest that lists it, and
  kept for that file only: per manifest, the next file would be free but every file's metrics
  would stay – tens of thousands in a manifest of a big partition.
- **Drawing builds only what is on screen.** The panel is built once per node and loads (`Last`,
  sixteen deep); a tab is laid out a line at a time, the grid's column widths measured once;
  the tree builds the rows in view. A grid of partitions, files or a storage report's files stops
  at a thousand rows (`Panels.Shown`), which the panel says: the tree is where every partition and
  file is walked.
- **`/` searches the tree**: the rows on screen, which is what is open – a closed node's children
  may not have been read. `n` and `N` repeat it.
- **Moving is cheap.** A load that may be cancelled waits 120 ms before it reads, so holding ↓
  past a thousand partitions reads none of them. A panel is kept, sixteen deep, for what it is
  drawn from – the node and the answers of the loads it `needs`, by identity – so another load
  answering does not rebuild it and going back to a node does not either. That holds because a
  node's panel reads only what it names in `needs`, which `Node` now says.
- **The explorer forgets.** An answer no selected or open node reads is kept for going back, up
  to 32 of them, the least recently read dropped first (`Retained`). Answers that took a second or
  more have a budget of four of their own, so a walk through files does not push out a storage
  listing. What an answer cost is timed by the loader, not declared by its source: the same read
  is quick on a laptop and slow over S3.
- **Listed, not checked.** A manifest's entries and a snapshot's changes are read without column
  metrics, and their grids stop at a thousand rows too. A manifest of 82 000 entries: 3.5 s and
  311 MiB kept with the metrics, 0.7 s and 74 MiB without. A storage report counts what it lists
  and keeps only the files it reports on. It reads every manifest list and manifest in the
  worker pool, which is as wide as the machine has cores: with 20 ms added to each file opened,
  as an object store would, `lake.pageviews` took 8.1 s one after another, 4.2 s on two cores.
- **A file is where it is.** A Parquet, ORC or Puffin file's node and loads are equal by storage, path
  and session; what the table knows of the file (`FileHints`) is left out of equality. With it
  in, every key press under a file of 2 000 columns compared and hashed every column's metrics:
  275 ms, now 2.4 ms. And a footer read for the table and for its file were two loads.
- **A file of gigabytes is read at its end only.** A 1.9 GiB file of 119 row groups of 16 MiB:
  its footer is 146 KiB, read in two requests, in 0.4 s; a column chunk's page index in 0.05 s.
  Each column's chunks are gathered once, so a footer of many row groups and many columns is not
  walked once per column. Data pages are never read.

**Not yet, on purpose.** Iceberg's partition statistics file is not used for the sums: it is a
cache an engine wrote, and whether it agrees with the manifests is itself worth checking – in
`diagnose`. Loads still answer once, not incrementally: the table-wide planning pass is the one
long enough to want progress (5 s for a million files, locally), and progress belongs in the
`Source` protocol, as a method with a default. Wide schemas still get no column filtering. A
snapshot's changes come from Iceberg's `SnapshotChanges`, which reads whole manifests: after a
commit that merged manifests, every merged manifest – 3.7 s on the million-file table.

### 7. One view model for the TUI and the CLI – **Decided 2026-12-11**

`Tab.scala` – panels as tabs of sections of toned cells – already separates what is shown from
how it is drawn. **Outcome:** the CLI prints the same sections as plain text; `--json` will
serialise the domain values, not the view. A format's panels are written once and appear in both,
and the CLI knows no format.

**Built.** `describe` prints the panel of the table's node: its title, then every section of every
tab in turn. `snapshots` and `refs` print the panel of the node of that name right under the table,
and `-n` keeps the first rows of each grid. `View.text` lays a panel out with no width to fit; the
CLI runs the loads a node needs one after another, as the explorer would, until it needs nothing
more. Iceberg's CLI renderers are gone, and with them the downcast to an Iceberg table. `Render`
keeps what is not a node's panel: the listing of `ls`, and failures.

### 8. Command names: each format's own – **Proposed**

Commands are named after Iceberg's metadata tables today: `snapshots`, `refs`, `files`,
`partitions`, `history`. With a model per format (decision 1), the rule extends naturally: **a
format's commands carry that format's names.** `snapshots` and `refs` exist for Iceberg tables;
Delta's `history` lists its versions, as Delta's `DESCRIBE HISTORY` does. A command whose concept
the table's format lacks says so. The same word can then mean different things per format –
`history` is the snapshot log in Iceberg and the version list in Delta – exactly as it does in
each format's own SQL. The tool's own commands, which describe no format's concept – `ls`,
`describe`, `explore`, `diagnose` – work on every table.

With decision 7 this is already how `snapshots` and `refs` behave: each prints the node of its
name, and a table whose format has none answers `Failure.NotInFormat` – "delta tables have no
snapshots" – pointing at `describe`.

### 9. Modules: one per dependency family – **Decided 2026-12-11**

| Option | Layout | Cost |
|---|---|---|
| A. One module, package boundaries | `txd.core`, `txd.iceberg`, `txd.parquet` packages. | Nothing stops `core` importing Iceberg; the seams hold only by discipline. |
| B. sbt subprojects | `core` depends on no format or cloud library; each implementation is a module; `app` wires them. | A multi-project build to learn and keep. |

**Outcome: B.** The criterion for a module is **a family of third-party dependencies that someone
may want to leave out** – not a concept. That gives a module per table format, per file format
and per cloud, which is how Iceberg itself is published: `iceberg-aws`, `iceberg-gcp`,
`iceberg-azure`, `iceberg-parquet`, `iceberg-orc`. A cloud's module holds everything that needs
that cloud's SDK, so `aws` is S3 storage now, and SigV4 catalog authentication and a Glue catalog
later – one SDK, one module. The weight is real: iceberg-aws with the AWS SDK and its HTTP clients
is 18 MB of today's distribution.

| Module | Holds | Depends on |
|---|---|---|
| `core` | axis traits, `Storage`, the navigation protocol, what a panel shows | nothing |
| `explore` | the TUI's runtime: its state, its loop, a panel's layout | `core`, Cats Effect, fs2 |
| `iceberg` | Iceberg as a table format, its Hadoop and REST catalogs, its model and tree | `core`, iceberg-core |
| `parquet` | Parquet as a file format | `core`, parquet-hadoop |
| `orc` | ORC as a file format | `core`, orc-core (`nohive`), hadoop-client-api |
| `hive` | Hive Metastore as a catalog | `core`, libthrift |
| `aws` | S3 storage; later SigV4 auth, Glue | `core`, iceberg-aws, AWS SDK |
| `app` | CLI, TUI, profiles, the composition root | everything, and TamboUI, decline |

Later, as their axes arrive: `delta`, `hudi`, `avro`, `hadoop` (HDFS), `gcp`, `azure`.
Dependencies point one way only – `core` ← implementations ← `app`, and `core` ← `explore` ←
`app` – and no implementation depends on another axis's implementation: `iceberg` reads its
tables' Parquet files through `FileFormat`, not by depending on `parquet`.

**Built: `explore` split out of `core`.** In the skeleton's first cut `core` also held the TUI's
runtime – the explorer's state and messages, its loop, a panel's layout – and so depended on Cats
Effect and fs2. No format used any of it. It is a module of its own now, and `core` depends on no
library: it holds the model and the contract by which a format shows itself – `Node`, and the
values of `Tab.scala` – which every format does use. That contract is presentation, not model;
separating the two too (a model that knows no `Node`, and a second trait per axis for showing it)
waits for a second consumer of the model that needs no tree – `diagnose`, or txd as a library –
because only then is it clear what the model shared across formats is.

### 10. `core`'s surface: settled before the formats arrive – **Decided 2026-12-11**

`core` is what every module implements, so each change to it is paid in every module. Before
adding a second format, catalog or store, its traits and values were checked against the ones the
table of axes plans: Delta, Hudi, Paimon; Hive Metastore, Glue, Unity, Nessie; HDFS, GCS, ADLS;
ORC, Avro, Puffin, Lance, Vortex.

**The rule that keeps it stable.** A trait that modules implement grows only by methods with a
default; a value that grows carries a `properties` map. A new capability is then a new method that
one module overrides, and a new setting a new key, not a new parameter in every module. A field
that every table format has a value for is the exception: it is a typed field with a default, so
nothing that builds the value changes. The first was what a table keeps per file for planning –
`FileHints.records`, and each `ColumnHint`'s counts and bounds – which Iceberg keeps in manifests,
Delta in `add` actions and Hudi in its metadata table; a file format checks its footer against it.

**What changed**, each for a case the first cut could not hold:

| Change | For |
|---|---|
| `CatalogRef` is a map of properties; `type` picks the connector, the URL's form only when it is absent | a Glue catalog, which has no URL; a Unity one, whose URL looks like any REST catalog's; settings no fixed field would hold |
| `Namespace` and `TableName` instead of dotted strings | levels that contain a dot; a namespace deeper than two levels |
| `TableRef.properties`, `Session.storage(location, properties)`, `StorageProvider.open(properties)` | keys a catalog vends for one table, reaching the store that reads its files |
| `StorageAccess` → `AccessDelegation`, on the catalog axis | it is a request to the catalog, not a property of a store |
| `FileHints`: columns by field id or physical name, the file's size, properties | Delta's column mapping, keyed by physical name; a table that knows a file's size, saving a request |
| `Storage.list` returns an `Iterator`; `FileInfo` has the modification time | a prefix with a million objects; Delta and Hudi, which list their logs |
| The CLI prints panels (decision 7) | a format whose author writes its panels once |

**New failures**, each a mistake the user fixes in a different place: `AccessDenied` – credentials
the catalog or the store refused (HTTP 401 or 403); `Unsupported` – a catalog type, table format
or scheme this build has no implementation for, naming the ones it has; `Corrupt` – a file that is
not what it claims to be, such as a Parquet file without its magic bytes; `FileMissing` – a file
the table's metadata names and storage does not have, which `StorageUnreadable` used to cover;
`NotInFormat` – a command asking a table for what its format does not have. A check of the tool's
own throws `FailureException` with the failure already stated, and `Failure.from` takes it as it is.

**Left as it is, on purpose:**

- `TableRef.format` is a `String`, a key into the registry: a format the build lacks must still be
  named in the failure that says so.
- `list` returns names, not `TableRef`s: listing a catalog does not load its tables – Iceberg's
  `listTables` returns identifiers only – and `resolve` is the load.
- `Node` and the values of `Tab.scala` are not frozen: they grow with what panels need. They are
  a contract between `core` and the formats only, so a change there is checked by the compiler in
  every module at once.

**Changed after review, 2026-12-12**, where the first cut broke its own rules. Each is a type that
said less than the code meant:

| Change | Why |
|---|---|
| `Source.failure` returns a `Failure`; `Loadable.Failed` holds it; `Panels.failed` renders it | a failure was stored as the lines the CLI would print, so nothing after it could tell one kind from another – not a retry, a colour or `--json` |
| `TableRef.preopened` (default: none) and `TableRef.located`; `TableFormat.open` takes a `LocatedTableRef` | `IcebergFormat.open` took any reference and threw for the kinds it did not make. Now a reference whose catalog already opened the table hands it over itself, and a format opens only a table at a location – total, with no type test |
| `Storage` is `AutoCloseable`, with nothing to close by default; a `Session` closes the stores it opened | an S3 store holds a client and its connection pool |

**Changed for the catalogs file, 2026-12-12** (decision 4):

| Change | Why |
|---|---|
| `CatalogRef.name`, empty by default; `label` and `asArguments` use it | a catalog of the catalogs file is called by its name, and an error suggests `-c prod`, which brings its credentials back – a URI does not |
| `access` is a key the tool reads (`CatalogRef.access`), and `forClient` leaves it out | how the client reaches a table's files is asked of the catalog, and no Iceberg property says it |
| `Failure.Misconfigured(source, problems)` | the catalogs file, and a catalog's properties checked before it is connected to: every problem at once, against where it is |

### 11. `explore` first: the CLI stays at four commands – **Decided 2026-12-11**

The roadmap plans a command per read: `files`, `partitions`, `history`, `manifests`, `commits` and
more. **Outcome:** the read path grows in `explore`, and the CLI keeps `ls`, `describe`,
`snapshots` and `refs`, adding none for now. The author's reason: what the tool does best is
letting a table be walked – from a snapshot to the files it changed, from a file to its pages –
and a command per read would repeat, one flat answer at a time, what the tree already shows in
context. Decision 7 keeps the door open: a command is a node's panel printed, so one can be added
when a script needs it.

**Built with it**, all in `explore`:

- a column chunk's **pages**, from the page index: rows, offset, size, nulls and bounds per page,
  and whether the bounds are ordered;
- a **snapshot** as a node: every summary key, the files it added and removed, its manifests;
- the current **manifests**, each with its partition summaries and live entries;
- **metadata**: earlier `metadata.json` files, the moves of `main` with rollbacks told from
  commits, every schema with what changed from the one before, specs, sort orders, statistics files;
- **storage** (R16, a report only): the location listed against everything the metadata names –
  orphans by directory and age, files too new to tell from a commit in flight (three days, as
  Iceberg's own action waits), files named but missing, and paths spelled with another scheme;
- a file's **Check** tab: the table's record count, value and null counts and bounds beside the
  footer's, and a column chunk whose **dictionary filled up** and fell back to plain encoding;
- **Puffin** as a file format: statistics files under `metadata`, and v3 deletion vectors under
  `partitions`, open on their footer and blobs. `PuffinFormat` is in the `iceberg` module, not one
  of its own: Puffin is part of the Iceberg spec, read with iceberg-core, through an `InputFile`
  adapted over `Storage` (decision 3). Partition statistics files, which are Parquet, open as
  Parquet.

### 12. A table by path: the files say which version is current – **Decided 2026-12-11**

A catalog's one job for a reader is to say which `metadata.json` is the table now. `R13` is for when
there is no catalog to ask – it is down, unreachable, or never was – and all there is is a
directory or a bucket prefix. **Outcome:** a catalog connector like any other, `PathConnector` in
`core`, which knows no format: the location is one table's directory, or one of its metadata
files, and the formats are asked in turn whether they find their metadata there. Only Iceberg
answers in this build.

- **Which connector takes a location.** The path connector comes first: a metadata file, any
  location in object storage – where the Hadoop directory catalog cannot go – or a local directory
  a format detects a table in. A local directory with no table in it is still a warehouse.
  `--type path` forces it.
- **Which metadata file is current.** The one named, if a metadata file is given. Otherwise the
  one `version-hint.text` names, which only Hadoop tables write, and otherwise the highest number
  – `v12.metadata.json`, `00012-<uuid>.metadata.json` – then the newest. A commit that failed can
  leave a numbered file no catalog ever pointed at; naming the metadata file is the way around
  that, and the table's overview says which file it read.
- **Read-only by construction.** Iceberg's `StaticTableOperations` reads that one file and refuses
  every commit; `StorageFileIO`, the tool's `Storage` adapted to Iceberg's `FileIO`, refuses
  every write.
- **Whose keys.** The client's own, through the providers: the AWS SDK's default chain for S3, or
  `-p` with Iceberg's property names (`client.region`, `s3.endpoint`, `s3.access-key-id`, …). A
  missing region or missing keys say what to set.
- **The CLI.** The table argument is optional: a location that is one table needs no name, and a
  catalog of many says so (`TableNotNamed`). A location where no format finds a table is
  `NoTable`.
- **Hadoop's checksums.** Its local file system writes a hidden `.<name>.crc` beside every file and
  hides them from its own listings. `LocalStorage` hides them too, so a table read by path lists
  as it does through its catalog, and no checksum is ever reported as an orphan.

A Delta table's `_delta_log/` will be detected the same way when Delta arrives; until then such a
directory is `NoTable`.

---

### 13. Inside the `iceberg` module: reads split by purity – **Decided 2026-12-12**

`Iceberg.scala` had grown to a thousand lines and fifteen jobs, and the line between I/O and
decoding ran through the middle of its functions: half of it turned Iceberg's Java values, already
in memory, into the model, and the other half read the files that produce them.

**Outcome.** The split follows what does I/O, not only the topic:

| Piece | Kind | What |
|---|---|---|
| `TableContext` | pure, built once per table | the metadata, every schema's columns by id, the specs, the worker pool: what every read shares |
| `Decode` | pure | Iceberg's values as the model's; the one place a nullable getter is asked, each through `Option` |
| `MetadataReads` | pure over metadata in memory | description, snapshots, refs, the history of `metadata.json` |
| `ManifestReads`, `PartitionReads`, `PuffinReads` | I/O | manifest lists and manifests; partitions, a partition's files, a file's metrics; a Puffin footer |
| `StorageReads` | I/O round a pure core | what the metadata names and what storage lists, compared by `StorageReport.compare` |
| `PartitionTotals`, `StorageReport.compare`, `PuffinReads.tail` | pure, in the model | the arithmetic and the comparisons, tested as properties |
| `Iceberg` | I/O | building a catalog, listing it |

**In Scala terms**, and what was not done:

- **Objects of functions, not classes with state.** The reads have no state of their own; the
  state is the table's, in one explicit value passed to each – the Reader pattern, by hand, as
  `loads` is passed to nodes. A `using TableContext` would read well and hide what a learner
  should see.
- **No trait over the reads, no `F[_]`.** There is one implementation, and the tests read the
  fixture warehouse for real; an algebra with one interpreter is ceremony.
- **No type class for decoding.** Every conversion needs the context, maps one type to one, and
  has no generic caller: plain functions say the same with no instances to find.
- **The sums are a value.** `PartitionTotals` has an empty element and an associative `|+|`, so a
  partition's are its files' combined and the table's its partitions', by one operation, whose
  laws are properties. The map they sit in stays mutable: a million files, one entry each.
  Measured on a million files, the planning pass took 4.8 s, against 4.2 s with eight mutable
  counters per partition – within what one run varies by.

### 14. Health: the rule shared, the screen each format's own – **Decided 2026-12-16**

`R17` is the first screen for a table: its state, where it is out of balance, and where to look
next. What goes out of balance is each format's own, and so is what the table declares against it:

| | Out of balance | Declared against |
|---|---|---|
| Iceberg | small files, manifests, snapshots kept, delete files, files under an old spec or sort order | table properties and metadata fields; Iceberg's defaults, those of the procedure that fixes it included – `rewrite_data_files` rewrites a file under 75 % of `write.target-file-size-bytes` |
| Delta | the log since its last checkpoint, history kept, deletion vectors, columns without statistics | `delta.checkpointInterval`, `delta.logRetentionDuration`, `delta.deletedFileRetentionDuration`, `delta.dataSkippingNumIndexedCols` |
| Hudi | small base files, log files waiting for compaction, versions the cleaner keeps, the timeline | `hoodie.parquet.small.file.limit`, `hoodie.clean.commits.retained` – many of them a writer's settings, which the table may not store |
| Parquet, ORC | row groups or stripes, codecs, a page index or bloom filter missing | nothing of their own: the table format declares them – Iceberg's `write.parquet.row-group-size-bytes`, `write.orc.stripe-size-bytes`, `write.parquet.bloom-filter-enabled.column.*` |

| Option | What it means |
|---|---|
| A. One health screen in `core` | `core` lays out the sections – files, history, deletes – and each format fills them in. |
| B. A health node per format | Each table format contributes its own node, tabs and checks; `core` holds only what every format's health is made of. |

**Outcome: B.** A is decision 1's shared skeleton again, and the table shows where it breaks:
Hudi names its small file in a property, Iceberg in a procedure's default, and a file format names
its thresholds nowhere – its table format does.

**In `core`**, nouns of the tool's own, as `Failure` is:

- **`Finding`**: what is checked – a property or a metadata field, by its format's name –; where,
  as a path in the format's terms (the table, a partition, a Delta version, a Hudi file group); the
  measurement; the threshold and its source; the impact; the remedy; and how to verify it by hand.
  It knows no format. The rule it follows is [diagnostics.md](diagnostics.md)'s: facts by default,
  a verdict only against a threshold the table has, no score. `diagnose` (`R9`) and `--json` will
  read the same values.
- **`TableReader.health: Option[Node]`**, a method with a default (decision 10). `TableNode` puts
  it first among the table's children, so health is in the same place in every format, and a
  format with none shows none.
- **`File.findings`**, a method with a default: what a file format finds in a file against what
  its table declares.
- **Helpers**: running aggregates – a log histogram, with exact counts in the bands a check
  names – and the Summary's index of every check, a line each, with a tab's blocks of the same
  checks in full.

**Each format's own**: the tabs, the checks, their order. Iceberg's health has Summary, Metadata,
Data, Partitioning, Sorting, Deletes and History; Delta's would have its log and checkpoints,
Hudi's its file groups, compaction and cleaner. Only the Summary's layout is common, from the
helpers.

**The table format declares, the file format compares.** The modules do not depend on each other
(decision 9), so the table format passes what it declares in `FileHints.properties`, under keys
the file format defines, with where each came from – as it passes `orc.field-id-attribute`
(decision 5). The file format returns findings. A table that declares nothing gets the file's
facts and no verdict, and the file format does nothing different for it.

**In `explore`, with no command of its own** (decision 11). A check that reads more than the
manifests – sort-key overlap from bounds, a sample of footers – will run only when asked, with
what it would read shown first; until one can be asked for, none is listed.

**A finding of each kind, written out before the type was settled.** Its fields have to hold all
of these:

| | Where | Checked | Threshold from | Impact in | Verified by |
|---|---|---|---|---|---|
| Iceberg | the table, a partition | `write.target-file-size-bytes` | `rewrite_data_files`' `min-file-size-bytes`: 75 % of the target, by default | bytes; scan weight, by `read.split.open-file-cost` | `SELECT … FROM <table>.files` |
| Delta | the table | `delta.checkpointInterval` | the property; else 10 commits, the reference implementation's – the protocol requires none | commits a reader replays | `_delta_log/_last_checkpoint` |
| Hudi | a file group of a partition | `hoodie.parquet.small.file.limit` | Hudi's default, 100 MB – if the table stores the setting at all | bytes in small base files | the file group's slices |
| Parquet, in Iceberg | a data file | `write.parquet.row-group-size-bytes` | Iceberg's, passed in `FileHints` | row groups | the file's footer |

They changed three things in diagnostics.md's first cut, which was Iceberg's alone: where a finding
is, is a path, not one of table, partition, ref and spec; impact is in bytes, and in a second unit
only where the format has a cost model of its own; and a default is named with its format, and
with the procedure option it belongs to.

**`Toy` keeps `core` honest.** The core's test format has a health node of its own, with other
tabs and findings than Iceberg's, and the explorer is tested on it.

**Built, as a prototype, for Iceberg** – reworked three times after a look at it, then once after
a review. The first found one long Summary to scroll, too much text in a finding, a histogram empty
but for one bar, and a list of partitions the tree already has; the second, notes beside titles,
values run together on one line, a tab that still scrolled, and a tally no one could read; the
third, the table's Overview said again, checks split over sections so that none showed them all,
checks listed that could not run, a finding's writers and partitions that grow with the table, and
bars from 0 whatever the sizes. The review found a manifest check that fired on manifests merged as
far as they go, fixes that did not say how much `rewrite-all` takes, a sort check that claimed more
than a file records, text wrapped at a fixed width and cut by a narrower pane, and histograms of
uniform data drawn as one bar and four empty rows:

- **A screen to a tab, no tab to scroll.** Summary is an index: what the Overview does not say –
  how much data, in how many partitions, how it is written – then every check a line, findings
  first and largest first, each with the tab that tells more. Metadata, Data, Partitioning,
  Sorting, Deletes and History – the order an engineer looks in – each tell their checks in
  full, then their facts and bars. Every check is described in [health.md](health.md).
- **The write modes, against the commits.** The Summary shows `write.delete.mode`,
  `write.update.mode` and `write.merge.mode` as the table declares them. A commit kept that wrote
  delete files where the table declares copy-on-write is a finding: the table says how it is to be
  written, and the writer did otherwise. Nothing is found against merge-on-read, since a
  copy-on-write commit cannot be told from an overwrite.
- **Only checks that can fail, and run.** `write.metadata.previous-versions-max` is a fact, not a
  check: Iceberg trims the log to it at every commit. A check that reads more than the manifests
  is listed once it can be asked for.
- **Laid out alike, everywhere in `explore`**: a section's title on a line of its own, what it
  shows on the line under it – for every format's panels and the CLI's output alike, since they
  are the same panels (decision 7).
- **A check in labelled rows**: a finding's headline for the index; `against`, `what`, `where`
  and `fix` in its tab, and `seen`, `why` or `error` for the other results. Each is a line, however
  large the table: `where` counts partitions, it does not name them, and `fix` says how many
  files and bytes `rewrite_data_files` would take, by its planner's own rule. The query that
  reproduces a finding is kept, not shown.
- **A fix is what the procedure does, read in its planner.** `rewrite_data_files` takes a file for
  its size or its deletes only, so the fix for files under an older spec or in no sort order
  names `rewrite-all`, with a `where` on the partitions to rewrite, and says how much
  `rewrite-all` takes without one: the whole table. Its estimate groups the files under older
  specs as one, as the planner does.
- **The manifest check asks Iceberg's question**: what would a merging commit merge now? Each
  spec's data manifests are packed as `ManifestMergeManager` packs them, with Iceberg's own
  `BinPacking.ListPacker`, in the manifest list's order; a bin of one is kept, the newest's bin
  merges at `commit.manifest.min-count-to-merge`, any other at two. Manifests merged as far as
  they go are all under the target and no finding. Not applicable when
  `commit.manifest-merge.enabled` is false.
- **A file's sort order is what its writer declared.** Spark records it only from Iceberg 1.11,
  so the check says "do not record sort order 1", and its fix says that an older runtime records
  0 even for a sort rewrite. No writer's version is in the metadata to tell the two apart.
- **A write mode set against past commits** may have changed since them: the fix names the writer,
  the change, and the mode.
- **Five rows of bars, fitted to the spread**: equal, from the 1st percentile to the 99th, at a
  round width – 1, 1.5, 2, 2.5, 3, 4, 5, 6 or 8 of a unit, ten or a hundred of it – starting at a
  multiple of it, and a row each for what is smaller and larger when there is any; the bars are
  as many as make five rows with those. Values each within a tenth of their median are one bar,
  from the least to the greatest, and the note says so. File sizes are counted finely on
  a log scale in the pass (`SizeSketch`, 32 bins to a doubling, some 1 300 counters) and drawn as
  bars afterwards, good to 2 % at their edges; partitions, in memory already, exactly
  (`Bars.of`). The four bands of the table's own thresholds come first, counted exactly.
- **Text at the pane's width.** A check's labelled rows are prose (`Section.Prose`, `Wrapped`):
  the label once, the value wrapped under its own start at the width the pane has, and the
  explorer counts a tab's lines at that width to know how far it scrolls. A note under a title
  wraps the same way; a grid's columns of words shrink before its numbers; the tab bar keeps the
  current tab in sight, with `‹` and `›`. One layout from a big monitor to a 14-inch laptop.
- **Yellow asks for a fix**: findings only. What is worth noticing and asks nothing – `current`,
  a ref, SEE – is a soft blue (`Tone.Accent`), and bars have their own colour (`Tone.Bar`).
- **Partitions as distributions**: data files and bytes per partition, min, median, p90 and max,
  and bars of each, with `default-spec-id` and the files by spec: what the partitioning is, and
  what of the table is still under an older one.
- **Deletes against their threshold**: the data files with deletes of their own, in two bands
  either side of `delete-ratio-threshold`, counted exactly.
- **`core`, `Health.scala`**: `Threshold` and its source, `Finding`, `Impact`, `CheckResult`
  (applicable, not applicable, failed); `SizeBands`; `SizeSketch` and `Bars`;
  `HealthPanels` – the index, a tab's details, bars.
- **Iceberg**, split by purity as decision 13 splits it: `HealthReads` – the thresholds, from
  `TableProperties` and the constants of the planners `rewrite_data_files` runs, never written out
  here; `metadata.json`, the snapshots and the manifest list; `expire_snapshots` applied over
  `StaticTableOperations`, never committed – and the counter the planning pass adds each file to.
  `HealthChecks`, pure: the results, and which tab tells each. `HealthTabs`: the tabs.
- **One pass, shared.** The planning pass of `partitions` counts sizes, sort orders, specs and
  deletes as it sums the partitions, and each partition sums the files a rewrite
  would take. On a million files: 4.1–4.6 s with the counts and without them, and the same
  22 MiB kept. What `metadata.json` and the manifest list say: 0.1 s. The History and Metadata
  tabs need no pass, and show at once.
- **Who writes how** is the History tab's: each engine and operation's commits in the week to
  the last, with the files a commit adds and their size, from the snapshots' summaries. A
  finding no longer names the writers of the files it found: there can be many, and the line
  grew with them.
- **A table to look at**: `ProductionTable` writes one, metadata only, the ways a production
  table is written – compacted, streamed in small files, overwritten with giants, under an old
  spec, unsorted, with deletion vectors and equality deletes – since a fixture whose files are
  all one size shows little of the health tabs.
- **Not yet:** checks that read more than the manifests – sort-key overlap, a sample of footers,
  the bytes `expire_snapshots` would free – which wait for `Node.requests`, and `File.findings`,
  which no format implements yet.

## Not decided here

- Views (Iceberg and others): still listing only, as in `model.md`.
- Writes (`W1`-`W10`): the write path adopts each format's own commit algebra when it comes.
- Third-party plugins at runtime: possible later behind the same traits (decision 2).
- A native image: kept possible – no runtime discovery, no JNI – not yet attempted.
