# txd – Table Exploration & Diagnostics

**Interactively explore and diagnose lakehouse tables in the terminal.**

[![CI](https://github.com/Visorgood/txd/actions/workflows/ci.yml/badge.svg)](https://github.com/Visorgood/txd/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/Visorgood/txd)](https://github.com/Visorgood/txd/releases)
[![License](https://img.shields.io/github/license/Visorgood/txd)](LICENSE)

![txd explore, walked from the catalog to a table and its health – the Summary of every check, then the History tab – then through its partitions, a day and then a country, to a data file and its Check tab, a row group and a column chunk](docs/images/demo.gif)

`txd` opens tables in a catalog as a tree you can walk: from the catalog to a table, through the
table's metadata and history, down to its data files and what is inside them. It reads only what
you look at, so it stays quick on tables of millions of files, and it never writes. It answers the
questions that otherwise take a notebook and a handful of metadata queries: why is this table slow,
what did that commit change, which files does nothing reference any more.

Today `txd` reads **Apache Iceberg** tables with **Parquet** or **ORC** data files – from REST catalogs,
Hive Metastore, Hadoop-layout warehouses or a plain path, on local disk or S3. Other table formats,
file formats and stores are planned behind the same tree ([architecture](docs/architecture.md#the-axes)).

![What txd covers. Catalogs: Iceberg REST, Hive Metastore, Hadoop and a path are built; Glue, Unity and Nessie are planned. Table formats: Iceberg is built; Delta, Hudi and Paimon are planned. File formats: Parquet, ORC and Puffin are built; Avro, Lance and Vortex are planned. Storage: local and S3 are built; HDFS, GCS and ADLS are planned.](docs/images/coverage.png)

## An Iceberg table, from the catalog to a Parquet page

- **The table's health** – every check a line, each against what the table declares or Iceberg's
  documented default: file sizes against the target and what `rewrite_data_files` would rewrite,
  files outside the sort order or under an old spec, deleted rows, write modes against the
  commits, snapshots past retention, manifests a merge would merge. No score
  ([diagnostics](docs/diagnostics.md#health)).
- **The table as Iceberg keeps it** – schema, partition spec and sort order with their history,
  every snapshot's summary, refs, the manifests and their partition summaries.
- **What a commit changed** – the files a snapshot added and removed: a compaction, an
  overwrite, a delete.
- **Partitions and files** – partitions opened a field at a time, a day and then its countries,
  each with its files, records, bytes and deletes; which delete files apply to which data file.
- **Inside a Parquet file** – row groups; column chunks with their codec, encodings, statistics,
  dictionary and bloom filter; pages from the page index; and the footer checked against what the
  table records about the file.
- **Inside an ORC file** – stripes; each column's encoding, streams and statistics; the row index;
  and the tail checked against the table's metrics, which for ORC can differ from what a reader
  sees.
- **Storage against metadata** – orphan files in S3 or on disk that nothing names, and files
  named but missing.
- **Big tables** – a million files explore in seconds, because nothing is read until it is
  selected: what stays in memory is a few dozen MiB, though reading takes a few hundred.

## Install

```bash
brew install visorgood/tap/txd
```

No Java to install: each release has an archive per platform – macOS on Apple Silicon or Intel,
Linux on x64 or ARM – with a Java runtime of its own inside. Without Homebrew, download
`txd-<version>-<platform>.zip` from [Releases](https://github.com/Visorgood/txd/releases), unpack
it and run `bin/txd`.

## Quick start

To try it with no catalog of your own:

```bash
txd demo
```

makes a warehouse on this machine, once – one table, `lake.pageviews`: three months of web events
in about 3 000 real Parquet files, with a partition spec changed halfway, deletes, a compaction,
tags and orphan files – and opens it. It is kept under `~/.cache/txd/demo`; `txd demo` opens it
again, and so does `txd explore -c demo` – every command takes `-c demo`.

On your own tables:

```bash
txd explore /path/to/warehouse            # a directory of Iceberg tables
txd explore s3://bucket/path/to/table     # one table, by its location: no catalog needed
```

An Iceberg REST catalog is named once, in `~/.config/txd/catalogs.yaml`, with the same
properties Spark or PyIceberg take. Tested against Lakekeeper; Polaris, Nessie, Gravitino and
Glue's REST endpoint speak the same protocol.

```yaml
catalogs:
  lake:
    uri: http://localhost:8181/catalog
    warehouse: demo
    credential: ${env:LAKE_CREDENTIAL}    # OAuth2 client_id:secret, from the environment
    oauth2-server-uri: https://idp.example.com/realms/lake/protocol/openid-connect/token
    scope: lakekeeper                     # what your identity provider grants
```

```bash
txd explore -c lake
```

The arrows move and → opens; Tab moves to the panel and `[` `]` switch its tabs; `/` finds;
`q` quits. Credentials, for the catalog and for the files, the other ways to name a catalog and
the whole tree are in [docs/usage.md](docs/usage.md).

## Next to other tools

Other tools look into Iceberg tables from the terminal. What each is built on, what it does that
`txd` does not, and when it last released, as of 20 December 2026:

| Tool | Built on | What it has that `txd` has not | Last release |
|---|---|---|---|
| [TableSleuth](https://github.com/jamesbconner/TableSleuth) | Python: PyIceberg, PyArrow, DuckDB | Delta Lake; a web UI; data sampling; compaction advice by thresholds of its own. No REST catalog | 0.6.1, Feb 2026 |
| [iceberg-meta](https://github.com/MandlaSibanda196/iceberg-meta) | Python: PyIceberg | JSON and CSV output; a diff of two snapshots; a health report of its own | 0.2.5, Mar 2026 (all seven releases in two days) |
| [icepeek](https://github.com/manfredcml/icepeek) | Rust: iceberg-rust | rows, filtered; time travel. Of catalogs, REST only | 0.1.0, Feb 2026 (the only one) |
| [icefloor](https://github.com/gkoenig/icefloor) | Python: PyIceberg, PyArrow | Azure storage; a Unity Catalog guide | 0.2.0, Oct 2026 |
| [PyIceberg CLI](https://py.iceberg.apache.org/cli/) | Python: PyIceberg | writes – create, drop, rename, properties; JSON output. No interactive mode, nothing inside a file | 0.12.0, Sep 2026 |

Where `txd` goes further:

- **Iceberg's own Java library.** The others read with PyIceberg or iceberg-rust, which trail it:
  by Iceberg's [implementation status](https://iceberg.apache.org/status/), only Java reads ORC
  data files and plans with Puffin statistics, and neither of the two writes deletion vectors yet.
  PyIceberg 0.12 cannot plan a scan that meets an equality delete; `txd` shows which data files
  each delete applies to.
- **Health by Iceberg's own rules.** A check fires only against what the table declares, or
  Iceberg's default: what `rewrite_data_files` would rewrite by its planner's rule, what
  `expire_snapshots` would remove, computed by Iceberg and never committed, what a merging
  commit would merge, packed as Iceberg packs. No threshold of its own, no score.
- **Down to the bytes.** A Parquet file to its page index and bloom filters, an ORC file to its row
  index, each checked against what the table records about it; storage against the metadata.
- **A million files** explore in seconds, keeping a few dozen MiB of them in memory.
- **One archive with its own Java** – no Python environment to set up, nothing else to install.

`txd` is young too: its first release was on 12 December 2026.

## Documentation

- [Usage](docs/usage.md) – naming a catalog, the catalogs file, credentials, `explore`'s keys, the
  commands, errors.
- [Diagnostics](docs/diagnostics.md) – the rule every check follows, and each check of a table's
  health: what it measures, against what, the fix.
- [Roadmap](docs/roadmap.md) – what comes next.

For the curious: [architecture](docs/architecture.md), [the TUI](docs/tui.md),
[the model](docs/model.md) of Iceberg's metadata.

## Status

Early: `demo` and `explore`. Four more commands print what `explore` shows – `ls`, `describe`,
`snapshots`, `refs` – and may change. Written in Scala 3.

## Contributing

Issues are welcome: bugs, ideas, a table that looks wrong in `txd`. Pull requests are not being
accepted yet.

## License

[Apache License 2.0](LICENSE).

Apache Iceberg, Iceberg, Apache Parquet, Parquet, Apache ORC, ORC, Apache Hadoop, Hadoop and
Apache are trademarks of The Apache Software Foundation. `txd` is not affiliated with or endorsed
by it.
