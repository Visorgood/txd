# txd – Table Exploration & Diagnostics

**Interactively explore and diagnose lakehouse tables in the terminal.**

[![CI](https://github.com/Visorgood/txd/actions/workflows/ci.yml/badge.svg)](https://github.com/Visorgood/txd/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/Visorgood/txd)](https://github.com/Visorgood/txd/releases)
[![License](https://img.shields.io/github/license/Visorgood/txd)](LICENSE)

![txd explore, walked from the catalog to a table and its health – the Summary of every check, then the Data tab – then to a partition, a data file and its Check tab, a row group and a column chunk](docs/images/demo.gif)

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
  ([health](docs/health.md)).
- **The table as Iceberg keeps it** – schema, partition spec and sort order with their history,
  every snapshot's summary, refs, the manifests and their partition summaries.
- **What a commit changed** – the files a snapshot added and removed: a compaction, an
  overwrite, a delete.
- **Partitions and files** – files, records, bytes and deletes per partition, and which delete
  files apply to which data file. The small-file tail is one screen away.
- **Inside a Parquet file** – row groups; column chunks with their codec, encodings, statistics,
  dictionary and bloom filter; pages from the page index; and the footer checked against what the
  table records about the file.
- **Inside an ORC file** – stripes; each column's encoding, streams and statistics; the row index;
  and the tail checked against the table's metrics, which for ORC can differ from what a reader
  sees.
- **Storage against metadata** – orphan files in S3 or on disk that nothing names, and files
  named but missing.
- **Big tables** – a million files explore in a few seconds and a few dozen MiB, because nothing
  is read until it is selected.

## Install

```bash
brew install visorgood/tap/txd
```

No Java to install: each release has an archive per platform – macOS on Apple Silicon or Intel,
Linux on x64 or ARM – with a Java runtime of its own inside. Without Homebrew, download
`txd-<version>-<platform>.zip` from [Releases](https://github.com/Visorgood/txd/releases), unpack
it and run `bin/txd`.

## Quick start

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

## Documentation

- [Usage](docs/usage.md) – naming a catalog, the catalogs file, credentials of every kind,
  `explore`'s tree and keys, the commands, errors.
- [Roadmap](docs/roadmap.md) – who it is for, the use cases, what is built and what comes next.

Design notes, for the curious: [architecture](docs/architecture.md) – catalog, table format, file
format and storage as axes, and the decisions behind them; [the TUI](docs/tui.md);
[the model](docs/model.md) of Iceberg's metadata; the planned [`diagnose`](docs/diagnostics.md)
and [commands for scripts](docs/cli.md); [releasing](docs/releasing.md).

## Status

Early: `explore` and four commands that print what it shows – `ls`, `describe`, `snapshots`,
`refs`. Written in Scala 3 on Apache Iceberg's Java library, the reference implementation – so
what format v3 adds, such as deletion vectors, is read as it is written. What comes next is in the
[roadmap](docs/roadmap.md#the-plan).

## Contributing

Issues are welcome: bugs, ideas, a table that looks wrong in `txd`. Pull requests are not being
accepted yet.

## License

[Apache License 2.0](LICENSE).

Apache Iceberg, Iceberg, Apache Parquet, Parquet, Apache ORC, ORC, Apache Hadoop, Hadoop and
Apache are trademarks of The Apache Software Foundation. `txd` is not affiliated with or endorsed
by it.
