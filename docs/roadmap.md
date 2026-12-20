# Roadmap

## What there is

`demo`, a warehouse to try it on, and `explore`, with every Iceberg table as a tree: health,
metadata and history, snapshots and what each changed, manifests, partitions, data and delete
files, a Parquet file down to its pages and an ORC file down to its row index, storage against the
metadata. `ls`, `describe`, `snapshots` and `refs` print what it shows, and may change.

Catalogs: Iceberg REST (OAuth2, SigV4, vended credentials), Hive Metastore, Hadoop-layout
warehouses, a table by path. Storage: local and S3. Releases: [GitHub](https://github.com/Visorgood/txd/releases)
and Homebrew.

## What comes next

No dates, and the order may change.

1. **Polish.** What people find wrong with what is there comes first:
   [issues](https://github.com/Visorgood/txd/issues). And `configure`, for the catalogs file.
2. **The axes.** More of each, behind the same tree ([architecture](architecture.md#the-axes)):
   - catalogs: Glue, Unity, Nessie;
   - table formats: Delta Lake, Hudi, Paimon;
   - file formats: Avro, then Lance and Vortex once Iceberg admits them;
   - storage: HDFS, GCS, Azure.
3. **A few diagnostics.** Files that overlap on the sort column; a table as of a snapshot; which
   files a filter would read; a table's health as text, for a ticket or a CI job.

## What it will not be

- A query engine: DuckDB, Polars and DataFusion do that.
- A catalog server.
- A web UI.
- A writer, until reading is trusted: every write states what it would do first.
