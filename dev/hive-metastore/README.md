# A test stand for Hive Metastore

`txd` against real metastores, Hive 4.1 and Hive 3.1, on the laptop: each in a Docker container,
with the fixture warehouse's Iceberg tables registered in it the way Iceberg's own catalog for
Hive registers them. The metastores hold only names and paths; the tables' files stay on the
laptop's disk, where `txd` reads them.

```
laptop
txd ── thrift://localhost:9083 ──> Hive 4.1 metastore (Docker, Derby inside)
    ── thrift://localhost:9084 ──> Hive 3.1 metastore (Docker, Derby inside)
    └── reads the files ─────────> /tmp/txd-hms/wh
```

What it checks that the tests cannot: the Thrift calls against Hive's own servers of the two
generations – Hive 4 dropped `get_table` and `get_table_objects_by_name`, Hive 3.1 has both old
and new – and a table's location as a real metastore rewrites it (`file:/tmp/...`). The tests run
Hive 4.1's generated server in the JVM, and stand in for a metastore older than Hive 2.3, which
has no Docker image to try.

No authentication: these metastores ask for none, and `txd` does not do Kerberos yet.

## What it needs

1. **Docker.** Check with:

   ```bash
   docker version
   ```

   It should print a `Client` and a `Server` section. If Docker Desktop is installed but not
   running, `open -a Docker` starts it. If there is no Docker at all, Colima runs it without
   administrator rights, from Homebrew:

   ```bash
   brew install colima docker
   colima start --memory 4
   docker version
   ```

   `colima start` downloads a small Linux VM the first time, a few minutes; 4 GB of memory leaves
   room for two metastores. `colima stop` stops it when done.

2. **sbt and a JDK**, as for building `txd`: from the repository root, `sbt app/stage` works.

3. **Ports 9083 and 9084 free.** `lsof -i :9083 -i :9084` prints nothing when they are.

Everything below runs on the laptop, from the repository root (`cd ~/workspace/txd`), in zsh or
bash.

## 1. Start the metastores

Hive 4.1, Apache's image, built for both Intel and Apple Silicon:

```bash
docker run -d --name txd-hms4 -p 9083:9083 --env SERVICE_NAME=metastore apache/hive:4.1.0
```

Hive 3.1.3: Apache's image is for Intel only (`linux/amd64`), so on Apple Silicon – `uname -m`
says `arm64` – Ilum's build of the same Hive, which has both, started the same way:

```bash
docker run -d --name txd-hms3 -p 9084:9083 --env SERVICE_NAME=metastore ilum/hive:3.1.3     # arm64
docker run -d --name txd-hms3 -p 9084:9083 --env SERVICE_NAME=metastore apache/hive:3.1.3   # x86_64
```

The first run downloads the images, 1–1.5 GB each. Each metastore then creates its Derby
database and starts, in a minute or so. It is ready when its log says so:

```bash
docker logs txd-hms4 2>&1 | grep -i "metaserver on port"
docker logs txd-hms3 2>&1 | grep -i "metaserver on port"
```

Nothing printed: not yet – wait and look again. `docker ps -a --filter name=txd-hms` shows
whether both are `Up`; one that `Exited` says why in `docker logs --tail 50 <name>`. One `Up` for
two minutes with no such line may word it otherwise: go on, and step 3 tells.

## 2. The tables

The fixture warehouse, plus the ORC table, in a new directory (the builder refuses one that has
files):

```bash
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Warehouse /tmp/txd-hms/wh"
sbt "app/Test/runMain io.github.visorgood.txd.app.OrcTable /tmp/txd-hms/wh"
```

A stack trace about `ShutdownHookManager` at the end of each is harmless (AGENTS.md).

## 3. Register them in each metastore

```bash
sbt "hive/Test/runMain io.github.visorgood.txd.hive.Register thrift://localhost:9083 /tmp/txd-hms/wh"
sbt "hive/Test/runMain io.github.visorgood.txd.hive.Register thrift://localhost:9084 /tmp/txd-hms/wh"
```

Each prints a line per database and table. A table of the warehouse becomes
`<first directory>.<the rest, joined by _>`, since a metastore's namespaces are one level deep:

| In the warehouse | In the metastore |
|---|---|
| `prod/events/clicks` | `prod.events_clicks` |
| `prod/events/impressions` | `prod.events_impressions` |
| `staging/events_orc`, `events_v3`, `pageviews`, `raw` | `staging.events_orc`, … |
| – | `prod.legacy_csv`: Hive's own, not Iceberg |

`Register` registers what is not there yet, so running it again is harmless. If it fails with
`Connection refused` or `TTransportException`, the metastore has not finished starting: wait and
run it again.

## 4. Build txd

```bash
sbt app/stage
TXD=$PWD/target/out/jvm/scala-3.10.1/txd/universal/stage/bin/txd
```

`TXD` is the build just made, not a `txd` installed by Homebrew, which may be older. Set it again
in every new terminal.

## 5. The checks

For each metastore: first with `P=9083`, then with `P=9084`.

```bash
P=9083
```

| # | Command | Expected |
|---|---|---|
| 1 | `$TXD ls thrift://localhost:$P` | `default`, `prod` and `staging`, all namespaces – `default` is the metastore's own, and empty |
| 2 | `$TXD ls thrift://localhost:$P prod` | `prod.events_clicks`, `prod.events_impressions`: Iceberg's only |
| 3 | `$TXD ls thrift://localhost:$P prod -p list-all-tables=true` | the same, and `prod.legacy_csv` |
| 4 | `$TXD describe thrift://localhost:$P prod.events_clicks` | the table as `$TXD describe /tmp/txd-hms/wh prod.events.clicks` prints it, under its name here |
| 5 | `$TXD snapshots thrift://localhost:$P staging.pageviews` | its snapshots |
| 6 | `$TXD describe thrift://localhost:$P prod.legacy_csv` | `no table format hive in this build` – `this build has: iceberg` |
| 7 | `$TXD describe thrift://localhost:$P prod.nope` | the table is not found |
| 8 | `$TXD explore thrift://localhost:$P` | the tree: `staging` → `pageviews` → `partitions` → `country=US` → `us.parquet` → a row group; `staging` → `events_orc` → a file → a stripe → a column's Row index. `q` quits. `prod.events_clicks`'s files are metadata only – the fixture commits files it never writes – so a file of it says the storage does not have it, as it should |
| 9 | `$TXD ls thrift://localhost:9999` | `cannot reach the catalog: thrift://localhost:9999` |

Once, for both: the catalogs file of this directory.

| # | Command | Expected |
|---|---|---|
| 10 | `export TXD_CONFIG=$PWD/dev/hive-metastore/catalogs.yaml` | – |
| 11 | `$TXD ls` | as check 1 – the file's default is `hms4` |
| 12 | `$TXD ls -c hms3 prod` | as check 3: `hms3` lists every table |
| 13 | `unset TXD_CONFIG` | `txd` reads `~/.config/txd/catalogs.yaml` again |

## Tear it down

```bash
docker rm -f txd-hms4 txd-hms3
```

The images stay in Docker until `docker rmi apache/hive:4.1.0 ilum/hive:3.1.3` (or
`apache/hive:3.1.3`); the tables stay
in `/tmp/txd-hms` until you delete it (`rm -rf /tmp/txd-hms`). With Colima, `colima stop` stops the
VM.
