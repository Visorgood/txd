# CLI

Command reference for `v0.1`. Output samples show shape, not final formatting.

**Status, 2026-12-11:** `ls`, `describe`, `snapshots` and `refs` are built, and no other command
is planned for now — the reads below are walked in `explore` instead ([architecture.md](architecture.md),
decision 11, and [tui.md](tui.md)). The rest of this page is the original plan, kept for when a
script needs one of them.

## Quick start

```bash
txd ls                             # what namespaces exist
txd ls prod.events                 # what is in one
txd describe prod.events.clicks    # schema, spec, sort order, size
txd diagnose prod.events.clicks    # what is wrong with it
```

## Commands

Commands are named after the Iceberg metadata table or procedure they correspond to, so anything
with a `=` below can also be reached with SQL.

```
catalogs                          configured catalogs
ls [<namespace>]                  one level: namespaces, tables, views  R1

describe   <table>                schema, spec, sort order, size        R2 R3
properties <table>                table properties                      R2

snapshots  <table>                = tbl.snapshots                       R4
history    <table>                = tbl.history                         R4
refs       <table>                = tbl.refs                            R5
manifests  <table>                = tbl.manifests                       R3
files      <table>                = tbl.files                           R6
partitions <table>                = tbl.partitions                      R7
metadata_log_entries <table>      = tbl.metadata_log_entries            R3

commits    <table>                write pattern over the last N days    R10
diagnose   <table>                conformance checks                    R9
```

`commits` and `diagnose` are the only two that compute something Iceberg does not store.

`snake_case` is canonical; `kebab-case` works too.

## Addressing a table

```bash
txd snapshots prod.events.clicks                    # via catalog
txd snapshots s3://lake/events/metadata/v42.json    # direct, no catalog   R13
```

An argument containing `/` is a metadata file path; otherwise it is a table identifier.

The catalog is named in one of two ways: by its name in the catalogs file, with `-c` — or by
none, for the file's default — or by its location, as the first argument, whose scheme says
which kind it is:

```bash
txd explore                                                        # the catalogs file's default
txd ls -c lake prod.events                                         # a catalog of the file, by name
txd ls /tmp/wh prod.events                                         # Hadoop: a directory
txd ls http://localhost:8181/catalog --warehouse demo prod.events  # REST: a URI
```

Both a location and `-c` is an error. With `-c`, the first positional argument is what comes
after the catalog — a namespace, a table — and a table of the default catalog needs `-c` too:
without it, the first argument is a location.

**A table by path, no catalog** (`R13`, built). The location is one table's directory or one of
its metadata files, local or in S3, and the table name is left out:

```bash
txd describe /tmp/wh/staging/pageviews                     # the current version
txd snapshots /tmp/wh/staging/raw/metadata/v3.metadata.json  # exactly that version
txd explore s3://lake/warehouse/events/clicks              # the client's own AWS keys
txd explore s3://minio-bucket/clicks -p s3.endpoint=http://localhost:9000 \
  -p s3.path-style-access=true -p client.region=us-east-1
```

Without a metadata file named, the current one is what `version-hint.text` names, or else the one
with the highest number. The table is read-only: nothing can commit to it. S3 is reached with the
AWS SDK's default chain — `AWS_PROFILE`, `AWS_ACCESS_KEY_ID`, `~/.aws` — or with keys passed as
`-p s3.access-key-id=… -p s3.secret-access-key=…`. A local directory where no format finds a
table is taken as a warehouse instead; `--type path` insists on a table:

```
$ txd describe /tmp/wh/staging
error: name a table: /tmp/wh/staging is a catalog, not one table
       list what is there: txd ls /tmp/wh/staging
$ txd describe /tmp/wh/staging --type path
error: no table at /tmp/wh/staging
       no iceberg metadata there: name a table's directory, or a metadata file in it
```

A REST catalog serves several warehouses and needs `--warehouse` to pick one; a directory *is*
its warehouse, and the flag is ignored there.

`--type` names the connector when the location does not tell — `path`, `hadoop` or `rest` in this build —
and `-p key=value`, repeatable, passes any other property to it: the catalog's own settings, or,
for one run, credentials — which belong in the catalogs file, where they are references. A type
this build lacks is an error that lists the ones it has.

```bash
txd ls http://localhost:8181/catalog --warehouse demo -p token=…  # a property for the client
txd ls /tmp/wh --type glue                                         # error: no catalog type glue in this build
```

## The catalogs file

`~/.config/txd/catalogs.yaml` — `$XDG_CONFIG_HOME/txd/catalogs.yaml` when that is set, or the file
`TXD_CONFIG` names. Each catalog is the properties its client takes, under Iceberg's own names, as
a Spark or PyIceberg configuration has them:

```yaml
default: lakekeeper

catalogs:
  lakekeeper:                           # Lakekeeper behind Keycloak, keys vended per table
    uri: http://localhost:8181/catalog
    warehouse: demo
    credential: ${env:LAKEKEEPER_CREDENTIAL}   # client_id:client_secret
    oauth2-server-uri: http://localhost:30080/realms/iceberg/protocol/openid-connect/token
    scope: lakekeeper

  glue:                                 # Glue's REST endpoint, signed, with your own AWS keys
    uri: https://glue.eu-west-1.amazonaws.com/iceberg
    warehouse: "123456789012"
    rest.auth.type: sigv4
    rest:                               # a nested map is joined: rest.signing-name, …
      signing-name: glue
      signing-region: eu-west-1
    access: client-keys

  local:
    warehouse: /tmp/wh
```

- **Secrets** are references, read only for the catalog a command uses: `${env:NAME}` from the
  environment, `${file:path}` from a file (its trailing line break dropped, `~/` for home). A
  reference that cannot be read is named in the error; its value never is.
- **Authentication** is Iceberg's `rest.auth.type` — `none`, `basic` (`rest.auth.basic.username`,
  `.password`), `oauth2` (a `token`, or a `credential` exchanged at `oauth2-server-uri`) or `sigv4`
  (`rest.signing-name`, `rest.signing-region`; keys from the AWS default chain or
  `rest.access-key-id` and `rest.secret-access-key`). Left out, a `credential` or a `token` means
  `oauth2`, and nothing means `none`, as in Iceberg. Client credentials renew their token by
  asking again, not by token exchange, which Keycloak refuses unless told to allow it;
  `token-exchange-enabled: true` restores Iceberg's default.
- **`access`**, the one key that is txd's own: `vended-credentials` (the default) asks the catalog
  for keys with each table, renewed before they expire where the catalog says how; `client-keys`
  asks for nothing, and the files are read with your own AWS identity. Remote signing is not
  built yet.
- **Everything is checked before it is used**: every problem in the file is reported at once, with
  its line, and a property a strategy cannot do without is named before a request is sent.

`--warehouse`, `--type` and `-p` are laid over a named catalog for one run: `-p scope=other` wins
over the file.

## Options

| Option | |
|---|---|
| `--catalog <name>` | which configured catalog; otherwise the default |
| `--warehouse <name>` | which warehouse of a REST catalog; required there |
| `--type <name>` | which connector, when the location does not say |
| `-p`, `--property <key=value>` | a property for the catalog's client; repeatable |
| `--snapshot <id>` · `--ref <name>` · `--as-of <ts>` | what to read at; `main` by default |
| `--depth metadata\|manifest-lists\|manifests\|data` | how deep to read |
| `--format human\|json\|ndjson` | `human` by default |
| `--limit <n>` · `-n` · `--no-color` | default 10; `0` for all |

Every command prints the snapshot id it read, so a result can be reproduced.

`--limit` trims the output, not the work: the rows are fetched and then cut, and a note says how
many were left out. Bounding the work itself needs the catalog to paginate. `HadoopCatalog`
cannot; the REST spec can, but Iceberg's Java client follows every page to the end before
`listTables` returns, so bounding it would mean calling the REST API below the `Catalog`
interface.

## Output

### `ls`

One level at a time, like `ls` itself — no recursion. Names are printed in full so that any row
can be pasted straight into another command, and so that a truncated listing stays unambiguous.

```
$ txd ls prod
prod.events   namespace
prod.staging  namespace

$ txd ls prod.events
prod.events.archive          namespace
prod.events.clicks           table
prod.events.impressions      table
prod.events.clicks_daily     view

$ txd ls prod.events -n 2
prod.events.archive   namespace
prod.events.clicks    table
showing 2 of 4 — raise --limit to see the rest
```

Namespaces sort above tables, then alphabetically. The order is ours, not the catalog's: a
filesystem catalog returns directory order, which would change which rows `--limit` keeps
between runs.

### `describe`

`describe`, `snapshots` and `refs` print the panels `explore` shows — for the table, and for its
`snapshots` and `refs` nodes: the title, then the sections of every tab in turn
([architecture.md](architecture.md), decision 7). A format's panels are written once, and a table
whose format has no `snapshots` says so and points at `describe`.

```
$ txd describe prod.events.clicks
prod.events.clicks

TABLE
  format version  2
  location        s3://lake/warehouse/events/clicks
  uuid            4b7c2a10-8f3e-4d2b-9a61-0c5e7d3f1a22
  last updated    2026-09-06 08:14:22Z
  partitioned by  day(event_ts), identity(country)
  sorted by       event_ts asc, user_id asc
  snapshots       1 204
  refs            main, backfill, weekly-2026-08

CURRENT SNAPSHOT  8231847263847
  committed         2026-09-06 08:14:22Z
  operation         overwrite
  data files        4 812
  delete files      127
  records           1 204 882 113
  position deletes  4 120
  equality deletes  17
  total size        38.4 GiB

SCHEMA  schema-id 3, identifier event_id
  ID  NAME      TYPE         NULLABILITY  DOC
   1  event_id  string       required
   2  user_id   long         required
   3  event_ts  timestamptz  required
   7  country   string       optional

PARTITION SPEC  spec-id 1
  FIELD ID  NAME          TRANSFORM  SOURCE
      1000  event_ts_day  day        event_ts
      1001  country       identity   country

SORT ORDER  order-id 2
  TERM      DIRECTION  NULLS
  event_ts  asc        nulls last
  user_id   asc        nulls last

PROPERTIES
  KEY                                 VALUE
  gc.enabled                          true
  history.expire.max-snapshot-age-ms  604800000
  write.format.default                parquet
  write.target-file-size-bytes        536870912
```

`--section schema` narrows it to one block; `--depth` will add what deeper reads find — manifests
and their sizes — as a section of its own.

Under merge-on-read, `records` still counts the rows a delete removed: Iceberg's `total-records`
sums the data files, and the removed rows are counted again in `total-position-deletes`. The
snapshot block therefore shows `position deletes` and `equality deletes` right under `records`,
and never subtracts them — in a v2 table two position-delete files may delete the same row. For a
v3 table the `TABLE` block adds `next-row-id`, the counter row lineage numbers new rows from.

### `snapshots`

```
$ txd snapshots prod.events.clicks --limit 3
prod.events.clicks · snapshots

SNAPSHOTS  1204, newest first
  SNAPSHOT ID    PARENT         COMMITTED             OPERATION  REFS  SEQ  DATA FILES     RECORDS  DELETE FILES  DELETES             ENGINE
  8231847263847  8231847263801  2026-09-06 08:14:22Z  overwrite  main  412         +12  +1 204 882  +3 dv, +1 eq  +4 120 pos, +17 eq  spark 4.1.3
  8231847263801  8231847263755  2026-09-06 07:14:19Z  delete           411           —           —  +5 dv         +9 310 pos          spark 4.1.3
  8231847263755  8231847263702  2026-09-06 06:14:20Z  append           410         +11  +1 198 043  —             —                   spark 4.1.3
showing 3 of 1204 — raise --limit to see the rest
```

Every count is the commit's own delta from its summary, not a running total. Deletes are split
by kind and never summed: `pos` counts deleted rows, `eq` counts delete predicates, each of which
may match any number of rows. In `DELETE FILES`, `dv` is a v3 deletion vector and `pos` a
position-delete file; the rows a deletion vector removes are counted under `pos` in `DELETES`,
as Iceberg's own summary counts them.

### `refs`

```
$ txd refs prod.events.clicks
prod.events.clicks · refs

REFS
  NAME            TYPE    SNAPSHOT ID    MIN SNAPSHOTS  MAX SNAPSHOT AGE  MAX REF AGE
  main            branch  8231847263847              —                 —            —
  backfill        branch  8231847001122              5               30d          90d
  weekly-2026-08  tag     8230118273641              —                 —         365d
```

### `files`

Summarised by default; `--list` prints rows.

```
$ txd files prod.events.clicks

prod.events.clicks @ snapshot 8231847263847   depth manifests

DATA FILES  4,812 · 38.4 GB
  size      min 12 KB · p50 3.1 MB · p95 41 MB · max 512 MB
  target    512 MB   ← write.target-file-size-bytes
  under read.split.open-file-cost (4 MB)   2,904 files   60%
  format    parquet 4,812

DELETE FILES  127 · 1.2 GB
  position 119 · equality 8 · deletion vectors 0
```

### `partitions`

```
$ txd partitions prod.events.clicks --top 3

PARTITION                              FILES     RECORDS      SIZE  DELETES  AVG FILE
event_ts_day=2026-09-06/country=US       412  41,204,882    3.2 GB       12    7.9 MB
event_ts_day=2026-09-06/country=DE        88   6,102,441    486 MB        0    5.5 MB
event_ts_day=2026-09-05/country=US       401  40,882,004    3.1 GB        9    7.9 MB

grouped by spec 1 · 1,842 partitions
12 further partitions under spec 0, written before the spec changed
```

### `commits`

```
$ txd commits prod.events.clicks --last 14d

prod.events.clicks · 14 days · 336 commits · depth metadata

PER DAY     2026-09-06  ████████████████████████  24
            2026-09-05  ████████████████████████  24
            2026-09-04  ██████████████████        18
            …

OPERATION   append 312 (93%) · overwrite 22 (7%) · delete 2
ENGINE      spark-3.5 334 · trino-441 2
PER COMMIT  +11 files · +1.2M rows · +142 MB          (p50)
HOUR        68% of commits land 06:00–09:00 UTC
```

### `diagnose`

```
$ txd diagnose prod.events.clicks

prod.events.clicks @ snapshot 8231847263847   depth manifests

high    write.target-file-size-bytes
        p50 3.1 MB against target 512 MB · 2,904 of 4,812 files under
        read.split.open-file-cost
        threshold  536870912         ← table-property
        impact     38.2 GB below target · 2,904 excess file opens
        remedy     txd rewrite_data_files prod.events.clicks
        verify     SELECT file_path, file_size_in_bytes
                     FROM prod.events.clicks.files WHERE content = 0

medium  history.expire.max-snapshot-age-ms   ref main
        1,204 snapshots, oldest 412 d
        threshold  604800000 (7 d)   ← table-property
        impact     210 GB retained beyond declared retention
        remedy     txd expire_snapshots prod.events.clicks
        verify     SELECT * FROM prod.events.clicks.snapshots

ok      commit.manifest.min-count-to-merge    41 manifests, threshold 100
ok      default-sort-order-id                 all files at sort order 2
n/a     write.delete.target-file-size-bytes   no delete files at this snapshot

2 findings · 1 high · 1 medium · exit 1
```

Design in [diagnostics.md](diagnostics.md).

## Machine-readable output

`--format json` emits one document, `--format ndjson` one object per line. Both carry
`schema_version` and the snapshot read, so a downstream job can confirm the table has not moved.

```json
{"schema_version":1,"table":"prod.events.clicks","snapshot_id":8231847263847,
 "depth":"manifests","findings":[
   {"property":"write.target-file-size-bytes","severity":"high",
    "threshold":{"value":536870912,"source":"table-property"},
    "measurement":{"p50_bytes":3250585,"file_count":4812,"under_open_file_cost":2904},
    "impact":{"bytes_below_target":41018654720,"excess_file_opens":2904},
    "remedy":{"command":"rewrite_data_files"}}]}
```

Exit codes: `0` clean · `1` findings at or above the gate · `2` the tool failed.

Human output may change between releases. JSON is versioned.

## Later

```
properties set / unset <table>                W3
refs create / drop <table>                    W1
fast_forward <table> <from-ref> <to-ref>      W1
rollback_to_snapshot <table> <snapshot>       W2
expire_snapshots <table>                      W4
rewrite_manifests <table>                     W5
remove_orphan_files <table>                   W6
rewrite_data_files <table>                    W7
rewrite_position_delete_files <table>         W8
diff <table> --from <snap> --to <snap>        R12
```
