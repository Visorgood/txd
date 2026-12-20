# Using txd

What works today, and how to use it. For what is planned, see [roadmap.md](roadmap.md).

- [Pointing it at a catalog](#pointing-it-at-a-catalog)
- [The catalogs file](#the-catalogs-file)
- [Credentials](#credentials)
- [explore](#explore)
- [Commands](#commands)
- [When something goes wrong](#when-something-goes-wrong)
- [Limits](#limits)

## Pointing it at a catalog

Every command takes a catalog in one of two ways: a **location** typed on the command line, or a
**name** from the [catalogs file](#the-catalogs-file).

```bash
txd explore /tmp/wh                                            # a warehouse directory (Hadoop layout)
txd explore http://localhost:8181/catalog --warehouse demo     # a REST catalog: Lakekeeper, Polaris, …
txd explore thrift://metastore:9083                            # a Hive Metastore
txd explore s3://lake/warehouse/events/clicks                  # one table, by its directory
txd explore /tmp/wh/staging/raw/metadata/v3.metadata.json      # one table, at exactly that version
txd explore -c lake                                            # a catalog of the catalogs file
txd explore                                                    # the catalogs file's default
```

**A table by path** needs no catalog at all: its directory or one of its metadata files, local or
in S3. Without a metadata file named, the current one is what `version-hint.text` names, or else
the one with the highest number. Nothing can commit to a table opened this way. S3 is reached with
[your own keys](#to-the-files); an S3-compatible store needs its endpoint:

```bash
txd explore s3://minio-bucket/clicks -p s3.endpoint=http://localhost:9000 \
  -p s3.path-style-access=true -p client.region=us-east-1
```

A local directory where no table format finds a table is taken as a warehouse instead;
`--type path` insists on one table, and says so when there is none.

**A Hive Metastore** is a `thrift://` address; several, comma-separated, are tried in order. Its
databases are the namespaces, one level deep, and its Iceberg tables are listed, as Iceberg's own
catalog for Hive lists them; `-p list-all-tables=true` lists every table, and opening one of
another format says which formats this build reads. A table is read from where the metastore says
its current metadata is, with [your own keys](#to-the-files): a metastore vends none. Any
metastore from Hive 2.x to 4.x; one that asks for Kerberos is not reachable yet. Hive 4's
metastore also serves Iceberg REST, as do catalogs that front one – Polaris federates to a
metastore – and txd reads those as any REST catalog.

```bash
txd ls thrift://metastore:9083 analytics                       # the Iceberg tables of a database
txd ls thrift://metastore:9083 analytics -p list-all-tables=true   # and every other table
txd describe thrift://metastore:9083 analytics.events
```

**Flags:**

| Flag | |
|---|---|
| `-c`, `--catalog <name>` | a catalog of the catalogs file; without a location or `-c`, its default |
| `--warehouse <name>` | which warehouse of a REST catalog; required there, ignored for a path |
| `--type <name>` | which kind of catalog, when the location does not say: `path`, `hadoop`, `rest`, `hive` |
| `-p`, `--property <key=value>` | any property for the catalog's client; repeatable, and wins over everything else |
| `--version` | the version |

A location and `-c` together is an error. With `-c`, the first positional argument is what comes
after the catalog: `txd ls -c lake prod.events`.

## The catalogs file

`~/.config/txd/catalogs.yaml` – under `$XDG_CONFIG_HOME` when that is set, or wherever
`TXD_CONFIG` points. Each catalog is the properties its client takes, under Iceberg's own names,
as a Spark or PyIceberg configuration already has them – copied, not translated:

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

  hms:                                  # a Hive Metastore, its files in S3 with your own keys
    uri: thrift://metastore-1:9083,thrift://metastore-2:9083
    client.region: eu-west-1
```

- **Secrets are references**, read only for the catalog a command uses: `${env:NAME}` from the
  environment, `${file:path}` from a file (its trailing line break dropped; `~/` is home). A
  reference that cannot be read is named in the error; its value never is.
- **Credentials**, into the catalog and to the files, are in [Credentials](#credentials): every
  kind, with an example of each. `access`, the one key that is txd's own, is there too.
- **Everything is checked before it is used.** Every problem in the file is reported at once, with
  its line, and a property an authentication type cannot do without is named before a request is
  sent.

`--warehouse`, `--type` and `-p` are laid over a named catalog for one run.

## Credentials

Two things can ask who you are, and each is set on its own: **the catalog**, before it answers at
all, and **the object store**, before it hands over a table's files. A table by path has no
catalog, so only the store asks. In the catalogs file a secret is best a reference, `${env:NAME}`
or `${file:path}`, rather than the value itself.

### Into the catalog

The kind is Iceberg's `rest.auth.type`:

| Type | Properties |
|---|---|
| `none` | – |
| `basic` | `rest.auth.basic.username`, `rest.auth.basic.password` |
| `oauth2`, a token | `token` – sent as is, never renewed |
| `oauth2`, client credentials | `credential` (`client_id:client_secret`), `oauth2-server-uri`, `scope` – the token is renewed before it expires |
| `sigv4` | `rest.signing-name` (`glue`, `s3tables`), `rest.signing-region`; AWS keys found [as for the files](#to-the-files), or `rest.access-key-id`, `rest.secret-access-key`, `rest.session-token` |

Left out, a `credential` or a `token` means `oauth2` and nothing means `none`, as in Iceberg;
`rest.sigv4-enabled: true`, as AWS's own examples have it, means `sigv4`. Client credentials renew
their token by asking again rather than by token exchange, which Keycloak refuses unless told to
allow it; `token-exchange-enabled: true` restores Iceberg's way.

One of each:

```yaml
catalogs:
  local:                                # none: a Lakekeeper of your own that lets anyone in
    uri: http://localhost:8181/catalog
    warehouse: demo

  proxied:                              # basic: a user name and a password with every request
    uri: https://iceberg.example.com/catalog
    warehouse: main
    rest.auth.type: basic
    rest.auth.basic.username: reader
    rest.auth.basic.password: ${env:CATALOG_PASSWORD}

  unity:                                # a token: Unity Catalog, a personal access token
    uri: https://<workspace-url>/api/2.1/unity-catalog/iceberg-rest
    warehouse: <unity-catalog-name>
    token: ${env:DATABRICKS_TOKEN}

  lakekeeper:                           # client credentials: Lakekeeper behind Keycloak
    uri: https://lakekeeper.example.com/catalog
    warehouse: lake
    credential: ${env:LAKEKEEPER_CREDENTIAL}
    oauth2-server-uri: https://keycloak.example.com/realms/iceberg/protocol/openid-connect/token
    scope: lakekeeper

  polaris:                              # client credentials: Polaris, its own token endpoint
    uri: https://polaris.example.com/api/catalog
    warehouse: analytics
    credential: ${file:~/.config/txd/polaris-credential}
    oauth2-server-uri: https://polaris.example.com/api/catalog/v1/oauth/tokens
    scope: PRINCIPAL_ROLE:ALL

  glue:                                 # sigv4: Glue, which vends no keys without Lake Formation
    uri: https://glue.eu-west-1.amazonaws.com/iceberg
    warehouse: "123456789012"
    rest.auth.type: sigv4
    rest.signing-name: glue
    rest.signing-region: eu-west-1
    access: client-keys

  s3tables:                             # sigv4: S3 Tables' endpoint, a table bucket as warehouse
    uri: https://s3tables.eu-west-1.amazonaws.com/iceberg
    warehouse: arn:aws:s3tables:eu-west-1:123456789012:bucket/analytics
    rest.auth.type: sigv4
    rest.signing-name: s3tables
    rest.signing-region: eu-west-1
    access: client-keys
```

### To the files

**Keys from the catalog** are the default, `access: vended-credentials`, and need nothing set.
With each table it loads, txd asks the catalog for keys to the table's files: short-lived, and
good for that table only. Where the catalog says how to renew them – Lakekeeper since 0.11 and
Polaris do – they are renewed before they expire; where it does not, they expire under the
session, and `r` on the table in `explore` loads it again with new ones. A catalog that vends
nothing needs your own keys instead.

**Your own keys** are for a table by path, a Hive Metastore's tables, and a catalog with
`access: client-keys`. They are looked for in this order:

1. **The properties**: `s3.access-key-id`, `s3.secret-access-key`, and `s3.session-token` for
   temporary keys – as references in the catalogs file, or with `-p` for one run.
2. **The AWS SDK's default chain**: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and
   `AWS_SESSION_TOKEN` in the environment; a profile of `~/.aws` – `default`, or the one
   `AWS_PROFILE` names – with keys of its own or one you sign in to, IAM Identity Center's
   (`aws sso login`) or the console's (`aws login`); or the role of the machine txd runs on – an
   EC2 instance's, an ECS task's, an EKS pod's.

The region is `AWS_REGION`, the profile's, or `client.region`. A store that speaks S3 but is not
AWS – MinIO, R2, Ceph – also needs `s3.endpoint`, and most need `s3.path-style-access: true`.

```bash
AWS_PROFILE=analytics txd explore s3://lake/warehouse/events/clicks   # a profile in ~/.aws
txd describe s3://lake/warehouse/events/clicks                        # keys from the environment
```

```yaml
catalogs:
  on-minio:                             # a REST catalog that vends nothing, its files in MinIO
    uri: https://iceberg.example.com/catalog
    warehouse: main
    access: client-keys
    s3.endpoint: http://localhost:9000
    s3.path-style-access: true
    client.region: us-east-1
    s3.access-key-id: ${env:MINIO_ACCESS_KEY}
    s3.secret-access-key: ${env:MINIO_SECRET_KEY}
```

A catalog that vends unasked – Lakekeeper does – still sends its keys with `client-keys`, and
Iceberg reads with those first. A secret typed on the command line, with `-p` or `export`, stays in
the shell's history; one behind a `${file:…}` reference does not.

A profile you sign in to needs a session: with none, or one that is over, txd says *no AWS
credentials* and which command starts one – `aws sso login` or `aws login`.

```bash
aws sso login --profile analytics
AWS_PROFILE=analytics txd explore s3://lake/warehouse/events/clicks
```

**Not yet:** remote signing – the catalog signing each request to the store.

## explore

`txd explore` opens a catalog as a tree on the left and a panel on the right. The tree goes from
the catalog down to a single page of a Parquet column chunk, or the row index of a column in an ORC
stripe; the panel shows whatever is selected, in tabs.

![A partition of lake.pageviews, its 240 small files and the delete file that applies to them](images/partition.png)

What is in the tree, under a table:

| Node | What it shows |
|---|---|
| the table | format version, location, current metadata file, partitioning, sort order, refs, the current snapshot's totals; schema, partitioning and properties in tabs |
| `health` | **Summary** – how much data, in how many partitions, how it is written; the write modes it declares for deletes, updates and merges; every check a line each, findings first and largest first, with the tab that tells more; each against what the table declares or Iceberg's default. **Metadata** – manifests, and what a merging commit would merge of them; `metadata.json`, column bounds and statistics. **Data** – data files against the target, and their sizes in five rows of bars from the 1st percentile to the 99th, or one bar when they are all alike. **Partitioning** – data files by spec, and data files and bytes per partition. **Sorting** – data files by sort order. **Deletes** – delete files by kind, the data files with deletes of their own against `delete-ratio-threshold`, and commits that wrote delete files where the table declares copy-on-write. **History** – snapshots past retention, the week's commits by writer. Each tab tells its checks in full: against what, what was found, in how many partitions, what fixes it. Every check is described in [health.md](health.md) |
| `metadata` | earlier `metadata.json` files; the moves of `main`, rollbacks told from commits; every schema with what changed from the one before; specs; sort orders; statistics files |
| `snapshots` | every snapshot: its summary, the files it added and removed, its manifests |
| `manifests` | the current manifests, each with its partition summaries and live entries |
| `partitions` | every partition under every spec, with files, records, bytes and deletes; a partition's data and delete files, which delete applies to which file |
| a data file | its manifest record and column metrics; the deletes that apply to it; its row groups and footer (Parquet) or stripes and tail (ORC); **Check** – the table's record and the footer side by side |
| a row group | its column chunks: codec, encodings, sizes, statistics, dictionary, bloom filter, the page index |
| a column chunk | its pages, from the page index, when the writer wrote one: rows, offset, size, nulls and bounds per page |
| an ORC stripe | its columns from the stripe's footer: encoding, dictionary size, streams, data and index bytes, statistics |
| a column in a stripe | its statistics, encoding and streams in the order they sit; **Row index** – rows, values, nulls and bounds per entry |
| `storage` | the location listed against everything the metadata names: orphans by directory and age, files too new to judge, files named but missing |
| `refs` | branches and tags with their retention |
| Puffin files | statistics files and v3 deletion vectors, open on their footer and blobs |

![A compaction snapshot: 900 small files replaced by 4](images/compaction.png)

![One column chunk of one row group: codec, encodings, statistics and indexes](images/column-chunk.png)

**Keys.** The arrows move in one pane at a time – the tree, or the panel; the pane they move in
has the bright frame, and the status line lists its keys.

| In the tree | Does |
|---|---|
| ↑ ↓ `j` `k`, Home, End | move |
| → `l` Enter | open; on an open node, step into its first child |
| ← `h` | close; on a closed node, go to the parent |
| Tab | the panel takes the arrows |
| `[`, `]` | previous and next tab of the panel |
| Page Up, Page Down | scroll the panel |
| `/` and text | find a row by name; Enter keeps it, Esc goes back; `n`, `N` for the next and previous |
| `r` | read again what the selected node reads; on a table, load it again as its catalog has it now |
| `q`, Esc, Ctrl-C | quit |

| In the panel | Does |
|---|---|
| ↑ ↓ `j` `k`, Page Up, Page Down, Home, End | scroll |
| ← → `h` `l`, `[` `]` | previous and next tab |
| Tab, Esc | back to the tree |
| `r` | read again, as in the tree |
| `q`, Ctrl-C | quit |

The letters act on the same keys in a Cyrillic layout too: `й` quits, `к` reloads.

**Big tables.** Moving is cheap: a node waits a moment before it reads, and one the selection
leaves in that time reads nothing, so holding ↓ through a thousand partitions reads none of them.
Partitions are summed in one planning pass that keeps no file; a partition's files are read when
it is selected, a file's metrics when it is. A table of a million files opens in a few seconds and
a few dozen MiB.

**Something to try it on.** The repository builds a warehouse of test tables, and `lake.pageviews`
in it: 20 000 real files over 90 days, a partition spec that changes on day 30, deletes, a
compaction, statistics files, tags and a few orphans. From a clone:

```bash
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Warehouse /tmp/wh"
sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.Lake /tmp/wh 20000"
txd explore /tmp/wh
```

`staging.events_orc` adds a table whose data file is ORC, as Iceberg writes it: six stripes, a row
index entry every 1 000 rows, and a struct that is null every seventh row.

```bash
sbt "app/Test/runMain io.github.visorgood.txd.app.OrcTable /tmp/wh"
```

## Commands

`ls`, `describe`, `snapshots` and `refs` print the panels `explore` shows, for a script or a quick
look:

```bash
txd ls -c lake                        # namespaces and tables at the top
txd ls -c lake prod.events            # one level inside a namespace
txd describe -c lake prod.events.clicks
txd snapshots -c lake prod.events.clicks -n 5
txd refs /tmp/wh/staging/pageviews    # a table by path needs no name
```

`-n`, `--limit` trims the output (10 by default, `0` for all) and says how many rows it left out.
`txd <command> --help` lists each command's flags.

## When something goes wrong

A failure is two lines or so: what went wrong, in the tool's terms, and what to do about it. The
exit code is 2.

```
$ txd describe -c local lake.nosuch
error: table not found: lake.nosuch
       list what is there: txd ls -c local lake
```

| It says | It means |
|---|---|
| `access denied by <catalog>` | the catalog refused the credentials (401 or 403) |
| `access denied by <token endpoint>` | the identity provider refused the client: a wrong secret, or a client it does not know |
| `cannot use catalog <name>` with `invalid_scope` | the identity provider does not grant the scope asked for: set `scope` – with none set, Iceberg asks for `catalog` |
| `access denied by storage` | the store refused the keys; if they *have expired*, `r` on the table in `explore` loads it again with new ones |
| `no AWS credentials` | no keys from the catalog, the properties or the AWS default chain; for a profile you sign in to, no session – the message says which command starts one ([your own keys](#to-the-files)) |
| `cannot use catalog <name>` with `no AWS credentials to sign its requests` | a SigV4 catalog – Glue, S3 Tables – and no AWS keys to sign with: the same chain as for the files, or its `rest.access-key-id` and `rest.secret-access-key` |
| `cannot reach the catalog` | no answer from the URI: a wrong address, or a server that is down |
| `cannot reach the identity provider` | no answer from `oauth2-server-uri` |
| `no catalog given` | no location on the command line, and no catalogs file to take a default from |
| `cannot use <file or catalog>` | the catalogs file, or a catalog's properties, are wrong – every problem is listed |
| `not a warehouse`, `no such warehouse` | a directory that is not there, or a warehouse name the REST catalog does not have |
| `the table names a file storage does not have` | a file deleted outside the table format, or a table copied without its data |

In `explore` the same failures show in the panel of the node that hit them, and the rest of the
tree goes on working.

## Limits

- **Read-only.** Nothing in txd writes to a table or deletes a file; it is safe to point at
  production.
- **Apache Iceberg** tables, with **Parquet** or **ORC** data files (Puffin for statistics and
  deletion vectors). Other formats are planned behind the same tree
  ([architecture.md](architecture.md)).
- **Catalogs:** Iceberg REST, Hive Metastore (Iceberg's tables in it) and a Hadoop-layout
  directory; any table by path. **Storage:** local and S3 or an S3-compatible store.
- **Not yet:** remote signing, a metastore that asks for Kerberos, HDFS, Hive's own tables,
  Google Cloud Storage and Azure, machine-readable output.
- **macOS and Linux**, each archive with its own Java 21 runtime, used whatever other Java is
  installed. No Windows.
