# Using txd

- [Trying it: `txd demo`](#trying-it-txd-demo)
- [Pointing it at a catalog](#pointing-it-at-a-catalog)
- [The catalogs file](#the-catalogs-file)
- [Credentials](#credentials)
- [explore](#explore)
- [Other commands](#other-commands)
- [When something goes wrong](#when-something-goes-wrong)
- [Limits](#limits)

## Trying it: `txd demo`

```bash
txd demo                     # made the first time, opened every time
txd demo --at ~/txd-demo     # kept somewhere else
txd explore -c demo          # every command takes -c demo
```

One table, `lake.pageviews`: three months of web events, up to yesterday, in about 3 000 real
Parquet files, each commit dated as a stream would have made it – a partition spec changed on day 30, a column added, position and equality deletes, a compaction,
tags, statistics and orphan files. Made on this machine the first time, in under a minute and
about 43 MB, under `~/.cache/txd/demo` (or `$XDG_CACHE_HOME/txd/demo`). It is made, not downloaded,
because an Iceberg table names its files by absolute paths.

A directory that holds anything else is left alone. `-c demo` is the demo unless the catalogs file
has a catalog of that name.

## Pointing it at a catalog

A **location** on the command line, or a **name** from the [catalogs file](#the-catalogs-file):

```bash
txd explore /tmp/wh                                            # a warehouse directory (Hadoop layout)
txd explore http://localhost:8181/catalog --warehouse demo     # a REST catalog: Lakekeeper, Polaris, …
txd explore thrift://metastore:9083                            # a Hive Metastore
txd explore s3://lake/warehouse/events/clicks                  # one table, by its directory
txd explore /tmp/wh/staging/raw/metadata/v3.metadata.json      # one table, at exactly that version
txd explore -c lake                                            # a catalog of the catalogs file
txd explore                                                    # the catalogs file's default
```

- **A table by path** needs no catalog. Its current metadata file is the one named, else what
  `version-hint.text` names, else the highest number. S3 is read with [your own keys](#to-the-files);
  an S3-compatible store needs `-p s3.endpoint=… -p s3.path-style-access=true`.
- **A Hive Metastore**, Hive 2.x to 4.x: its databases are namespaces, and its Iceberg tables are
  listed (`-p list-all-tables=true` for every table). Files are read with your own keys. No
  Kerberos yet.

| Flag | |
|---|---|
| `-c`, `--catalog <name>` | a catalog of the catalogs file |
| `--warehouse <name>` | a REST catalog's warehouse |
| `--type <name>` | `path`, `hadoop`, `rest` or `hive`, when the location does not say |
| `-p`, `--property <key=value>` | any client property; repeatable, wins over the file |

With `-c`, the first positional argument is what comes after the catalog:
`txd ls -c lake prod.events`.

## The catalogs file

`~/.config/txd/catalogs.yaml` (or under `$XDG_CONFIG_HOME`, or where `TXD_CONFIG` points). Each
catalog is the properties its client takes, under Iceberg's names – as Spark or PyIceberg has
them:

```yaml
default: lakekeeper

catalogs:
  lakekeeper:
    uri: http://localhost:8181/catalog
    warehouse: demo
    credential: ${env:LAKEKEEPER_CREDENTIAL}   # client_id:client_secret
    oauth2-server-uri: http://localhost:30080/realms/iceberg/protocol/openid-connect/token
    scope: lakekeeper

  local:
    warehouse: /tmp/wh

  hms:
    uri: thrift://metastore-1:9083,thrift://metastore-2:9083
    client.region: eu-west-1
```

Secrets are references, read only for the catalog used: `${env:NAME}` or `${file:path}`. Every
problem in the file is reported at once, with its line.

## Credentials

The catalog and the object store each ask on their own.

### Into the catalog

| `rest.auth.type` | Properties |
|---|---|
| `none` | – |
| `basic` | `rest.auth.basic.username`, `rest.auth.basic.password` |
| `oauth2`, a token | `token` – never renewed |
| `oauth2`, client credentials | `credential`, `oauth2-server-uri`, `scope` – renewed before it expires |
| `sigv4` | `rest.signing-name`, `rest.signing-region`; AWS keys [as for the files](#to-the-files) |

A `credential` or a `token` alone means `oauth2`. Examples:

```yaml
catalogs:
  unity:                                # a personal access token
    uri: https://<workspace-url>/api/2.1/unity-catalog/iceberg-rest
    warehouse: <unity-catalog-name>
    token: ${env:DATABRICKS_TOKEN}

  polaris:                              # client credentials, Polaris's token endpoint
    uri: https://polaris.example.com/api/catalog
    warehouse: analytics
    credential: ${file:~/.config/txd/polaris-credential}
    oauth2-server-uri: https://polaris.example.com/api/catalog/v1/oauth/tokens
    scope: PRINCIPAL_ROLE:ALL

  glue:                                 # Glue's REST endpoint, signed with your AWS keys
    uri: https://glue.eu-west-1.amazonaws.com/iceberg
    warehouse: "123456789012"
    rest.auth.type: sigv4
    rest.signing-name: glue
    rest.signing-region: eu-west-1
    access: client-keys

  s3tables:                             # S3 Tables, a table bucket as warehouse
    uri: https://s3tables.eu-west-1.amazonaws.com/iceberg
    warehouse: arn:aws:s3tables:eu-west-1:123456789012:bucket/analytics
    rest.auth.type: sigv4
    rest.signing-name: s3tables
    rest.signing-region: eu-west-1
    access: client-keys
```

Tested against Lakekeeper.

### To the files

**Keys from the catalog** are the default (`access: vended-credentials`): short-lived, for one
table, renewed where the catalog says how. Where they expire, `r` on the table loads it again.

**Your own keys** – for a table by path, a Hive Metastore, or `access: client-keys` – are looked
for in this order: `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`; then the AWS
SDK's default chain – the environment, a profile of `~/.aws` (`AWS_PROFILE`), including one
signed in to with `aws sso login` or `aws login`, or the machine's role. The region is
`AWS_REGION`, the profile's, or `client.region`.

```bash
AWS_PROFILE=analytics txd explore s3://lake/warehouse/events/clicks
```

Not yet: remote signing.

## explore

A tree on the left, the selected node on the right, in tabs.

![A partition of lake.pageviews – a day, then a country – its 12 small files and the position delete file that applies to three of them](images/partition.png)

| Under a table | What it shows |
|---|---|
| `health` | every check against what the table declares, in seven tabs ([diagnostics](diagnostics.md#health)) |
| the table | format version, location, partitioning, sort order, refs, totals; schema and properties |
| `metadata` | earlier `metadata.json` files, schemas with what changed, specs, sort orders, statistics files |
| `snapshots` | every snapshot: its summary, the files it added and removed, its manifests |
| `manifests` | the current manifests, their partition summaries and entries |
| `partitions` | a field at a time – a day, then its countries – each with files, records, bytes and deletes; under each spec once files are under two; which delete applies to which file |
| a data file | its manifest record and metrics, its deletes, its footer; **Check** – the table's record against the footer: counts the same or not, bounds the same, wider (a string cut short) or narrower |
| below a Parquet file | row groups, column chunks – codec, encodings, statistics, dictionary, bloom filter – and pages from the page index |
| below an ORC file | stripes, columns, streams, the row index |
| `storage` | orphan files by directory and age, and files named but missing |
| `refs` | branches and tags |

![One column chunk of one row group: codec, encodings, statistics and indexes](images/column-chunk.png)

| In the tree | Does |
|---|---|
| ↑ ↓ `j` `k`, Home, End | move |
| → `l` Enter | open |
| ← `h` | close, or go to the parent |
| Tab | to the panel |
| `[`, `]` | previous and next tab |
| Page Up, Page Down | scroll the panel |
| `/` and text, `n`, `N` | find a row by name, the next, the previous |
| `r` | load the table again, and go back to where you were; above a table, read the listing again |
| `q`, Ctrl-C | quit |

| In the panel | Does |
|---|---|
| ↑ ↓ `j` `k`, Page Up, Page Down, Home, End | scroll |
| ← → `h` `l`, `[` `]` | previous and next tab |
| Tab, Esc | back to the tree |
| `r`, `q` | as in the tree |

The letters work in a Cyrillic layout too: `й` quits, `к` reloads.

Bounds are spelled one way wherever they are shown, the table's and a file's alike: bytes in hex,
a time to the second, a timestamp with a zone in UTC ending `Z`, a decimal plain.

## Other commands

`txd demo` and `txd explore` are the tool. Four more print what `explore` shows, for a quick look –
`ls`, `describe`, `snapshots`, `refs` – and may change:

```bash
txd ls -c lake                        # namespaces and tables at the top
txd ls -c lake prod.events            # one level inside a namespace
txd describe -c lake prod.events.clicks
txd snapshots -c lake prod.events.clicks -n 5
txd refs /tmp/wh/staging/pageviews
```

`-n` keeps that many rows (10 by default, `0` for all). `txd <command> --help`, or `-h`, lists the flags.

## When something goes wrong

What went wrong, and what to do about it; the exit code is 2. In `explore` it shows in the panel
of the node that hit it.

| It says | It means |
|---|---|
| `access denied by <catalog>` | the catalog refused the credentials |
| `access denied by <token endpoint>` | the identity provider refused the client |
| `invalid_scope` | set `scope`: without it, Iceberg asks for `catalog` |
| `access denied by storage` | the store refused the keys; expired ones: `r` on the table |
| `no AWS credentials` | none found; for a profile you sign in to, the message says which command starts a session |
| `cannot reach the catalog`, `cannot reach the identity provider` | no answer from that address |
| `no catalog given` | no location, and no catalogs file with a default |
| `cannot use <file or catalog>` | the catalogs file or a catalog's properties are wrong; every problem is listed |
| `the table names a file storage does not have` | a file deleted outside the table format, or a table copied without its data |

## Limits

- **Read-only**: safe to point at production.
- **Apache Iceberg**, with Parquet or ORC data files.
- **Catalogs**: Iceberg REST, Hive Metastore, a Hadoop-layout directory, a table by path.
  **Storage**: local, S3 and S3-compatible stores.
- **macOS and Linux**, each archive with its own Java. No Windows.
