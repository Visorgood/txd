# Using txd

What works today, and how to use it. For what is planned, see [roadmap.md](roadmap.md).

- [Pointing it at a catalog](#pointing-it-at-a-catalog)
- [The catalogs file](#the-catalogs-file)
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
txd explore s3://lake/warehouse/events/clicks                  # one table, by its directory
txd explore /tmp/wh/staging/raw/metadata/v3.metadata.json      # one table, at exactly that version
txd explore -c lake                                            # a catalog of the catalogs file
txd explore                                                    # the catalogs file's default
```

**A table by path** needs no catalog at all: its directory or one of its metadata files, local or
in S3. Without a metadata file named, the current one is what `version-hint.text` names, or else
the one with the highest number. Nothing can commit to a table opened this way. S3 is reached with
the AWS SDK's default chain – `AWS_PROFILE`, `AWS_ACCESS_KEY_ID`, `~/.aws` – or with keys passed
as properties; an S3-compatible store needs its endpoint:

```bash
txd explore s3://minio-bucket/clicks -p s3.endpoint=http://localhost:9000 \
  -p s3.path-style-access=true -p client.region=us-east-1
```

A local directory where no table format finds a table is taken as a warehouse instead;
`--type path` insists on one table, and says so when there is none.

**Flags:**

| Flag | |
|---|---|
| `-c`, `--catalog <name>` | a catalog of the catalogs file; without a location or `-c`, its default |
| `--warehouse <name>` | which warehouse of a REST catalog; required there, ignored for a path |
| `--type <name>` | which kind of catalog, when the location does not say: `path`, `hadoop`, `rest` |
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
```

- **Secrets are references**, read only for the catalog a command uses: `${env:NAME}` from the
  environment, `${file:path}` from a file (its trailing line break dropped; `~/` is home). A
  reference that cannot be read is named in the error; its value never is.
- **Authentication** is Iceberg's `rest.auth.type`:

  | Type | Properties |
  |---|---|
  | `none` | – |
  | `basic` | `rest.auth.basic.username`, `rest.auth.basic.password` |
  | `oauth2`, a token | `token` – sent as is, never renewed |
  | `oauth2`, client credentials | `credential` (`client_id:client_secret`), `oauth2-server-uri`, `scope` – the token is renewed before it expires |
  | `sigv4` | `rest.signing-name` (`glue`, `s3tables`), `rest.signing-region`; keys from the AWS default chain, or `rest.access-key-id` and `rest.secret-access-key` |

  Left out, a `credential` or a `token` means `oauth2` and nothing means `none`, as in Iceberg.
  Client credentials renew their token by asking again rather than by token exchange, which
  Keycloak refuses unless told to allow it; `token-exchange-enabled: true` restores Iceberg's way.
- **`access`**, the one key that is txd's own, says how the table's files are reached:
  `vended-credentials` (the default) asks the catalog for keys with each table, renewed before they
  expire where the catalog says how; `client-keys` asks for nothing, and the files are read with
  your own AWS identity.
- **Everything is checked before it is used.** Every problem in the file is reported at once, with
  its line, and a property an authentication type cannot do without is named before a request is
  sent.

`--warehouse`, `--type` and `-p` are laid over a named catalog for one run.

## explore

`txd explore` opens a catalog as a tree on the left and a panel on the right. The tree goes from
the catalog down to a single page of a Parquet column chunk; the panel shows whatever is selected,
in tabs.

![A partition of lake.pageviews, its 240 small files and the delete file that applies to them](images/partition.png)

What is in the tree, under a table:

| Node | What it shows |
|---|---|
| the table | format version, location, current metadata file, partitioning, sort order, refs, the current snapshot's totals; schema, partitioning and properties in tabs |
| `metadata` | earlier `metadata.json` files; the moves of `main`, rollbacks told from commits; every schema with what changed from the one before; specs; sort orders; statistics files |
| `snapshots` | every snapshot: its summary, the files it added and removed, its manifests |
| `manifests` | the current manifests, each with its partition summaries and live entries |
| `partitions` | every partition under every spec, with files, records, bytes and deletes; a partition's data and delete files, which delete applies to which file |
| a data file | its manifest record and column metrics; the deletes that apply to it; its row groups and footer; **Check** – the table's record and the footer side by side |
| a row group | its column chunks: codec, encodings, sizes, statistics, dictionary, bloom filter, the page index |
| a column chunk | its pages, from the page index: rows, offset, size, nulls and bounds per page |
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
- **Apache Iceberg** tables, with **Parquet** data files (Puffin for statistics and deletion
  vectors). Other formats are planned behind the same tree ([architecture.md](architecture.md)).
- **Catalogs:** Iceberg REST and a Hadoop-layout directory; any table by path. **Storage:** local
  and S3 or an S3-compatible store.
- **Not yet:** remote signing, AWS SSO profiles, Google Cloud Storage and Azure, machine-readable
  output.
- **macOS and Linux**, each archive with its own Java 21 runtime, used whatever other Java is
  installed. No Windows.
