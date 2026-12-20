# Commands for scripts

What works today – `explore`, `demo`, `ls`, `describe`, `snapshots`, `refs` – is in
[usage](usage.md). This page is the surface planned for when a script needs more than those: a
plan, not a description of the tool now. Until then the reads grow in `explore`
([architecture](architecture.md), decision 11).

## Names

A read is named after the Iceberg metadata table it matches, and a write after the Iceberg
procedure – so each can also be reached with SQL, and there is no second name to learn.
`snake_case` is canonical, `kebab-case` an alias.

```
ls [<namespace>]                  one level: namespaces, tables, views
describe   <table>                schema, spec, sort order, size
snapshots  <table>                = tbl.snapshots
refs       <table>                = tbl.refs
manifests  <table>                = tbl.manifests
files      <table>                = tbl.files
partitions <table>                = tbl.partitions
diagnose   <table>                the health checks, for a CI job
```

Writes, once reading is trusted: `expire_snapshots`, `rewrite_manifests`,
`rewrite_data_files`, `remove_orphan_files`, `rollback_to_snapshot`, `fast_forward`, setting
properties and refs.

## Shared rules

- **Every command prints the snapshot it read**, so a result can be reproduced.
- **`--snapshot`, `--ref`, `--as-of`** choose what to read at; `main` by default.
- **`-n` trims the output, not the work**, and says how many rows it left out: Iceberg's Java
  client follows every page of a REST listing before it returns.
- **Names are printed in full**, so any row pastes into another command; namespaces sort above
  tables, then by name, whatever order the catalog lists them in.
- **`describe`, `snapshots` and `refs` print the panels `explore` shows** (decision 7), so a
  format writes them once.

## Output for machines

`--json` (one document) and `--ndjson` (one object per line), each with a `schema_version` and
the snapshot read. Human output may change between releases; JSON is versioned.

`diagnose` exits `0` with nothing at the gate, `1` with findings at or above it, `2` when the tool
failed – the rule is in [diagnostics](diagnostics.md).

```json
{"schema_version":1,"table":"prod.events.clicks","snapshot_id":8231847263847,
 "findings":[
   {"check":"write.target-file-size-bytes",
    "threshold":{"value":536870912,"source":"table-property"},
    "what":{"files":4812,"outside":2904},
    "fix":{"procedure":"rewrite_data_files"}}]}
```
