# Diagnostics

The rule every check follows – in `explore`'s health today, and in a `diagnose` command for
scripts when it comes. The checks themselves are in [health](health.md).

## Conformance only

A check asks one question: **does the table's state match what the table itself declares?**

Every threshold is the table's own or its format's documented default, and a finding says which:

| Source | Meaning |
|---|---|
| `table-property` | the table sets it |
| `table-metadata` | a field of the table's metadata declares it: `default-spec-id` |
| `iceberg-default` | Iceberg's default, or of the procedure that fixes it: `iceberg-default of rewrite_data_files` |

Nothing else: no threshold of the tool's own, and no score – a "62/100" cannot be verified and
teaches nothing. Checks against a team's own standards, or the tool's opinion of a setting, are
left for later; conformance has to be trusted first.

A file format has no thresholds of its own: how large a row group should be is the table's
(`write.parquet.row-group-size-bytes`), passed to the file format with where it came from.

`table-property` means *the value is in the table's properties*, not *someone chose it*: writers
store some at creation that nobody set.

## A finding

- **Named by what it checks**: the property or field, as the format spells it –
  `write.target-file-size-bytes`, not `SMALL_FILES` – so it can be looked up in the format's
  documentation.
- **What, where, against what, the fix** – the fix named as the format names it:
  `rewrite_data_files`, `expire_snapshots`.
- **Verifiable by hand**: a query on the format's metadata tables reproduces it.
- **Three results**, never two: findings, not applicable, could not check. "Checked and fine"
  and "could not check" must not look the same to a script.

## For `diagnose`, when it comes

Exit codes a CI job can fail on (`0` nothing at the gate, `1` findings, `2` the tool failed);
`--json` with a `schema_version` from the first release; suppressions by table and property,
with a reason and an expiry; and each finding pinned to the snapshot it describes.
