# The model

What `txd` reads, named as Iceberg names it. Other formats bring their own entities behind the
same tree ([architecture](architecture.md)).

## Two planes, one seam

```
CATALOG PLANE                          TABLE PLANE

  Catalog                                TableMetadata
    └─ Namespace                           ├─ Schema*        / current
         ├─ Table  ──────seam──────▶       ├─ PartitionSpec* / default
         └─ View                           ├─ SortOrder*     / default
                                           ├─ Snapshot*      / current
                                           ├─ SnapshotRef    (branches, tags)
                                           └─ snapshot log, metadata log
                                                    │
                                              Snapshot → manifest list
                                                    │
                                              ManifestFile* → ManifestEntry*
                                                    │
                                              DataFile | DeleteFile → the file's own footer
```

The planes meet at one point: a table identifier resolves to a `TableMetadata`. A table by path
enters the table plane with no catalog at all, which is why the seam is an interface.

## What matters about it

- **A catalog is asked, not assumed.** The REST spec fixes the protocol, not what a catalog
  supports: nested namespaces, views, credential vending differ.
- **Registries.** Schemas, specs, sort orders and snapshots are each a list of every version plus
  a pointer to the current one. Files keep the version they were written under – a data file its
  `sort_order_id`, a manifest its `partition_spec_id` – and the gap between pointer and files is
  what two health checks measure.
- **The field ID is the identity**, not the name: every metric, bound, partition and sort source
  keys on it.
- **Retention is per ref.** A branch's `max-snapshot-age-ms` and `min-snapshots-to-keep`
  override the table's for snapshots reachable from it.
- **The entry, not the file, decides membership.** A manifest entry's status – added, existing,
  deleted – makes a file live in a snapshot; deletes apply by sequence number.
- **A partition is not an Iceberg entity.** It is a grouping under a given spec, and a table
  whose spec evolved holds files under several at once; every partition figure says which.

## What `txd` derives

| View | From |
|---|---|
| live files | a snapshot's manifest entries, by status and sequence number |
| partitions | live files grouped by partition, per spec |
| size distributions | percentiles over live files |
| commit history | the snapshot log and snapshot summaries |
| findings | a check over any of these ([diagnostics](diagnostics.md)) |

Every read is one of: resolve a name or path, read what is loaded, traverse to children (where
the cost is), derive a view. None writes. When writing comes, it will use Iceberg's own commit
model – a base, requirements, updates – not one of `txd`'s.
