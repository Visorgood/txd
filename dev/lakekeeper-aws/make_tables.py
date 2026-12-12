# Copyright 2026 Viacheslav Inozemtsev
# SPDX-License-Identifier: Apache-2.0
"""Writes the test stand's tables into Lakekeeper with PyIceberg, from the laptop.

Two tables in the namespace `demo`, with the history txd is there to show:

- `demo.pageviews` – 30 days of page views, a commit per day: partitioned by day, then by
  country too from day 11 (a spec that evolves), sorted by time, a column added on day 21,
  a tag, and a delete of one country's rows for one day (an overwrite).
- `demo.orders` – small and unpartitioned, a handful of commits.

The data goes to S3 with the keys Lakekeeper vends with each table, as any client's would.

    pip install "pyiceberg[pyarrow,pyiceberg-core]"
    export PYICEBERG_CREDENTIAL='pyiceberg:<secret>'   # printed by keycloak-setup.sh
    python3 make_tables.py

The catalog is reached through the SSH tunnel, at localhost (README.md); set CATALOG_URI,
TOKEN_URI and WAREHOUSE to point elsewhere.
"""

import os
import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, LessThan
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import (
    DecimalType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

DAYS = 30
ROWS_PER_DAY = 20_000
COUNTRIES = ["DE", "FR", "GB", "NL", "PL", "US"]
DEVICES = ["desktop", "mobile", "tablet"]
URLS = ["/", "/search", "/product", "/cart", "/checkout", "/help"]
START = datetime(2026, 11, 1, tzinfo=timezone.utc)

catalog = RestCatalog(
    "lakekeeper",
    uri=os.environ.get("CATALOG_URI", "http://localhost:8181/catalog"),
    warehouse=os.environ.get("WAREHOUSE", "lake"),
    credential=os.environ["PYICEBERG_CREDENTIAL"],
    scope="lakekeeper",
    **{
        "oauth2-server-uri": os.environ.get(
            "TOKEN_URI", "http://localhost:30080/realms/iceberg/protocol/openid-connect/token"
        )
    },
)

try:
    catalog.create_namespace("demo")
except NamespaceAlreadyExistsError:
    pass

for name in ("demo.pageviews", "demo.orders"):
    try:
        catalog.drop_table(name)
    except NoSuchTableError:
        pass

# ------------------------------------------------------------------ pageviews

schema = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "event_ts", TimestamptzType(), required=True),
    NestedField(3, "country", StringType(), required=True),
    NestedField(4, "device", StringType(), required=True),
    NestedField(5, "url", StringType(), required=False),
    NestedField(6, "duration_ms", IntegerType(), required=True),
)
pageviews = catalog.create_table(
    "demo.pageviews",
    schema=schema,
    partition_spec=PartitionSpec(PartitionField(2, 1000, DayTransform(), "event_ts_day")),
    sort_order=SortOrder(SortField(2)),
    properties={"write.target-file-size-bytes": str(128 * 1024 * 1024)},
)

rng = random.Random(7)
next_id = 0


def day_of_views(day: int, with_referrer: bool) -> pa.Table:
    global next_id
    start = START + timedelta(days=day)
    times = sorted(start + timedelta(seconds=rng.randrange(86_400)) for _ in range(ROWS_PER_DAY))
    columns = {
        "id": pa.array(range(next_id, next_id + ROWS_PER_DAY), pa.int64()),
        "event_ts": pa.array(times, pa.timestamp("us", tz="UTC")),
        "country": pa.array([rng.choice(COUNTRIES) for _ in times]),
        "device": pa.array([rng.choice(DEVICES) for _ in times]),
        "url": pa.array([None if rng.random() < 0.02 else rng.choice(URLS) for _ in times]),
        "duration_ms": pa.array([rng.randrange(30_000) for _ in times], pa.int32()),
    }
    if with_referrer:
        columns["referrer"] = pa.array([rng.choice([None, "google", "newsletter", "ads"]) for _ in times])
    next_id += ROWS_PER_DAY
    return pa.table(columns, schema=pageviews.schema().as_arrow())


for day in range(DAYS):
    if day == 10:
        with pageviews.update_spec() as spec:
            spec.add_identity("country")
    if day == 20:
        with pageviews.update_schema() as update:
            update.add_column("referrer", StringType(), doc="where the visit came from")
    if day == 15:
        current = pageviews.current_snapshot()
        pageviews.manage_snapshots().create_tag(current.snapshot_id, "before-day-15").commit()
    pageviews.append(day_of_views(day, with_referrer=day >= 20))
    print(f"pageviews: day {day + 1} of {DAYS}")

# One country's rows of one day, gone: an overwrite that rewrites that partition's files.
deleted_day = START + timedelta(days=12)
pageviews.delete(
    And(
        EqualTo("country", "PL"),
        And(
            GreaterThanOrEqual("event_ts", deleted_day.isoformat()),
            LessThan("event_ts", (deleted_day + timedelta(days=1)).isoformat()),
        ),
    )
)
print("pageviews: deleted PL on", deleted_day.date())

# --------------------------------------------------------------------- orders

orders = catalog.create_table(
    "demo.orders",
    schema=Schema(
        NestedField(1, "order_id", LongType(), required=True),
        NestedField(2, "placed_at", TimestamptzType(), required=True),
        NestedField(3, "amount", DecimalType(10, 2), required=True),
        NestedField(4, "currency", StringType(), required=True),
    ),
)
for batch in range(5):
    count = 1_000
    rows = pa.table(
        {
            "order_id": pa.array(range(batch * count, (batch + 1) * count), pa.int64()),
            "placed_at": pa.array(
                [START + timedelta(minutes=batch * count + i) for i in range(count)], pa.timestamp("us", tz="UTC")
            ),
            "amount": pa.array([Decimal(rng.randrange(100, 100_000)) / 100 for _ in range(count)], pa.decimal128(10, 2)),
            "currency": pa.array([rng.choice(["EUR", "GBP", "USD"]) for _ in range(count)]),
        },
        schema=orders.schema().as_arrow(),
    )
    orders.append(rows)
print("orders: 5 commits")

for name in ("demo.pageviews", "demo.orders"):
    table = catalog.load_table(name)
    print(name, "snapshots:", len(table.snapshots()), "location:", table.location())
