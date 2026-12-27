# LiveTable Rust - Python Bindings

Python APIs for the Rust-powered table implementation.

This package exposes LiveTable tables and views through a Pythonic PyO3 API.

Reference snippets are independent: unless they define a schema, they assume
tables with the named columns and matching types. They are not one continuous
script. For a runnable introduction, use [Getting Started](GETTING_STARTED.md)
or the standalone composition example below. Constructor signature blocks are
API notation, not executable Python.

## Status

The documented API is implemented and tested. The package is version `0.1.0`
and should still be treated as alpha for compatibility purposes.

## Installation

### From Source

```bash
# From the repository root
cd impl
./install.sh
```

See [Building from Source](#building-from-source) for a virtual-environment or
manual Maturin workflow.

### Quick Test

```python
import livetable

# Create a table
schema = livetable.Schema([
    ("id", livetable.ColumnType.INT32, False),
    ("name", livetable.ColumnType.STRING, False),
])
table = livetable.Table("users", schema)

# Add data
table.append_row({"id": 1, "name": "Alice"})
print(table[0])  # {'id': 1, 'name': 'Alice'} - indexing support
print(table.get_row(0))  # Same as above
```

## Features

### ✅ Core Table Operations

- **Create tables** with strongly-typed schemas
- **CRUD operations**: append, insert, delete, update
- **Query data**: get rows, get individual values
- **NULL support**: nullable columns work seamlessly
- **Storage hints**: choose between fast reads or fast updates

```python
# Create schema
schema = livetable.Schema([
    ("id", livetable.ColumnType.INT32, False),       # Not nullable
    ("name", livetable.ColumnType.STRING, False),    # Not nullable
    ("age", livetable.ColumnType.INT32, True),       # Nullable
    ("score", livetable.ColumnType.FLOAT64, False),  # Not nullable
])

table = livetable.Table("users", schema)

# Add data
table.append_row({"id": 1, "name": "Alice", "age": 30, "score": 95.5})
table.append_row({"id": 2, "name": "Bob", "age": None, "score": 87.0})

# Read data
row = table.get_row(0)
name = table.get_value(0, "name")

# Update data
table.set_value(1, "age", 25)

# Delete row
table.delete_row(1)
```

### ✅ Storage Hints

Both backends use native-width column buffers and packed NULL masks. Interned
strings store IDs without a parallel placeholder buffer. This is internal:
Python values, schemas, NULL behavior, and method signatures are unchanged.
See [typed column storage](TYPED_COLUMN_STORAGE.md) for guarantees and measurements.

Choose the optimal storage backend for your workload:

```python
# Default: fast_reads - optimized for read-heavy workloads
# Uses ArraySequence: O(1) access, O(N) insert/delete
table = livetable.Table("logs", schema)

# For insert-heavy workloads (order books, time series, etc.)
# Uses TieredVectorSequence: O(1) access, O(√N) insert/delete
# Backed by the tiered-vector crate for true constant-time access
orderbook = livetable.Table("orderbook", schema, storage="fast_updates")
```

**When to use each:**
| Workload | Storage Hint | Backend |
|----------|--------------|---------|
| Read-heavy, append-only | `"fast_reads"` (default) | ArraySequence |
| Frequent inserts/deletes | `"fast_updates"` | TieredVectorSequence |
| Order books, streaming data | `"fast_updates"` | TieredVectorSequence |
| Analytics, batch processing | `"fast_reads"` | ArraySequence |

### ✅ Filter Views

Create filtered views using Python lambda functions:

```python
# Filter with lambda
adults = table.filter(lambda row: row["age"] is not None and row["age"] >= 18)

print(f"Found {len(adults)} adults")

for i in range(len(adults)):
    row = adults.get_row(i)
    print(f"{row['name']}: {row['age']} years old")
```

`FilterView` maintains an index. After parent mutations, call `table.tick()`
for views created through `table.filter()`, or call `adults.sync()` directly.
Up to 256 pending changes are replayed incrementally using historical row data,
including batches where inserts/deletes shift indices. Larger batches or
unavailable history rebuild the index. Predicates should be pure functions of
their row; they may read the table but must not mutate it. Callback failures
leave the previously published index and change history intact for retry.

### ✅ Expression-Based Filtering

Use string expressions to evaluate predicates in Rust without a Python callback.
Pass one to `filter()` for a live `FilterView`, which updates on `tick()` and
chains like any other filter:

```python
top = table.filter("score >= 90 AND name != 'Test'")
ranked = top.sort("score", descending=True)
```

A live filter is checked when it is created. These raise `ValueError`:

- a syntax error, or a column that does not exist;
- a literal the column's type can never match, such as `age = 'x'`;
- any comparison of a DATE or DATETIME column (`IS NULL` works; use a callable
  to compare dates), and `<`/`>` on a BOOL column;
- a comparison with `NULL` (use `IS NULL`).

Over a join, column types are not known, so only the column name and `NULL`
checks apply.

`filter_expr()` takes the same syntax and returns matching row indices once. It
does not check columns or types: an unknown column reads as NULL.

```python
# Returns a list of matching row indices
indices = table.filter_expr("score >= 90 AND name != 'Test'")

# Supported operators:
# - Comparisons: =, !=, <, >, <=, >=
# - Logical: AND, OR, NOT
# - Null checks: IS NULL, IS NOT NULL
# - Parentheses for grouping

# Examples:
indices = table.filter_expr("age >= 18")
indices = table.filter_expr("status = 'active' AND score > 80")
indices = table.filter_expr("(age < 20 OR age > 60) AND country = 'USA'")
indices = table.filter_expr("email IS NOT NULL")
indices = table.filter_expr("NOT (category = 'test')")

# Use the indices to access rows
for idx in indices:
    row = table.get_row(idx)
    print(f"{row['name']}: {row['score']}")
```

Comparisons with NULL are false, and `NOT` only inverts that. So
`NOT score > 90` keeps rows whose score is NULL, unlike SQL; write
`score IS NOT NULL AND NOT score > 90` to drop them.

Parentheses and `NOT` may nest up to 128 levels; deeper expressions raise
`ValueError`. Columns whose names are not plain identifiers need a callable.

See [Performance](PERFORMANCE_COMPARISON.md) for expression and callable
timings, and measure on representative data.

### ✅ Projection Views

Select specific columns:

```python
# Select only specific columns
public_data = table.select(["id", "name"])

print(f"Columns: {public_data.column_names()}")  # ['id', 'name']
row = public_data.get_row(0)  # Only has 'id' and 'name' fields
```

### ✅ Computed Views

Add computed columns with lambda functions:

```python
# Add a computed column
with_grade = table.add_computed_column(
    "grade",
    lambda row: "A" if row["score"] >= 90 else "B" if row["score"] >= 80 else "C"
)

row = with_grade.get_row(0)
print(f"{row['name']} scored {row['score']} → grade {row['grade']}")
```

### ✅ Aggregations

Simple aggregations and GROUP BY support:

```python
# Simple aggregations on a table
total = table.sum("score")           # Sum of all scores
average = table.avg("score")         # Average (None if empty)
minimum = table.min("score")         # Minimum (None if empty)
maximum = table.max("score")         # Maximum (None if empty)
count = table.count_non_null("score") # Count non-NULL values

# GROUP BY with AggregateView
agg = livetable.AggregateView(
    "scores_by_age",
    table,
    ["age"],  # Group by columns
    [
        ("total", "score", livetable.AggregateFunction.SUM),
        ("avg_score", "score", livetable.AggregateFunction.AVG),
        ("count", "score", livetable.AggregateFunction.COUNT),
        ("min_score", "score", livetable.AggregateFunction.MIN),
        ("max_score", "score", livetable.AggregateFunction.MAX),
        ("median_score", "score", livetable.AggregateFunction.MEDIAN),
        ("p95_score", "score", livetable.AggregateFunction.PERCENTILE(0.95)),
    ]
)

# NaN handling: float NaN values in aggregated columns are excluded like NULL
# (they would otherwise permanently poison incremental SUM/AVG/percentile state).
# In group-by keys, all NaNs form a single group (Postgres-style) and -0.0
# groups together with 0.0.
# Infinities are kept: a group holding +inf sums to +inf (NaN if it also
# holds -inf), and returns to its finite sum once the infinity is removed.

# Access aggregated data
for i in range(len(agg)):
    row = agg.get_row(i)
    print(f"Age {row['age']}: total={row['total']}, avg={row['avg_score']}")

# Incremental updates - efficient sync after table changes
table.append_row({"id": 3, "name": "Charlie", "age": 30, "score": 92.0})
agg.sync()  # Updates aggregates incrementally (not full rebuild)
```

### ✅ Join Operations

LEFT, INNER, RIGHT, and FULL OUTER joins with automatic column prefixing:

```python
# Create two tables
users = livetable.Table("users", users_schema)
orders = livetable.Table("orders", orders_schema)

# Add data...
users.append_row({"id": 1, "name": "Alice"})
orders.append_row({"order_id": 101, "user_id": 1, "amount": 99.99})

# LEFT JOIN - all users, matched orders
joined = livetable.JoinView(
    "user_orders",
    users,
    orders,
    "id",        # Column in left table
    "user_id",   # Column in right table
    livetable.JoinType.LEFT
)

# Access joined data
for i in range(len(joined)):
    row = joined.get_row(i)
    # Left table columns: id, name
    # Right table columns: right_order_id, right_user_id, right_amount
    print(f"{row['name']}: {row.get('right_amount', 'no orders')}")

# INNER JOIN - only matching rows
inner_joined = livetable.JoinView(
    "matched",
    users,
    orders,
    "id",
    "user_id",
    livetable.JoinType.INNER
)

# RIGHT JOIN - all rows from right table, matched from left
right_joined = livetable.JoinView(
    "all_orders",
    users,
    orders,
    "id",
    "user_id",
    livetable.JoinType.RIGHT
)

# FULL OUTER JOIN - all rows from both tables
full_joined = livetable.JoinView(
    "all_data",
    users,
    orders,
    "id",
    "user_id",
    livetable.JoinType.FULL
)

# MULTI-COLUMN JOIN - composite keys
# Useful for time-series data, hierarchical data, etc.
sales_schema = livetable.Schema([
    ("year", livetable.ColumnType.INT32, False),
    ("month", livetable.ColumnType.INT32, False),
    ("region", livetable.ColumnType.STRING, False),
    ("sales_amount", livetable.ColumnType.FLOAT64, False),
])
targets_schema = livetable.Schema([
    ("target_year", livetable.ColumnType.INT32, False),
    ("target_month", livetable.ColumnType.INT32, False),
    ("target_region", livetable.ColumnType.STRING, False),
    ("target_amount", livetable.ColumnType.FLOAT64, False),
])

sales = livetable.Table("sales", sales_schema)
targets = livetable.Table("targets", targets_schema)

# Join on multiple columns (composite key)
joined = livetable.JoinView(
    "sales_vs_targets",
    sales,
    targets,
    ["year", "month", "region"],  # Left keys (list)
    ["target_year", "target_month", "target_region"],  # Right keys (list)
    livetable.JoinType.LEFT
)

# Single string key still works (backward compatible)
simple_join = livetable.JoinView("j", t1, t2, "id", "ref_id", livetable.JoinType.INNER)
```

### ✅ Simplified API (sort, join, group_by)

Pandas-like method-based API for common operations:

```python
# SORTING - returns a SortedView
sorted_table = table.sort("score")                    # Ascending (default)
sorted_table = table.sort("score", descending=True)   # Descending
sorted_table = table.sort(["score", "name"], descending=[True, False])  # Multi-column

# JOINING - returns a JoinView
joined = students.join(grades, on="id")                                    # Same column name
joined = students.join(enrollments, left_on="id", right_on="student_id")   # Different names
joined = students.join(enrollments, left_on="id", right_on="student_id", how="inner")
joined = students.join(grades, on="id", how="right")                         # Right join
joined = students.join(grades, on="id", how="full")                          # Full outer join
joined = students.join(grades, on="id", how="outer")                         # Alias for full
joined = students.join(grades, on="id", how="full_outer")                    # Alias for full
joined = sales.join(targets, on=["year", "month"])                           # Multi-column

# GROUP BY - returns an AggregateView
grouped = table.group_by("department", agg=[
    ("total", "salary", "sum"),
    ("average", "salary", "avg"),      # Aliases: avg, average, mean
    ("headcount", "salary", "count"),
    ("min_sal", "salary", "min"),
    ("max_sal", "salary", "max"),
    ("median_sal", "salary", "median"),
    ("p95_sal", "salary", "p95"),
])

# Percentile shorthand strings: median, p25, p50, p75, p90, p95, p99, percentile(X.XX)
percentiles = table.group_by("department", agg=[
    ("p10_sal", "salary", "percentile(0.1)"),
])

# Iterate over grouped results
for row in grouped:
    print(f"{row['department']}: {row['total']}")
```

**Key differences from explicit View constructors:**
- No need to provide view names (auto-generated)
- Aggregation functions as strings instead of enum values
- Join type as string ("left", "inner", "right", "full", "outer", "full_outer") instead of enum
- Views are automatically registered for tick() propagation (including JoinView, which registers with both parent tables)

### ✅ Automatic View Propagation (tick)

Views created using the simplified API (`filter()`, `sort()`, `group_by()`) are automatically registered with the parent table. After making changes to the table, call `tick()` to propagate changes through all registered views at once:

```python
# Create table and views
schema = livetable.Schema([
    ("region", livetable.ColumnType.STRING, False),
    ("amount", livetable.ColumnType.INT32, False),
])
table = livetable.Table("sales", schema)
table.append_row({"region": "West", "amount": 250})
table.append_row({"region": "East", "amount": 1200})

# Create views using simplified API (auto-registered)
filtered = table.filter(lambda row: row["amount"] > 500)
sorted_view = table.sort("amount", descending=True)
grouped = table.group_by("region", agg=[("total", "amount", "sum")])

print(table.registered_view_count())  # 3

# Add new data
table.append_row({"region": "South", "amount": 1500})

# Before tick, views are stale
print(len(filtered))  # Still 1

# Propagate changes to all views with single tick() call
synced = table.tick()
print(f"Synced {synced} views")  # "Synced 3 views"

# Now all views are updated
print(len(filtered))  # Now 2 (includes new high-value sale)
print(sorted_view[0]["amount"])  # 1500 (new top seller)
```

Explicit constructors normally require manual `sync()`/`refresh()`. Exception:
calling `SortedView.group_by()` registers the sort (once) before its child, even
when that sort was constructed explicitly. `FilterView.sort()`/`group_by()`
register their children but do not register an explicitly constructed filter:
synchronize that filter yourself before ticking, or start with `table.filter()`.
Projection/computed views read through to their parents and need no registration.

### ✅ View Composition (Views over Views)

Views can derive from other views, forming a DAG over root tables. A
`FilterView` exposes `sort()` and `group_by()` that chain on the filtered rows;
`SortedView` also exposes `group_by()`. Starting with `table.filter()` registers
the complete chain on the root, so one `tick()` propagates it in parent-before-child
order. This example is standalone:

```python
import livetable

schema = livetable.Schema([
    ("region", livetable.ColumnType.STRING, False),
    ("amount", livetable.ColumnType.FLOAT64, False),
])
table = livetable.Table("sales", schema)
table.append_rows([
    {"region": "N", "amount": 50.0},
    {"region": "S", "amount": 150.0},
    {"region": "N", "amount": 300.0},
])

big = table.filter(lambda row: row["amount"] >= 100)
ranked = big.sort("amount", descending=True)   # SortedView over the filter
by_region = ranked.group_by("region", agg=[("total", "amount", "sum")])

table.append_row({"region": "S", "amount": 900.0})
table.tick()

print([row["amount"] for row in ranked])       # [900.0, 300.0, 150.0]
print({row["region"]: row["total"] for row in by_region})  # {'S': 1050.0, 'N': 300.0}
```

`sort()` accepts the same arguments as `table.sort()` (single column or list,
`descending=` bool or list); `group_by()` accepts the same aggregation specs
as `table.group_by()`.

At the Rust level composition is fully general: every view type implements
the `ReadableTable` trait and can parent any other view (e.g., a `JoinView`
whose left side is a `FilterView`). Tables and synchronized filters/sorts expose
changesets. Both `filtered.group_by(...)` and `ranked.group_by(...)` update their
aggregates without rescanning all filtered rows for a scalar SUM/COUNT/AVG
update that does not move a sorted row or change group membership. Changes that
stay outside the filter emit no downstream events. Protocol v4 also suppresses
empty filter/sort/group wire deliveries and sends groups deltas. Python exposes
only the chaining methods listed above, not arbitrary Rust DAG construction.

Filter/sort history retains one successful non-empty input batch. Consumers that
miss that window rebuild; explicit `refresh()` also invalidates their
baseline. When manually synchronizing, sync parents before children. After an
explicit refresh without a root mutation, call the child's `sync()` directly.
Filters and sorts replay up to 256 pending input events. Sorts use cached
sort-key columns and index mappings, not full rows. A changed sort key may move a row; ordinary
non-sort edits forward without reordering or scanning the source. Moves emit
delete/insert pairs internally and can still require linear-time bookkeeping.
Aggregates also publish group-coordinate history (used by Rust children of an
aggregate; Python cannot chain views over one). Other view types expose no
output history and their children rebuild when their parent version changes.
See the [filter contract](INCREMENTAL_FILTER_PIPELINE.md)
and [sorted pipeline contract](INCREMENTAL_SORTED_PIPELINE.md).

### ✅ Serialization (CSV/JSON)

Export and import tables in CSV and JSON formats:

```python
# Create a table with some data
schema = livetable.Schema([
    ("id", livetable.ColumnType.INT32, False),
    ("name", livetable.ColumnType.STRING, False),
    ("score", livetable.ColumnType.FLOAT64, True),
])
table = livetable.Table("students", schema)
table.append_row({"id": 1, "name": "Alice", "score": 95.5})
table.append_row({"id": 2, "name": "Bob", "score": None})

# Export to CSV string
csv_string = table.to_csv()
# Returns:
# id,name,score
# 1,Alice,95.5
# 2,Bob,

# Export to JSON string
json_string = table.to_json()
# Returns:
# [
#   {"id": 1, "name": "Alice", "score": 95.5},
#   {"id": 2, "name": "Bob", "score": null}
# ]

# Import from CSV (types are auto-inferred)
restored = livetable.Table.from_csv("restored", csv_string)

# Import from JSON
restored = livetable.Table.from_json("restored", json_string)

# Save to file
with open("data.csv", "w") as f:
    f.write(table.to_csv())

# Load from file
with open("data.csv", "r") as f:
    table = livetable.Table.from_csv("my_table", f.read())
```

**Type Inference for CSV:**
- Empty values → NULL
- Numbers fitting in i32 → INT32
- Larger integers → INT64
- Numbers with decimals → FLOAT64
- "true"/"false" (case-insensitive) → BOOL
- YYYY-MM-DD → DATE
- YYYY-MM-DDTHH:MM:SS → DATETIME
- Everything else → STRING

### ✅ Date and DateTime Types

Native support for dates and timestamps. DATETIME values are stored as naive
(timezone-less) timestamps; timezone-aware `datetime` objects are rejected with
a `ValueError` — convert first with
`dt.astimezone(timezone.utc).replace(tzinfo=None)`:

```python
from datetime import date, datetime

# Create a table with date and datetime columns
schema = livetable.Schema([
    ("id", livetable.ColumnType.INT32, False),
    ("birth_date", livetable.ColumnType.DATE, False),
    ("created_at", livetable.ColumnType.DATETIME, True),
])
table = livetable.Table("events", schema)

# Add rows with date and datetime objects
table.append_row({
    "id": 1,
    "birth_date": date(1990, 5, 15),
    "created_at": datetime(2024, 1, 15, 10, 30, 0),
})
table.append_row({
    "id": 2,
    "birth_date": date(2000, 12, 25),
    "created_at": None,  # Nullable
})

# Read back as Python date/datetime objects
row = table.get_row(0)
print(row["birth_date"])   # date(1990, 5, 15)
print(row["created_at"])   # datetime(2024, 1, 15, 10, 30)

# Dates before Unix epoch (1970-01-01) are supported
table.append_row({
    "id": 3,
    "birth_date": date(1955, 3, 14),
    "created_at": datetime(1969, 7, 20, 20, 17, 0),  # Moon landing
})

# CSV/JSON serialization uses ISO 8601 format
csv = table.to_csv()
# Output includes: 1990-05-15, 2024-01-15T10:30:00

# Import from CSV/JSON auto-detects date/datetime strings
csv_data = "id,date\n1,2023-06-15\n2,1970-01-01"
imported = livetable.Table.from_csv("imported", csv_data)
row = imported.get_row(0)
print(row["date"])  # date(2023, 6, 15)
```

**Accepted input formats:**
- `datetime.date` objects
- `datetime.datetime` objects (time part used for DATETIME, discarded for DATE)
- Integers: days since epoch for DATE, milliseconds since epoch for DATETIME
- ISO 8601 strings in CSV/JSON: `YYYY-MM-DD` or `YYYY-MM-DDTHH:MM:SS`

### ✅ Iterator Protocol

All tables and views support Python's iterator protocol, enabling `for row in table:`
syntax. This snippet assumes a `name`/`score` table with non-null scores:

```python
# Iterate over a table
for row in table:
    print(f"{row['name']}: {row['score']}")

# Works with all view types
filtered = table.filter(lambda r: r["score"] >= 90)
for row in filtered:
    print(f"High scorer: {row['name']}")

# Use with list comprehensions
names = [row["name"] for row in table]

# Use with built-in functions
total = sum(row["score"] for row in table)
sorted_rows = sorted(table, key=lambda r: r["score"])

# Works with enumerate() and zip()
for i, row in enumerate(table):
    print(f"Row {i}: {row['name']}")
```

**Supported types:**
- `Table`
- `FilterView`
- `ProjectionView`
- `ComputedView`
- `JoinView`
- `SortedView`
- `AggregateView`

Iterators are fail-fast on root mutations. Table/filter/projection/computed
iterators capture the root table version; join/sort/aggregate iterators capture
their view version including ancestors, so a rebuilding `refresh()` or a `sync()`
that advances that version also invalidates them. A filter-only refresh without
a root mutation is not detected by its iterator. Finish iteration before
mutating or synchronizing views; a no-op sync does not invalidate an iterator.

### ✅ Bulk Operations

Insert multiple rows efficiently with a single call:

```python
# Insert many rows at once
rows = [
    {"id": 1, "name": "Alice", "score": 95.5},
    {"id": 2, "name": "Bob", "score": 87.0},
    {"id": 3, "name": "Charlie", "score": 92.0},
]
count = table.append_rows(rows)  # Returns number of rows inserted

# One Python-to-Rust call instead of one call per row.
# Measure speedups with your schema and batch size.
```

**Benefits:**
- Reduces Python-Rust boundary crossings from N to 1
- Validates all rows before inserting (atomic operation)

### ✅ Pandas DataFrame Interop

Convert between LiveTable and pandas DataFrames:

```python
import pandas as pd
import livetable

# Table → DataFrame
df = table.to_pandas()
print(df.describe())  # Use any pandas operations

# DataFrame → Table
df = pd.DataFrame({
    "id": [1, 2, 3],
    "name": ["Alice", "Bob", "Charlie"],
    "score": [95.5, 87.0, 92.0],
})
table = livetable.Table.from_pandas("students", df)

# Round-trip preserves data
df_copy = table.to_pandas()
table_copy = livetable.Table.from_pandas("copy", df_copy)
```

**Type mapping:**
- pandas `int64` → `INT64`
- pandas `float64` → `FLOAT64`
- pandas `object`/`string` → `STRING`
- pandas `bool` → `BOOL`
- pandas `NaN`/`None` → `NULL`

**Note:** Requires pandas to be installed (`pip install pandas`).

## Supported Data Types

| Python Type | LiveTable ColumnType | Rust Type | Notes |
|-------------|----------------|-----------|-------|
| `int` | `ColumnType.INT32` | `i32` | |
| `int` | `ColumnType.INT64` | `i64` | |
| `float` | `ColumnType.FLOAT32` | `f32` | |
| `float` | `ColumnType.FLOAT64` | `f64` | |
| `str` | `ColumnType.STRING` | `String` | |
| `bool` | `ColumnType.BOOL` | `bool` | |
| `datetime.date` | `ColumnType.DATE` | `i32` (days since 1970-01-01) | Stored as ISO 8601 in CSV/JSON |
| `datetime.datetime` | `ColumnType.DATETIME` | `i64` (ms since 1970-01-01) | Stored as ISO 8601 in CSV/JSON |
| `None` | (any nullable column) | `NULL` | |

## API Reference

### Schema

```text
Schema(columns: list[tuple[str, ColumnType, bool]])
```

Create a table schema.

**Parameters:**
- `columns`: List of `(name, type, nullable)` tuples

**Methods:**
- `len()` - Number of columns
- `get_column_names()` - List of column names
- `get_column_index(name)` - Get index by name
- `get_column_info(index)` - Get `(name, type, nullable)` tuple

### Table

```text
Table(name: str, schema: Schema, storage: str = None, use_string_interning: bool = False)
```

Create a new table.

**Parameters:**
- `name`: Table name
- `schema`: Table schema
- `storage`: Storage backend hint (optional)
  - `"fast_reads"` (default): ArraySequence - O(1) access, O(N) insert/delete
  - `"fast_updates"`: TieredVectorSequence - O(1) access, O(√N) insert/delete
- `use_string_interning`: Enable string deduplication for memory efficiency

**Methods:**
- `len()` - Number of rows
- `is_empty()` - Check if table is empty
- `name()` - Get table name
- `column_names()` - Get list of column names
- `append_row(row: dict)` - Add row at end
- `append_rows(rows: list[dict]) -> int` - Add multiple rows at once (bulk insert)
- `insert_row(index: int, row: dict)` - Insert row at position
- `delete_row(index: int)` - Remove row
- `get_value(row: int, column: str)` - Get single value
- `set_value(row: int, column: str, value)` - Set single value
- `get_row(index: int) -> dict` - Get full row as dictionary
- `table[index]` - Row indexing, including negative indices
- `table[start:stop:step]` - Row slicing
- `table["column"]` - Read one entire column as a list
- `display()` - Get formatted table info
- `filter(predicate: str | callable) -> FilterView` - Create a live filtered view from an expression or a callable
- `filter_expr(expression: str) -> list[int]` - Evaluate an expression in Rust and return base-row indices
- `select(columns: list[str]) -> ProjectionView` - Create projection
- `add_computed_column(name: str, fn: callable) -> ComputedView` - Add computed column
- `sort(by, descending=None) -> SortedView` - Sort by column(s)
- `join(other, on=None, left_on=None, right_on=None, how="left") -> JoinView` - Join tables
- `group_by(by, agg) -> AggregateView` - Group and aggregate
- `sum(column: str) -> float` - Sum of numeric column
- `avg(column: str) -> float | None` - Average of numeric column
- `min(column: str) -> float | None` - Minimum of numeric column
- `max(column: str) -> float | None` - Maximum of numeric column
- `count_non_null(column: str) -> int` - Count non-NULL values
- `to_csv() -> str` - Export table to CSV string
- `to_json() -> str` - Export table to JSON string
- `to_pandas() -> pandas.DataFrame` - Export table to pandas DataFrame
- `Table.from_csv(name: str, csv: str) -> Table` - Import from CSV (static method)
- `Table.from_json(name: str, json: str) -> Table` - Import from JSON (static method)
- `Table.from_pandas(name: str, df: pandas.DataFrame) -> Table` - Import from DataFrame (static method)
- `tick() -> int` - Sync all registered views with pending changes, returns count synced
- `registered_view_count() -> int` - Number of views registered for tick() propagation
- `has_pending_changes() -> bool` - Whether the root changeset has entries
- `pending_changes_count() -> int` - Current changeset entry count
- `uses_string_interning() -> bool` - Whether string interning is enabled
- `interner_stats() -> dict | None` - String interner statistics when enabled

### FilterView

```text
FilterView(table: Table, predicate: callable)
```

Filtered view of a table.

**Methods:**
- `len()` - Number of matching rows
- `get_row(index: int) -> dict` - Get row
- `view[index]` - Same as `get_row(index)` (indexing support)
- `get_value(row: int, column: str)` - Get value
- `refresh()` - Unconditionally rebuild the filter and invalidate output history
- `sync() -> bool` - Incrementally apply parent changes when possible
- `last_synced_generation() -> int` - Last consumed root changeset generation
- `sort(by, descending=False) -> SortedView` - Sort the filtered rows
- `group_by(by, agg) -> AggregateView` - Aggregate the filtered rows

Chaining arguments match the corresponding `Table` methods. For automatic
parent-before-child propagation, create the filter through `table.filter()`;
an explicit `FilterView(...)` remains manual-sync even when it has children.

### ProjectionView

```text
ProjectionView(table: Table, columns: list[str])
```

View with selected columns only.

**Methods:**
- `len()` - Number of rows
- `column_names()` - Selected columns
- `get_row(index: int) -> dict` - Get row (only selected columns)
- `view[index]` - Same as `get_row(index)` (indexing support)
- `get_value(row: int, column: str)` - Get value

### ComputedView

```text
ComputedView(table: Table, computed_column_name: str, compute_fn: callable)
```

View with an additional computed column.

**Methods:**
- `len()` - Number of rows
- `column_names()` - All columns (including computed)
- `get_row(index: int) -> dict` - Get row with computed value
- `view[index]` - Same as `get_row(index)` (indexing support)
- `get_value(row: int, column: str)` - Get value

### JoinView

```text
JoinView(
    name: str,
    left_table: Table,
    right_table: Table,
    left_keys: str | list[str],   # Single key or list for composite keys
    right_keys: str | list[str],  # Single key or list for composite keys
    join_type: JoinType
)
```

Join two tables on matching columns. Supports both single-column and multi-column (composite key) joins.

**Multi-column join example:**
```python
joined = livetable.JoinView("j", sales, targets,
    ["year", "month"],           # Left keys
    ["target_year", "target_month"],  # Right keys
    livetable.JoinType.INNER)
```

**Methods:**
- `len()` - Number of joined rows
- `is_empty()` - Check if empty
- `name()` - Get join name
- `get_row(index: int) -> dict` - Get joined row
- `view[index]` - Same as `get_row(index)` (indexing support)
- `get_value(row: int, column: str)` - Get value
- `sync()` - Incremental update after table changes; returns True when joined
  rows or values changed, including edits to non-key columns
- `refresh()` - Full rebuild
- `filter(predicate)` - FilterView over the joined rows, from an expression
  (`"right_score >= 90"`) or a callable. A callable receives
  each row as `joined[i]` returns it: right columns prefixed `"right_"`, and
  `None` for every column of an unmatched side
- `sort(by, descending=None)` - SortedView over the joined rows (same
  arguments as `Table.sort`)
- `group_by(by, agg)` - AggregateView over the joined rows (same arguments as
  `Table.group_by`)

Views chained on a join (including further `.sort()`/`.group_by()` on the
results) register for `tick()` on both joined tables, after the join. Tick the
table you mutated: either table's `tick()` updates the join and its chain. An
explicit `JoinView` registers itself the first time a view is chained on it.
Registries hold weak references, so keep the chained views you use alive.

**Notes:**
- Right table columns are prefixed with `"right_"` to avoid conflicts. If
  the prefixed name is already taken, the prefix is applied again
- NULL values in join keys don't match (SQL semantics)
- Float keys: NaN never matches; `-0.0` matches `0.0`
- Key counts must match between left and right
- Key types must match, except that `INT32` and `INT64` keys compare by
  value. Any other mismatch (for example `FLOAT32` with `FLOAT64`, or `INT32`
  with `STRING`) raises `ValueError`

### JoinType

Enum for join types:
- `JoinType.LEFT` - All rows from left, matched from right
- `JoinType.INNER` - Only rows that match in both tables
- `JoinType.RIGHT` - All rows from right, matched from left
- `JoinType.FULL` - All rows from both tables (full outer join)

### SortOrder, SortKey, and SortedView

```python
key = livetable.SortKey.ascending("name")
key = livetable.SortKey.descending("score", nulls_first=False)
view = livetable.SortedView("ranked", table, [key])
```

`SortOrder.ASCENDING` and `SortOrder.DESCENDING` are available for the explicit
`SortKey(column, order, nulls_first=False)` constructor.

**SortedView methods:**
- `len()`, `is_empty()`, and `name()`
- `get_row(index)`, `get_value(row, column)`, indexing, slicing, and iteration
- `get_parent_index(view_index)` - Map sorted position to parent position
- `group_by(by, agg) -> AggregateView` - Group sorted rows; `by` is a column name
  or list, and `agg` contains `(result_name, source_column, function_string)` tuples,
  using the same functions as `Table.group_by()`. The sort and its new child are
  registered once each, parent first, for root `tick()` propagation. This also
  registers a sort created with the explicit constructor (normally manual-sync).
- `sync() -> bool` - Incremental synchronization when possible
- `refresh()` - Full rebuild

`sync()` returns true when it applies a non-sort cell edit too, not only when
the permutation changes. Equal sort keys preserve parent order, including
`-0.0` and `0.0` ties. Float NaNs compare equal to each other and sort after
numbers ascending, before numbers descending; NULL placement is independent.
The simplified `.sort()` API keeps its NULL-first default; explicit
`SortKey` constructors default to NULL last.

```python
ranked = table.filter(lambda r: r["amount"] >= 100).sort("amount", descending=True)
totals = ranked.group_by("region", agg=[("total", "amount", "sum")])
table.tick()  # filter -> sort -> group
```

### AggregateFunction

Enum for aggregation types:
- `AggregateFunction.SUM` - Sum of numeric values
- `AggregateFunction.COUNT` - Count of non-NULL values
- `AggregateFunction.AVG` - Average of numeric values
- `AggregateFunction.MIN` - Minimum numeric value
- `AggregateFunction.MAX` - Maximum numeric value
- `AggregateFunction.MEDIAN` - Median value (equivalent to PERCENTILE(0.5))
- `AggregateFunction.PERCENTILE(p)` - Percentile value (p in 0.0..1.0, uses linear interpolation)

### AggregateView

```text
AggregateView(
    name: str,
    table: Table,
    group_by: list[str],
    aggregations: list[tuple[str, str, AggregateFunction]]
)
```

GROUP BY view with aggregations.

**Parameters:**
- `name`: View name
- `table`: Source table
- `group_by`: List of columns to group by
- `aggregations`: List of `(result_column, source_column, function)` tuples

**Methods:**
- `len()` - Number of groups
- `get_row(index: int) -> dict` - Get group row with aggregated values
- `view[index]` - Same as `get_row(index)` (indexing support)
- `get_value(row: int, column: str)` - Get single value
- `column_names()` - All columns (group-by + result columns)
- `sync()` - Incremental update after table changes
- `refresh()` - Full rebuild

## Performance

The Rust core avoids Python object overhead internally, but end-to-end results
depend on workload and binding costs. Run the checked-in benchmarks and see
[Performance and Benchmarking](PERFORMANCE_COMPARISON.md); no fixed speedup is
guaranteed.

## Complete Example

See [examples/test_python_bindings.py](../examples/test_python_bindings.py) for
a compact feature demonstration. The pytest suite under `tests/python/` is the
authoritative behavioral coverage.

```bash
python3 examples/test_python_bindings.py
```

## Building from Source

### Prerequisites

- Rust (install from https://rustup.rs)
- Python 3.8+
- maturin

### Build Steps

```bash
# From the repository root
cd impl

# Install maturin
pip install maturin

# Build release wheel
env PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 maturin build --release

# Install
pip install target/wheels/livetable-*.whl

# Or for development (requires virtualenv)
python3 -m venv .venv
source .venv/bin/activate
env PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 maturin develop
```

### ABI forward compatibility

Use the forward-compatibility flag for local Python versions newer than the
PyO3 version's maximum recognized interpreter:

```bash
env PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 maturin build --release
```

## Implementation Details

- **Language**: Rust with PyO3 bindings
- **PyO3 version**: 0.22
- **Rust features**: `Rc<RefCell<>>` for shared ownership, type-safe conversions

## Troubleshooting

### Type Errors

Make sure you're using the correct types. This fragment assumes a schema with
only `id: INT32` and `score: FLOAT64`:

```python
# ✓ Correct
table.append_row({"id": 1, "score": 95.5})

# ✗ Wrong - will fail if id is INT32
table.append_row({"id": "1", "score": 95.5})
```

### NULL Values

Use Python `None` for NULL values in nullable columns. This fragment assumes a
schema with only non-nullable `id: INT32` and nullable `age: INT32`:

```python
# ✓ Correct
table.append_row({"id": 1, "age": None})

# Check for None
row = table.get_row(0)
if row.get("age") is not None:
    print(f"Age: {row['age']}")
```

### Join Column Naming

Right table columns are prefixed with `"right_"`:

```python
row = joined.get_row(0)
user_id = row["id"]              # From left table
order_id = row["right_order_id"] # From right table (prefixed!)
amount = row["right_amount"]     # From right table (prefixed!)
```

## Implemented additions

- [x] ~~GroupBy/Aggregation support~~ ✅ **DONE!**
- [x] ~~CSV/JSON Serialization~~ ✅ **DONE!**
- [x] ~~Iterator protocol support~~ ✅ **DONE!**
- [x] ~~Pandas DataFrame interop~~ ✅ **DONE!**
- [x] ~~Bulk operations (append_rows)~~ ✅ **DONE!**
- [x] ~~Multi-column joins~~ ✅ **DONE!**
- [x] ~~Expression-based filtering~~ ✅ **DONE!**
- [x] ~~Simplified API (sort, join, group_by)~~ ✅ **DONE!**
- [x] ~~Storage hints (fast_reads/fast_updates)~~ ✅ **DONE!**
- [x] ~~Percentile/Median aggregations (P25, P50, P75, P90, P95, P99)~~ ✅ **DONE!**
- [x] ~~RIGHT and FULL OUTER joins~~ ✅ **DONE!**
- [x] Shared Rust/Python filter replay for bounded mixed batches
- [x] Native-width column buffers, packed NULL masks, and ID-only interned strings
- [x] Sorted-coordinate replay and `SortedView.group_by()` chaining
- [x] Batched aggregate index remapping for sorted row moves

Current project-level gaps include persistence, parallel view execution, SQL
query planning, and a published API compatibility policy. Pipeline delta
delivery is implemented for base/filter/sort/group nodes; stable derived-row
identity remains planned. The optional WebSocket server is documented in
[WEBSOCKET_PROTOCOL.md](WEBSOCKET_PROTOCOL.md).

## Contributing

See the [test guide](../tests/README.md) for local and CI checks, and keep this
reference, the [README](../README.md), and relevant protocol/contract docs in
sync with API changes.

## License

MIT

---

**Built with ❤️ using Rust and PyO3**
