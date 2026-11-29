# lakescan design

Nov 29, 2026 · @Felix

A living document. It changes in the same pull request as the behaviour it describes.

*(test)* marks library behaviour that hasn't been verified yet.

## Summary

lakescan is a Python library for learning how lakehouse file and table formats work, by building the read, write and maintenance operations that query and AI engines perform on them. It's built to production standards: exact results, typed contracts and tests that compare it with established libraries.

The first usable release (0.1.0) is a Parquet scanner. It takes columns, a filter and a limit, avoids data that metadata proves it doesn't need, and returns exact results as Arrow record batches.

The decisions:

- **Results are exact.** Readers may prune loosely. The core always re-applies the filter, so pandas users get correct rows with no engine behind them.
- **Arrow out, always.** One stream type, exposed through `__arrow_c_stream__`, so pandas, Polars and DuckDB consume it with no lakescan-specific code.
- **Our own small expression language.** Five node types, plain dataclasses. Pruning code needs to read them, and pyarrow expressions cannot be inspected from Python.
- **The format is a plugin.** Readers register by name. Parquet is the default.
- **Python first, Rust-ready.** Everything a reader receives is plain values. Everything it returns is plain values or Arrow. A Rust reader can then replace a Python one behind the same name.

**Not in 0.1.0, but planned:** writes, table formats (Delta Lake, Iceberg), parallel reads, schema evolution, page-level pruning.

**Not planned:** joins, general aggregation and SQL, which belong to query engines. lakescan feeds those engines. Answering `count`, `min` and `max` from metadata is planned, because it's a storage-layer optimization.

**Not a goal:** a cross-engine scan standard.

## Architecture at a glance

```mermaid
flowchart TB
    C["Consumers: pyarrow, pandas, Polars, DuckDB"]
    A["Scan API: scan, explain, Arrow C stream"]
    X["Core: validate, bind, execute, re-filter, project, limit"]
    P{{"FormatReader protocol: plain values in, plan and Arrow out"}}
    T["Table readers (0.4.0+): Delta, Iceberg<br/>snapshot to files, stats, deletes"]
    R["Parquet planning and reading"]
    O["Lance, Vortex (0.8.0)"]
    N["lakescan-native, Rust (0.9.0)"]
    S[("Storage: local, S3, MinIO")]
    C -->|Arrow| A --> X --> P
    P --> T --> R --> S
    P --> R
    P --> O --> S
    P --> N --> S
```

The protocol is the one boundary that matters: everything above it is format-agnostic, and everything below it is specific to a format or an implementation.

Table readers implement the same protocol as file readers. They decide *which files* make up a table, then reuse Parquet planning and reading. So the Parquet code accepts a list of files and never assumes that it did the listing.

## Core types

Everything that crosses a boundary is a frozen dataclass of plain values. That keeps it hashable, easy to test, and serialisable to a dict, which is how it will later cross into Rust.

### The expression language

Five node types cover v0.1.0. Users build them with operators; readers and the core inspect them with `match`.

```python
# lakescan/expr.py  (never imports pyarrow)
Scalar = bool | int | float | str | bytes | date | datetime | Decimal
Op = Literal["==", "!=", "<", "<=", ">", ">="]

class _Node:                      # provides &, | and __bool__
    ...

@dataclass(frozen=True)
class Cmp(_Node):
    col: str
    op: Op
    value: Scalar

@dataclass(frozen=True)
class In(_Node):
    col: str
    values: tuple[Scalar, ...]

@dataclass(frozen=True)
class IsNull(_Node):
    col: str
    negated: bool = False

@dataclass(frozen=True)
class And(_Node):
    items: tuple["Expr", ...]

@dataclass(frozen=True)
class Or(_Node):
    items: tuple["Expr", ...]

Expr = Cmp | In | IsNull | And | Or

# builder:  (col("latency_ms") > 2000) & col("agent").isin(["a", "b"])
def columns(e: Expr) -> set[str]: ...                        # expr.py: columns a filter needs
def bind(e: Expr, schema: pa.Schema) -> Expr: ...            # bind.py: check and convert literals
def to_pyarrow(e: Expr) -> pc.Expression: ...                # compile.py: re-applied on batches
def might_match(e: Expr, stats: ColumnStats) -> bool: ...    # pruning.py: False = provably no rows
```

`NOT`, arithmetic and functions are left out on purpose. Each one makes pruning harder to get right, and none is needed to learn the scan path.

`col(name)` returns a `Column` builder. `Column` isn't an expression node: only its comparisons, `isin`, `is_null` and `is_not_null` produce nodes.

**Rejected when built:**

- Using an expression or `Column` as a boolean. Without this, `a and b` and `1 < col("x") < 5` silently drop half the filter.
- `None` as a literal, including inside `isin`. Use `is_null()`.
- NaN as a literal.
- Empty `isin`, `And` or `Or`.
- A non-scalar literal, such as another column.

### Binding

Before planning, `bind` checks the filter against the schema and converts each literal to its column's kind. Pruning and filtering both receive this bound filter. A conversion must never change the value.

| Column type | Accepted literals |
| --- | --- |
| bool | `bool` |
| integers | `int` in range, or a `float` with no fractional part. `bool` is rejected |
| floats | `float`, or an `int` that float64 holds exactly. Comparison is in float64, and the literal is never narrowed to float32 |
| decimal | `Decimal` or `int` that fits the precision and scale. `float` is rejected |
| string | `str` |
| binary | `bytes` |
| date | `date`. `datetime` is rejected, although Python makes it a subclass of `date` |
| timestamp | `datetime` with matching timezone awareness, exact in the column's unit |

In 0.1.0 only top-level columns of these types can be filtered.

### Meaning of a filter

- A row is returned only when the filter is true.
- A comparison or `isin` on null is unknown. With no `NOT`, an unknown result never returns a row by itself, but `true OR unknown` must still be true *(test: the compiled pyarrow `|`)*.
- Floats follow IEEE 754: every comparison with NaN is false except `!=`, which is true. NaN isn't null *(test pyarrow)*. Other engines may order NaN differently, and the parity suite lists those differences.

### Request and plan

```python
# lakescan/request.py  (never imports pyarrow)
@dataclass(frozen=True)
class DataSource:
    uri: str
    storage_options: tuple[tuple[str, str], ...] = field(default=(), repr=False)

@dataclass(frozen=True)
class ScanRequest:
    columns: tuple[str, ...] | None = None   # None = all; () and duplicates are invalid
    filter: Expr | None = None
    limit: int | None = None                 # >= 0; 0 returns the schema and no rows
    batch_size: int = 65_536                 # >= 1; a maximum, not a guarantee

@dataclass(frozen=True)
class ReadUnit:
    path: str
    parts: tuple[int, ...] | None = None     # row groups (Parquet), fragments (Lance)
                                             # None = whole file; () is invalid
    est_bytes: int | None = None

@dataclass(frozen=True)
class ScanPlan:
    units: tuple[ReadUnit, ...]
    files_total: int
    parts_total: int
    parts_skipped: int
    bytes_total: int | None        # requested + filter columns, every part, from metadata
    bytes_planned: int | None      # requested + filter columns, kept parts only
    notes: tuple[str, ...] = ()    # e.g. "row group 4 has no stats, kept"
```

`bytes_total` and `bytes_planned` are **compressed column-chunk bytes for the requested and filter columns**. They exclude footers and any extra bytes from merging nearby reads.

**Secrets.** `storage_options` can hold credentials. They never appear in `repr`, error messages, plans or test fixtures. lakescan defines the option names, so Python and Rust readers interpret them the same way.

### Wire format

Requests, units and plans have `to_dict` and `from_dict`. The top-level object has `"version": 1`. Literals carry a type tag, because JSON has no date, decimal or bytes type. Python's `bool` is a subclass of `int`, and `datetime` of `date`, so the encoder checks the subclass first.

```json
{"version": 1, "columns": ["agent"], "limit": null, "batch_size": 65536,
 "filter": {"type": "cmp", "col": "latency_ms", "op": ">",
            "value": {"type": "int", "value": 2000}}}
```

Tags: `bool`, `int` (from -2^63 to 2^64-1), `float` (infinities as the strings `"inf"` and `"-inf"`), `str`, `bytes` (base64), `date` and `datetime` (ISO 8601, with an offset if aware), `decimal` (string). Golden JSON files under `tests/golden/` pin this format.

### Errors and metrics

All lakescan errors derive from `LakescanError`: `InvalidRequestError`, `SchemaError`, `FormatError` and `UnsupportedError`. Each is added when first needed.

Each run creates its own `ScanMetrics`. `Scan.last_metrics` returns those of the most recently finished run.

## The FormatReader protocol

A `Format` describes how to find and open a kind of dataset. A `FormatReader` is one opened dataset: it plans from metadata and reads planned units into Arrow batches. A reader is opened from a `DataSource`, which names a dataset URI rather than a single file, because Lance datasets are directories with versions. For Parquet, opening lists the files and passes them to the reader.

```python
# lakescan/formats/base.py
class FormatReader(Protocol):          # one opened dataset
    def schema(self) -> pa.Schema: ...
    def plan(self, request: ScanRequest) -> ScanPlan: ...                   # metadata only
    def read(self, unit: ReadUnit, request: ScanRequest) -> Iterator[pa.RecordBatch]: ...

@dataclass(frozen=True)
class Format:                          # how to find and open one
    name: str
    detect: Callable[[DataSource], bool]
    open_reader: Callable[[DataSource], FormatReader]
    priority: int = 0                  # higher is tried first
    # writer: added in 0.2.0
```

The contract every reader keeps:

1. `plan()` reads metadata only, never data pages.
2. `read()` returns at least the requested and filter columns. It may return rows that don't match. The core trims the extras.
3. `read()` returns rows from the planned parts only, in file order, so `limit` is deterministic.
4. Units are independent, so they can later be read in parallel without changing readers.
5. Missing statistics never raise. The part is kept and the plan gets a note.
6. Closing the iterator early releases open files.

The core always re-applies the filter and the limit. A later release may let a reader declare exact filtering, once a conformance suite proves that its results match. New operations such as random `take` or time travel arrive as separate optional protocols.

### Parquet on pyarrow (v0.1.0)

```python
class ParquetReader:
    def __init__(self, files: Sequence[str], filesystem: pafs.FileSystem) -> None:
        ...                      # takes a file list: table readers reuse this

    def plan(self, request: ScanRequest) -> ScanPlan:
        needed = self._needed_columns(request)        # requested + filter columns
        units, notes = [], []
        parts_total = parts_skipped = bytes_total = bytes_planned = 0
        for path in self._files:
            metadata = self._metadata(path)           # footer only, cached
            keep = []
            for index in range(metadata.num_row_groups):
                group = metadata.row_group(index)
                size = sum(group.column(leaf).total_compressed_size
                           for name in needed
                           for leaf in self._leaves[name])
                parts_total += 1
                bytes_total += size
                stats = RowGroupStats(group, self._leaves, notes)
                if request.filter is None or might_match(request.filter, stats):
                    keep.append(index)
                    bytes_planned += size
                else:
                    parts_skipped += 1
            if keep:
                units.append(ReadUnit(path, tuple(keep)))
        return ScanPlan(tuple(units), len(self._files), parts_total, parts_skipped,
                        bytes_total, bytes_planned, tuple(notes))

    def read(self, unit: ReadUnit, request: ScanRequest) -> Iterator[pa.RecordBatch]:
        metadata = self._metadata(unit.path)
        parts = range(metadata.num_row_groups) if unit.parts is None else unit.parts
        with self._fs.open_input_file(unit.path) as source:
            parquet = pq.ParquetFile(source, metadata=metadata, pre_buffer=True)
            yield from parquet.iter_batches(
                batch_size=request.batch_size,
                row_groups=list(parts),
                columns=self._needed_columns(request),
            )
```

Parquet stores **leaf** columns, so a struct field occupies several. `_leaves` maps each top-level field to its leaf indices, built once by walking the schema. Tests cover a struct, a list, and a flat column whose name contains a dot. On pyarrow 26.0.1, `iter_batches` given a flat column `a.b` also returns field `b` of a struct `a`, and it silently ignores unknown names. So the reader validates names first and re-selects the exact columns from each batch. The extra field is still read, which byte estimates must account for.

`RowGroupStats` wraps `group.column(leaf).statistics` and returns min, max and null count per column. Whatever is unavailable is reported as unknown and recorded as a note.

### How each format fills the protocol

|  | Parquet (v0.1.0) | Lance (v0.8.0) | Vortex (v0.8.0) |
| --- | --- | --- | --- |
| Library | `pyarrow.parquet` | `pylance` | `vortex-data` |
| Detects | `.parquet` files | dataset directory with `_versions/` | `.vortex` files |
| Read unit | file + row groups | fragment | file |
| `plan()` | our pruning on footer stats | lists fragments | lists files |
| `read()` | `ParquetFile.iter_batches` | fragment `to_batches(columns, filter)` | `vortex.open(path).scan(columns, expr).to_arrow()` |
| Filtering inside the reader | prunes row groups only | filters rows itself | filters rows itself |
| What `explain()` can show | files, row groups, bytes | fragments | files |

Lance and Vortex prune inside their own scanners, so lakescan sees less of their decisions. That is expected: their readers only translate the request. The core still re-applies the filter. The Lance and Vortex rows are to be checked against their docs at implementation time, since both Python APIs are still changing. Vortex also needs a `to_vortex(expr)` converter, the same shape as `to_pyarrow`.

## Supported operations in v0.1.0

Four operations, each with one rule the core enforces regardless of format.

| Operation | What the reader does | What the core guarantees |
| --- | --- | --- |
| Projection | reads requested + filter columns | output has exactly the requested columns, in the requested order; unknown names fail before any data is read |
| Filter | skips parts its metadata rules out | every returned row matches; always re-applied in 0.1.0 |
| Limit | nothing in 0.1.0 | at most N rows, the first N in plan order (file, then row group); applied after the filter; the core stops reading |
| Explain | fills `ScanPlan` from metadata | `scan.explain()` never reads data pages |

### The executor, in order

1. Select the `Format` and open a reader.
2. Validate the requested columns and bind the filter. This fixes the output schema before any data is read.
3. `plan = reader.plan(request)`, using the bound filter.
4. For each unit: read batches, apply the filter, select the requested columns in order, and drop empty batches.
5. At the limit, slice the last batch, close the reader's iterator and stop.

Each run records rows read, rows returned and batches. `rows_read` counts rows the reader gave the core, which can differ from rows decoded inside a library. `rows_returned` counts rows given to the consumer.

### Pruning rules (`might_match`)

A part is skipped only when its statistics prove no row can match. Anything uncertain is kept.

- `col > v` skips when max ≤ v; `>=` when max < v; `<` when min ≥ v; `<=` when min > v.
- `col == v` skips when v < min or v > max. `col != v` skips only when min = max = v.
- `isin(values)` skips when every value is outside \[min, max\].
- `is_null` skips when the null count is 0. `is_not_null` skips when every value is null.
- Any comparison skips a part where every value is null, because nulls never match.
- `And` skips if any child skips. `Or` skips only if every child skips.
- Missing stats, or `has_min_max` false: keep the part and add a note. The all-null rule below is the exception.

Rules assume only that `min <= every non-null, non-NaN value <= max`. That also holds when a writer stores shortened string bounds.

- **Floats:** `!=` is never pruned, because NaN can be missing from min and max yet matches `!=`. If min or max is itself NaN, treat the bounds as missing.
- **Unknown null count:** keep the part for null checks. Comparisons can still use min and max.
- **All-null part:** the null count equals the row group's row count. Check this before requiring min and max, which may be absent here.
- **Nanosecond timestamps:** Python's `datetime` stops at microseconds, so a converted maximum could round down and skip a matching row. Compare the raw integers, or treat the bounds as missing *(test what pyarrow returns)*.
- **Anything else** (INT96, unsupported types, missing bounds): keep the part.
- **Notes:** whatever supplies the statistics records each question it couldn't answer. The plan reports these as notes, and `might_match` still returns `bool`.
- **Binding:** literals are already bound. Pruning never casts.

Each edge case gets its own test.

## The scan API and engine interfaces

One function, one lazy object. No data is read until something consumes the stream.

```python
import lakescan as ls
from lakescan import col

scan = ls.scan(
    "s3://lab/traces/",                      # a file, a directory, or a dataset URI
    columns=["agent", "latency_ms"],
    filter=(col("latency_ms") > 2000) & col("agent").isin(["a", "b"]),
    limit=10_000,
    batch_size=65_536,
    format=None,                             # None = detect; "parquet" | "lance" | "vortex"
    storage_options=None,                    # Mapping[str, str]
)

scan.schema         # output schema
scan.explain()      # ScanPlan, metadata only
scan.to_reader()    # pa.RecordBatchReader
scan.last_metrics   # rows read, rows returned, batches, from the last finished run
```

`Scan.__arrow_c_stream__(requested_schema: object | None = None)` builds a fresh reader on every call, so a `Scan` can be consumed more than once. Each consumption starts a new run and re-runs the plan. A later run can see files that changed in between.

Relative paths and Windows drive paths work. lakescan normalizes them before creating a filesystem *(test `from_uri`)*.

### Engines

These are intended integrations. Each row counts as verified only when an engine test covers it, with the minimum library version recorded.

| Consumer | How | Note |
| --- | --- | --- |
| pyarrow | `pa.table(scan)` or `scan.to_reader()` | PyCapsule stream |
| pandas | `pa.table(scan).to_pandas()` | pass `types_mapper=pd.ArrowDtype` to keep Arrow types |
| Polars | `pl.DataFrame(scan)` | needs a Polars version with PyCapsule support; else `pl.from_arrow(pa.table(scan))` |
| DuckDB | `r = scan.to_reader()` then `duckdb.sql("select ... from r")` | DuckDB does not push filters into lakescan in v0.1.0; pass them to `ls.scan` |
| Polars lazy | IO plugin via `register_io_source` | v0.7.0: Polars hands lakescan its columns and predicate |

### Directory scans

- **Discovery:** `fs.get_file_info(FileSelector(path, recursive=True))`, keeping files that match the format. Names starting with `_` or `.` are ignored **below** the scan root, as pyarrow datasets do (`_SUCCESS`, `.crc`). The root's own path doesn't count.
- **Table directories are refused.** A root containing `_delta_log/`, or Iceberg's `metadata/*.metadata.json`, raises `UnsupportedError` until that table reader exists, even with `format="parquet"`. Reading every Parquet file there could return removed or replaced rows. Limitation: a scan that starts at a subfolder of a table isn't detected.
- **Order:** files sorted by path, row groups in file order. Plan order is deterministic, so `limit` is too.
- **Schema:** v0.1.0 requires every file to have the same schema, ignoring metadata. A mismatch fails and names the first differing file. Schema evolution comes later.
- **Empty directory:** an error.
- **Footers:** read once per file per run and cached.
- **One format per scan:** a directory with mixed formats fails.

### Format selection

An explicit `format=` wins. Otherwise each registered `Format`'s `detect()` runs, in `priority` order. A format that checks for a dataset directory, such as Lance, ranks above those that match file extensions. No match fails with the list of registered formats.

Parquet is registered explicitly. Entry points are added when the first separately installed reader needs them. A `(format, impl)` registry key allows two implementations of one format. The core never imports an optional format library until that format is used.

## Writes (v0.2.0)

Writes come right after the first usable release because the writer decides what any reader can later skip. One function mirrors `scan`: it takes any Arrow stream, writes a file, and reports what it wrote.

```python
result = ls.write(
    data,                          # anything with __arrow_c_stream__: pa.Table, pl.DataFrame, a Scan
    "s3://lab/traces_sorted/part-0.parquet",
    format="parquet",
    sort_by=["agent", "latency_ms"],
    row_group_size=128_000,        # rows per row group
    compression="zstd",
    mode="error",                  # "error" | "overwrite"
)
result.rows, result.row_groups, result.bytes
```

Because a `Scan` is a stream, rewriting a dataset with a better layout is one line: `ls.write(ls.scan(src), dst, sort_by=[...])`. Running `explain()` on both copies shows how much more the sorted one skips. That comparison is the learning payoff.

```python
# lakescan/formats/base.py
class FormatWriter(Protocol):
    def write(self, data: pa.RecordBatchReader, destination: DataSource,
              options: WriteOptions) -> WriteResult: ...

FormatOption = bool | int | str

@dataclass(frozen=True)
class WriteOptions:
    sort_by: tuple[str, ...] = ()
    row_group_size: int = 128_000
    compression: str = "zstd"
    mode: Literal["error", "overwrite"] = "error"
    format_options: tuple[tuple[str, FormatOption], ...] = ()   # passed through, e.g. write_page_index
```

`ls.write` accepts an ordinary mapping for `format_options` and converts it.

The Parquet writer uses `pq.ParquetWriter` with statistics on, one file per call. Lance and Vortex writers arrive with their readers in 0.8.0 and call `lance.write_dataset` and `vortex.io.write`.

Limits, stated up front:

- `sort_by` sorts in memory, so data and the sort must fit in RAM. lakescan documents this limit and doesn't promise a clean error when memory runs out. An external sort comes later if needed.
- `mode="error"` checks that the target doesn't exist. The check alone doesn't stop two concurrent writers. Safe commits arrive with table writes.
- No append and no transactions. A write is one file; anything multi-file is not atomic. That is the job of Iceberg and Delta.
- The test corpus stays written by pyarrow, never by lakescan, so the reader is never only tested against its own writer.

Two suites gate it. **round-trip:** write with lakescan, read back with pyarrow and Polars, and require equal data and schema, plus statistics and the requested row-group sizes in the footer. **layout:** write the same data unsorted and sorted, and require the sorted copy to skip strictly more row groups for a range filter.

### Naming

Keep `FormatReader` and `FormatWriter`. They say exactly what they do, and they register together as one entry, a `Format`, where the writer is optional. The alternatives each carry the wrong meaning:

- **Source / Sink:** stream-processing terms, and Vortex already calls its scan abstraction `Source`, which would blur the comparison this series draws.
- **Driver:** implies databases and connections, which is ADBC's meaning.
- **Codec:** means compression.
- **Backend:** too vague to tell a reader what the class does.

## Repository layout

Python 3.11 to 3.14. Development uses 3.11.

One module per concept, with readers isolated under `formats/` so optional dependencies never leak into the core.

```text
lakescan/
  pyproject.toml
  LICENSE, README.md, CHANGELOG.md
  uv.lock, .python-version, .pre-commit-config.yaml
  .github/
    workflows/ci.yml
    workflows/release.yml
    dependabot.yml
  docs/
    design.md                 # this document
    adr/                      # decision records
    notes/                    # learning notes
  src/lakescan/
    __init__.py               # scan(), col()
    py.typed
    api.py                    # Scan: schema, explain, to_reader, __arrow_c_stream__
    errors.py                 # LakescanError and subclasses
    expr.py                   # Expr nodes, builder, columns
    bind.py                   # check a filter against a schema, convert literals
    compile.py                # to_pyarrow
    pruning.py                # might_match
    request.py                # DataSource, ScanRequest, ReadUnit, ScanPlan, ScanMetrics
    executor.py               # plan -> read -> re-filter -> project -> limit
    registry.py               # (format, impl) registry, detect(), format selection
    io.py                     # filesystem from DataSource, directory discovery, footer cache
    formats/
      base.py                 # FormatReader protocol, Format
      parquet.py              # pyarrow.parquet, built in
      lance.py                # optional, imports pylance lazily
      vortex.py               # optional, imports vortex lazily
  tests/
    corpus.py                 # builds fixture files with known layouts
    reference.py              # pure-Python filter oracle
    golden/                   # wire-format JSON
    test_expr.py
    test_pruning.py
    test_parity.py            # vs pyarrow.dataset and polars.scan_parquet
    test_properties.py        # hypothesis: random data + random filters
    test_engines.py           # pandas, Polars, DuckDB consume a Scan
    test_minio.py             # marked: needs the MinIO container
  compose.yaml                # MinIO for object-storage tests
```

The tree shows the destination. Each file is added when its feature is built. Development tools are uv dependency groups, not published extras. An extra such as `lakescan[lance]` is added when its feature ships. Ruff restricts which modules may import pyarrow.

The test corpus is generated, not committed. `corpus.py` writes files with deliberate layouts: sorted and unsorted columns, several row groups, nulls, all-null row groups, missing statistics, timestamps, decimals, strings, and floats with NaN. Each one exists to exercise a pruning rule above.

## The Rust seam

Rust replaces a reader, not the API. It ships as a separate distribution, `lakescan-native`, built with PyO3 and maturin from `rust/` in this repository. `lakescan` stays pure Python, so its build and release pipeline don't change.

What crosses the boundary:

- **In:** `DataSource`, `ScanRequest` (bound filter) and `ReadUnit`, as plain values in the wire format.
- **Out:** `ScanPlan` as plain values, the schema through the Arrow C schema interface, and batches as an Arrow C stream. pyarrow imports the stream with no copy.
- **Shared checks:** Rust tests decode the same golden JSON files. The parity suite runs against both implementations.
- **Errors:** Rust errors map to the `LakescanError` classes.
- **Selection:** `lakescan-native` registers through an entry point. `impl=` on `ls.scan` picks it. pyarrow stays the default until the native reader passes parity.
- **Stack:** PyO3 and maturin, the arrow-rs `parquet` crate, and `object_store` for S3 and MinIO.

Rules that keep the seam clean from day one:

1. `ScanRequest`, `ScanPlan` and `Expr` hold plain values only, never pyarrow objects.
2. Readers never call the executor, and the executor never reaches into reader internals.
3. `explain()` is built from `ScanPlan` alone, so any reader can feed it.

What the Rust reader adds is what pyarrow cannot do from Python: page-index pruning, bloom filters, and late materialization through `RowFilter` and `RowSelection`. These claims about pyarrow are to be rechecked at 0.9.0. With `RowFilter` the reader could later declare exact filtering, and the core would stop re-filtering. Moving the executor itself into Rust is a later decision, made only if profiling shows Python orchestration costs real time.

## Roadmap vs test suites

A version ships only when its new suites pass and every earlier suite stays green. The parity suite is the contract: it only grows, and each new format or implementation is added to it as a parameter.

| Version | Scope | Suites added |
| --- | --- | --- |
| 0.0.1 | scan one local file with column selection; claims the name | package, api |
| 0.0.2 | `explain()`: row groups and bytes | planning |
| 0.0.3 | exact filtering, no pruning | expr, bind, wire format |
| 0.0.4 | row-group pruning | pruning, properties |
| **0.1.0** | **first usable release:** limit, directories, S3/MinIO, engines | engines, parity, minio |
| 0.2.0 | Parquet writes | round-trip, layout |
| 0.3.0 | measured IO, Hive partitions, schema evolution (missing columns read as null), parallel reads, metadata aggregates, top-k | io-metrics, partition parity vs `pyarrow.dataset(partitioning="hive")` |
| 0.4.0 | Delta Lake reads | parity with `deltalake` |
| 0.5.0 | Iceberg reads and catalogs | parity with `pyiceberg` |
| 0.6.0 | table writes, Delta first | concurrency, interoperability |
| 0.7.0 | Polars IO plugin and `from_polars` converter, DataFusion `TableProvider` | pushdown |
| 0.8.0 | Lance and Vortex readers and writers, as extras; `take`, vector search | format parity |
| 0.9.0 | Rust Parquet reader: page index, bloom filters, `RowFilter` | implementation parity, benchmarks |
| 1.0.0 | `ls.scan`, `ls.write`, `FormatReader` and `FormatWriter` frozen | API compatibility |
| Later | Substrait import | defined when scoped |

Gates beyond passing suites:

- **0.0.1:** installs and scans one file correctly.
- **0.1.0:** no unlisted parity differences, and pruning never drops a matching row.
- **0.2.0:** pyarrow and Polars read back identical data, and sorted writes prune more.
- **0.3.0:** with read merging off, measured data bytes must not exceed `bytes_planned`. Footer bytes, and extra bytes with merging on, are reported separately.
- **0.7.0:** same rows as `scan_parquet`, with fewer row groups read.
- **0.8.0:** all formats return identical results on the same data.
- **0.9.0:** identical results, and Rust skips at least as much as pyarrow.
- **1.0.0:** table readers, Lance and Vortex fit the protocols without breaking changes.

### The suites

- **Reference oracle:** `tests/reference.py` evaluates a filter row by row in pure Python. It's the definition of correct. `pyarrow.dataset` shares compute code with lakescan, so agreeing with it alone proves less.
- **expr:** builder and its guards, `columns()`, and `to_pyarrow()` producing the same rows as the reference oracle.
- **pruning:** corpus files with known stats; asserts exactly which row groups each rule skips.
- **parity:** the same query through lakescan, `pyarrow.dataset` and `polars.scan_parquet`; rows compared after sorting, schemas compared exactly. Every accepted difference is listed with its reason. An unlisted difference fails.
- **properties:** hypothesis generates data and filters. Two invariants: lakescan equals the reference oracle's result, and no skipped part contains a matching row.
- **engines:** pandas, Polars and DuckDB each consume a `Scan`, twice, to prove it re-runs.
- **minio:** the parity suite against `s3://` paths in the MinIO container. Marked, so it runs in CI and on demand locally.

The properties suite matters most. The pruning rules are where a scanner silently returns wrong answers, and random inputs find the cases nobody writes by hand.
