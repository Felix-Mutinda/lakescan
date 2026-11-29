# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false
# pyright: reportUnknownVariableType=false
# pyarrow is only partly typed. See docs/adr/0001-typing-pyarrow.md.
"""Scanning one local Parquet file: column selection, laziness and errors."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakescan.api import Scan
from lakescan.errors import InvalidRequestError, SchemaError

TRACES = pa.table(
    {
        "agent": ["a", "b", "c", None, "e"],
        "latency_ms": [10, 2500, 40, 9000, 5],
        "ok": [True, False, True, False, True],
    }
)


@pytest.fixture
def traces(tmp_path: Path) -> Path:
    """A file written by pyarrow, never by lakescan, with three row groups."""
    path = tmp_path / "traces.parquet"
    pq.write_table(TRACES, path, row_group_size=2)
    return path


def read(scan: Scan) -> pa.Table:
    return scan.to_reader().read_all()


def test_reads_every_column_in_file_order(traces: Path) -> None:
    assert read(Scan(traces)).equals(TRACES)


def test_selects_columns_in_the_requested_order(traces: Path) -> None:
    scan = Scan(traces, columns=["latency_ms", "agent"])

    assert scan.schema.names == ["latency_ms", "agent"]
    assert read(scan).equals(TRACES.select(["latency_ms", "agent"]))


def test_selecting_columns_keeps_schema_metadata(tmp_path: Path) -> None:
    path = tmp_path / "meta.parquet"
    pq.write_table(TRACES.replace_schema_metadata({"owner": "lab"}), path)

    metadata = Scan(path, columns=["agent"]).schema.metadata

    assert metadata == {b"owner": b"lab"}


def test_accepts_a_relative_string_path(traces: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(traces.parent)

    assert read(Scan("traces.parquet")).equals(TRACES)


def test_a_file_with_no_rows_keeps_its_schema(tmp_path: Path) -> None:
    path = tmp_path / "empty.parquet"
    pq.write_table(TRACES.slice(0, 0), path)

    result = read(Scan(path, columns=["agent"]))

    assert result.num_rows == 0
    assert result.schema.names == ["agent"]


def test_creating_a_scan_reads_nothing(tmp_path: Path) -> None:
    scan = Scan(tmp_path / "missing.parquet")

    with pytest.raises(FileNotFoundError):
        _ = scan.schema


def test_data_is_read_only_when_the_reader_is_consumed(traces: Path) -> None:
    reader = Scan(traces).to_reader()
    traces.unlink()

    with pytest.raises(FileNotFoundError):
        reader.read_all()


def test_a_scan_can_be_consumed_twice(traces: Path) -> None:
    scan = Scan(traces)

    assert read(scan).equals(read(scan))


def test_later_changes_to_the_callers_list_have_no_effect(traces: Path) -> None:
    columns = ["agent"]
    scan = Scan(traces, columns=columns)

    columns.append("ok")

    assert scan.schema.names == ["agent"]


@pytest.mark.parametrize(
    ("columns", "message"),
    [
        ([], "empty"),
        (["agent", "agent"], "more than once"),
        ("agent", "not the string"),
    ],
    ids=["empty", "repeated", "bare-string"],
)
def test_rejects_a_malformed_column_list(traces: Path, columns: list[str], message: str) -> None:
    with pytest.raises(InvalidRequestError, match=message):
        Scan(traces, columns=columns)


def test_rejects_an_unknown_column_before_reading(traces: Path) -> None:
    # pyarrow on its own would silently drop the unknown name.
    scan = Scan(traces, columns=["agent", "latancy_ms"])

    with pytest.raises(SchemaError, match="latancy_ms"):
        scan.to_reader()


def test_a_dotted_name_returns_only_that_column(tmp_path: Path) -> None:
    # pyarrow also reads field "b" of the struct "a" when asked for the column "a.b".
    path = tmp_path / "dotted.parquet"
    pq.write_table(pa.table({"a": pa.array([{"b": 1}]), "a.b": ["flat"]}), path)

    result = read(Scan(path, columns=["a.b"]))

    assert result.to_pydict() == {"a.b": ["flat"]}


def test_rejects_a_name_that_matches_two_columns(tmp_path: Path) -> None:
    path = tmp_path / "twins.parquet"
    pq.write_table(pa.Table.from_arrays([pa.array([1]), pa.array([2])], names=["x", "x"]), path)

    with pytest.raises(SchemaError, match="ambiguous"):
        _ = Scan(path, columns=["x"]).schema
    assert read(Scan(path)).num_columns == 2
