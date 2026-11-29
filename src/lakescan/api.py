# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false
# pyright: reportUnknownVariableType=false
# pyarrow is only partly typed. See docs/adr/0001-typing-pyarrow.md.
"""The scan API. For now it reads one local Parquet file."""

from collections.abc import Generator, Iterator, Sequence
from contextlib import contextmanager
from os import PathLike, fspath

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from lakescan.errors import InvalidRequestError, SchemaError


class Scan:
    """A lazy scan of one local Parquet file.

    Creating a Scan reads nothing. Each call to `to_reader` reads the file again.
    A missing or unreadable file raises the error from the operating system or pyarrow.
    """

    def __init__(self, path: str | PathLike[str], *, columns: Sequence[str] | None = None) -> None:
        self._path = fspath(path)
        self._columns = None if columns is None else _checked_columns(columns)

    @property
    def schema(self) -> pa.Schema:
        """The schema of the output. Reads the file's footer, but no data."""
        with _open_parquet(self._path) as parquet:
            return _output_schema(parquet.schema_arrow, self._columns)

    def to_reader(self) -> pa.RecordBatchReader:
        """A new stream of record batches. Data is read as the stream is consumed."""
        return pa.RecordBatchReader.from_batches(self.schema, self._batches())

    def _batches(self) -> Iterator[pa.RecordBatch]:
        columns = None if self._columns is None else list(self._columns)
        with _open_parquet(self._path) as parquet:
            for batch in parquet.iter_batches(columns=columns):
                # pyarrow can return more than was asked for when names contain dots.
                yield batch if columns is None else batch.select(columns)


@contextmanager
def _open_parquet(path: str) -> Generator[pq.ParquetFile, None, None]:
    # Closing a ParquetFile doesn't close a file we opened, so close the file ourselves.
    with pafs.LocalFileSystem().open_input_file(path) as source:
        yield pq.ParquetFile(source)


def _checked_columns(columns: Sequence[str]) -> tuple[str, ...]:
    """Check what can be checked without reading anything."""
    # A str is a Sequence[str] of its characters, so the type checker accepts it.
    if isinstance(columns, str):
        raise InvalidRequestError(f"columns must be a list of names, not the string {columns!r}")
    names = tuple(columns)
    if not names:
        raise InvalidRequestError("columns is empty; use None to read every column")
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise InvalidRequestError(f"columns listed more than once: {repeated}")
    return names


def _output_schema(file_schema: pa.Schema, columns: tuple[str, ...] | None) -> pa.Schema:
    """The requested fields in the requested order."""
    if columns is None:
        return file_schema
    fields = [file_schema.field(_field_index(file_schema, name)) for name in columns]
    # The stubs reject the type of pyarrow's own metadata. A test covers this line.
    return pa.schema(fields, metadata=file_schema.metadata)  # pyright: ignore[reportArgumentType]


def _field_index(schema: pa.Schema, name: str) -> int:
    """The position of the one top-level field with this name.

    pyarrow silently ignores unknown names when reading, so they must be rejected here.
    """
    matches = schema.get_all_field_indices(name)
    if not matches:
        raise SchemaError(f"unknown column {name!r}; the file has {schema.names}")
    if len(matches) > 1:
        raise SchemaError(f"column name {name!r} is ambiguous; the file has it more than once")
    return matches[0]
