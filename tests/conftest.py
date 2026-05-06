"""Shared pytest fixtures.

Provides helpers for building parquet files on disk from in-memory pyarrow
Tables/RecordBatches so tests can exercise the streaming converter against
real parquet IO without coupling to higher-level libraries like pandas.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

if TYPE_CHECKING:
    from collections.abc import Sequence


WriteParquet = Callable[..., Path]


@pytest.fixture
def write_parquet(tmp_path: Path) -> WriteParquet:
    """Return a helper that writes a pyarrow Table to a parquet file.

    The helper accepts either a pa.Table or a list of pa.RecordBatch (so tests
    can force multiple row groups). row_group_size controls how many rows go in
    each row group when writing a Table.
    """

    def _write(
        data: pa.Table | Sequence[pa.RecordBatch],
        *,
        name: str = "input.parquet",
        row_group_size: int | None = None,
        compression: str = "snappy",
    ) -> Path:
        path = tmp_path / name
        table = data if isinstance(data, pa.Table) else pa.Table.from_batches(list(data))
        kwargs: dict[str, object] = {"compression": compression}
        if row_group_size is not None:
            kwargs["row_group_size"] = row_group_size
        pq.write_table(table, path, **kwargs)
        return path

    return _write


@pytest.fixture
def output_path(tmp_path: Path) -> Path:
    """Path to use as conversion output (does not exist yet)."""
    return tmp_path / "output.tsv"
