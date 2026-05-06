"""Unit tests for the streaming parquet -> TSV converter.

Tests are written first (TDD): they encode the required behaviour and should
fail until the implementation in src/parquet_to_tsv/converter.py is in place.
"""

from __future__ import annotations

import datetime as dt
import os
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_to_tsv.converter import (
    ConversionError,
    IllegalCharError,
    RowCountMismatchError,
    UnsupportedTypeError,
    convert,
)

if TYPE_CHECKING:
    from pathlib import Path

    from tests.conftest import WriteParquet


def _read_tsv(path: Path) -> list[list[str]]:
    """Read a TSV file as a list of rows (each row a list of fields).

    Splits strictly on '\\n' / '\\t' so we can detect any unintended quoting or
    CRLF behaviour from the converter.
    """
    text = path.read_text(encoding="utf-8")
    if not text.endswith("\n"):
        msg = "TSV must end with a trailing newline"
        raise AssertionError(msg)
    return [line.split("\t") for line in text[:-1].split("\n")]


# ---------------------------------------------------------------------------
# Header / basic shape
# ---------------------------------------------------------------------------


def test_header_uses_column_names_in_order(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"b": [1], "a": ["x"], "c": [1.5]})
    src = write_parquet(table)

    convert(src, output_path)

    rows = _read_tsv(output_path)
    assert rows[0] == ["b", "a", "c"]
    assert rows[1] == ["1", "x", "1.5"]


def test_empty_parquet_writes_header_only(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    schema = pa.schema([("a", pa.int64()), ("b", pa.string())])
    table = pa.table({"a": [], "b": []}, schema=schema)
    src = write_parquet(table)

    convert(src, output_path)

    rows = _read_tsv(output_path)
    assert rows == [["a", "b"]]


def test_uses_lf_line_endings_not_crlf(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": [1, 2]})
    src = write_parquet(table)

    convert(src, output_path)

    raw = output_path.read_bytes()
    assert b"\r\n" not in raw
    assert raw.count(b"\n") == 3  # header + 2 rows


# ---------------------------------------------------------------------------
# Type formatting
# ---------------------------------------------------------------------------


def test_integers(write_parquet: WriteParquet, output_path: Path) -> None:
    table = pa.table({"a": pa.array([1, -2, 0, 2**40], type=pa.int64())})
    src = write_parquet(table)
    convert(src, output_path)
    rows = _read_tsv(output_path)
    assert [r[0] for r in rows[1:]] == ["1", "-2", "0", str(2**40)]


def test_floats(write_parquet: WriteParquet, output_path: Path) -> None:
    table = pa.table({"a": pa.array([1.5, -0.25, 0.0], type=pa.float64())})
    src = write_parquet(table)
    convert(src, output_path)
    rows = _read_tsv(output_path)
    assert [r[0] for r in rows[1:]] == ["1.5", "-0.25", "0.0"]


def test_booleans_lowercase(write_parquet: WriteParquet, output_path: Path) -> None:
    table = pa.table({"a": pa.array([True, False], type=pa.bool_())})
    src = write_parquet(table)
    convert(src, output_path)
    rows = _read_tsv(output_path)
    assert [r[0] for r in rows[1:]] == ["true", "false"]


def test_strings(write_parquet: WriteParquet, output_path: Path) -> None:
    table = pa.table({"a": ["hello", "", "héllo"]})
    src = write_parquet(table)
    convert(src, output_path)
    rows = _read_tsv(output_path)
    assert [r[0] for r in rows[1:]] == ["hello", "", "héllo"]


def test_dates_iso(write_parquet: WriteParquet, output_path: Path) -> None:
    table = pa.table({"a": pa.array([dt.date(2024, 1, 2)], type=pa.date32())})
    src = write_parquet(table)
    convert(src, output_path)
    rows = _read_tsv(output_path)
    assert rows[1][0] == "2024-01-02"


def test_timestamps_iso(write_parquet: WriteParquet, output_path: Path) -> None:
    ts = pa.array(
        [dt.datetime(2024, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc)],
        type=pa.timestamp("us", tz="UTC"),
    )
    table = pa.table({"a": ts})
    src = write_parquet(table)
    convert(src, output_path)
    rows = _read_tsv(output_path)
    # ISO-ish; we just require it round-trips through fromisoformat-ish parsing.
    assert rows[1][0].startswith("2024-01-02")


def test_decimals(write_parquet: WriteParquet, output_path: Path) -> None:
    table = pa.table(
        {"a": pa.array([Decimal("1.230"), Decimal("-0.001")], type=pa.decimal128(10, 3))},
    )
    src = write_parquet(table)
    convert(src, output_path)
    rows = _read_tsv(output_path)
    assert [r[0] for r in rows[1:]] == ["1.230", "-0.001"]


# ---------------------------------------------------------------------------
# NULL handling
# ---------------------------------------------------------------------------


def test_null_default_is_empty_string(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": pa.array([1, None, 3], type=pa.int64())})
    src = write_parquet(table)
    convert(src, output_path)
    rows = _read_tsv(output_path)
    assert [r[0] for r in rows[1:]] == ["1", "", "3"]


def test_null_string_override(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": pa.array([1, None, 3], type=pa.int64())})
    src = write_parquet(table)
    convert(src, output_path, null_string="\\N")
    rows = _read_tsv(output_path)
    assert [r[0] for r in rows[1:]] == ["1", "\\N", "3"]


def test_null_string_must_not_contain_tab_or_newline(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": [1]})
    src = write_parquet(table)
    with pytest.raises(ValueError, match="null_string"):
        convert(src, output_path, null_string="bad\tnull")
    with pytest.raises(ValueError, match="null_string"):
        convert(src, output_path, null_string="bad\nnull")


# ---------------------------------------------------------------------------
# Illegal characters in cell values
# ---------------------------------------------------------------------------


def test_tab_in_string_raises_by_default(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": ["ok", "bad\there"]})
    src = write_parquet(table)
    with pytest.raises(IllegalCharError) as excinfo:
        convert(src, output_path)
    msg = str(excinfo.value)
    assert "row" in msg.lower()
    assert "a" in msg  # column name should be referenced


def test_newline_in_string_raises_by_default(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": ["bad\nhere"]})
    src = write_parquet(table)
    with pytest.raises(IllegalCharError):
        convert(src, output_path)


def test_carriage_return_in_string_raises_by_default(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": ["bad\rhere"]})
    src = write_parquet(table)
    with pytest.raises(IllegalCharError):
        convert(src, output_path)


def test_replace_mode_replaces_illegal_chars_with_space(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": ["a\tb\nc\rd"]})
    src = write_parquet(table)
    convert(src, output_path, on_illegal_char="replace")
    rows = _read_tsv(output_path)
    assert rows[1] == ["a b c d"]


def test_invalid_on_illegal_char_raises(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": [1]})
    src = write_parquet(table)
    with pytest.raises(ValueError, match="on_illegal_char"):
        convert(src, output_path, on_illegal_char="bogus")  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Unsupported types: fail loudly rather than emit silent garbage
# ---------------------------------------------------------------------------


def test_binary_column_unsupported(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": pa.array([b"\x00\x01", b"\x02"], type=pa.binary())})
    src = write_parquet(table)
    with pytest.raises(UnsupportedTypeError) as excinfo:
        convert(src, output_path)
    assert "a" in str(excinfo.value)


def test_list_column_unsupported(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": pa.array([[1, 2], [3]], type=pa.list_(pa.int64()))})
    src = write_parquet(table)
    with pytest.raises(UnsupportedTypeError):
        convert(src, output_path)


def test_struct_column_unsupported(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table(
        {
            "a": pa.array(
                [{"x": 1, "y": "a"}],
                type=pa.struct([("x", pa.int64()), ("y", pa.string())]),
            ),
        },
    )
    src = write_parquet(table)
    with pytest.raises(UnsupportedTypeError):
        convert(src, output_path)


# ---------------------------------------------------------------------------
# Streaming + row count verification
# ---------------------------------------------------------------------------


def test_multi_row_group_streaming(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": list(range(10_000))})
    src = write_parquet(table, row_group_size=1_000)
    # Sanity: confirm the file actually has multiple row groups.
    pf = pq.ParquetFile(src)
    assert pf.num_row_groups > 1

    result = convert(src, output_path)

    rows = _read_tsv(output_path)
    assert rows[0] == ["a"]
    assert len(rows) - 1 == 10_000
    assert rows[1] == ["0"]
    assert rows[-1] == ["9999"]
    assert result.rows_written == 10_000


def test_returns_conversion_result(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": [1, 2, 3]})
    src = write_parquet(table)

    result = convert(src, output_path)

    assert result.rows_written == 3
    assert result.columns == ("a",)
    assert result.output_path == output_path


def test_row_count_mismatch_raises(
    monkeypatch: pytest.MonkeyPatch,
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    """If the writer's tally diverges from parquet metadata num_rows, raise.

    We force a mismatch by monkeypatching the metadata view the converter
    consults so it reports a different row count than what we actually stream.
    """
    table = pa.table({"a": [1, 2, 3]})
    src = write_parquet(table)

    real_parquet_file = pq.ParquetFile

    class FakeMetadata:
        num_rows = 999  # wrong on purpose

    class FakeParquetFile:
        def __init__(self, path: object) -> None:
            self._inner = real_parquet_file(path)

        @property
        def schema_arrow(self) -> Any:
            return self._inner.schema_arrow

        @property
        def metadata(self) -> FakeMetadata:
            return FakeMetadata()

        def iter_batches(self, **kw: Any) -> Any:
            return self._inner.iter_batches(**kw)

    monkeypatch.setattr("parquet_to_tsv.converter.pq.ParquetFile", FakeParquetFile)

    with pytest.raises(RowCountMismatchError) as excinfo:
        convert(src, output_path)
    assert "999" in str(excinfo.value)
    assert "3" in str(excinfo.value)


# ---------------------------------------------------------------------------
# Atomic write semantics
# ---------------------------------------------------------------------------


def test_no_partial_output_file_on_error(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    """A failed conversion must not leave the output file behind."""
    table = pa.table({"a": ["good", "bad\there"]})
    src = write_parquet(table)

    with pytest.raises(IllegalCharError):
        convert(src, output_path)

    assert not output_path.exists()
    # And no leftover .tmp sibling either:
    siblings = [p.name for p in output_path.parent.iterdir()]
    assert not any(name.startswith("output.tsv") for name in siblings)


def test_existing_output_is_overwritten(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    output_path.write_text("stale contents\n", encoding="utf-8")
    table = pa.table({"a": [1]})
    src = write_parquet(table)

    convert(src, output_path)

    rows = _read_tsv(output_path)
    assert rows == [["a"], ["1"]]


def test_existing_output_preserved_when_conversion_fails(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    output_path.write_text("important previous data\n", encoding="utf-8")
    table = pa.table({"a": ["bad\there"]})
    src = write_parquet(table)

    with pytest.raises(IllegalCharError):
        convert(src, output_path)

    # Atomic semantics: original file untouched on failure.
    assert output_path.read_text(encoding="utf-8") == "important previous data\n"


# ---------------------------------------------------------------------------
# Input validation
# ---------------------------------------------------------------------------


def test_missing_input_raises(tmp_path: Path, output_path: Path) -> None:
    missing = tmp_path / "no-such.parquet"
    with pytest.raises(ConversionError):
        convert(missing, output_path)


def test_input_must_be_a_file(tmp_path: Path, output_path: Path) -> None:
    with pytest.raises(ConversionError):
        convert(tmp_path, output_path)


def test_output_directory_must_exist(
    write_parquet: WriteParquet,
    tmp_path: Path,
) -> None:
    table = pa.table({"a": [1]})
    src = write_parquet(table)
    bad_out = tmp_path / "no-such-dir" / "out.tsv"
    with pytest.raises(ConversionError):
        convert(src, bad_out)


def test_refuses_to_overwrite_input(write_parquet: WriteParquet) -> None:
    table = pa.table({"a": [1]})
    src = write_parquet(table)
    with pytest.raises(ConversionError, match="same path"):
        convert(src, src)


# ---------------------------------------------------------------------------
# Permissions / environment edge cases
# ---------------------------------------------------------------------------


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses file permissions")
def test_unreadable_input_raises(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": [1]})
    src = write_parquet(table)
    src.chmod(0o000)
    try:
        with pytest.raises(ConversionError):
            convert(src, output_path)
    finally:
        src.chmod(0o600)
