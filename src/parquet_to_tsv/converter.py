"""Streaming Parquet -> TSV conversion with strict validation.

Design goals:
  * Memory-bounded: rows stream from the parquet file in batches; the full
    table is never materialised.
  * Atomic on success, no partial output on failure: bytes are written to a
    sibling ``.tmp`` file and only ``os.replace``-d into place once the row
    count has been verified against the parquet metadata.
  * Fail loud, fail early: unsupported types and tab/newline characters
    embedded in cell values raise specific exceptions rather than producing
    silently malformed TSV.
"""

from __future__ import annotations

import os
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import IO, TYPE_CHECKING, Final, Literal

import pyarrow as pa
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from collections.abc import Iterable


__all__ = [
    "ConversionError",
    "ConversionResult",
    "IllegalCharError",
    "RowCountMismatchError",
    "UnsupportedTypeError",
    "convert",
]


OnIllegalChar = Literal["error", "replace"]
_DEFAULT_BATCH_SIZE: Final[int] = 64 * 1024
_REPLACEMENT_TABLE: Final[dict[int, str]] = {
    ord("\t"): " ",
    ord("\n"): " ",
    ord("\r"): " ",
}


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class ConversionError(Exception):
    """Base class for all conversion failures."""


class UnsupportedTypeError(ConversionError):
    """Raised when a column has a type that cannot be safely rendered as TSV."""


class IllegalCharError(ConversionError):
    """Raised when a cell value contains a tab/newline and replacement is off."""


class RowCountMismatchError(ConversionError):
    """Raised when rows actually written disagree with parquet metadata."""


# ---------------------------------------------------------------------------
# Result type
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ConversionResult:
    """Summary of a successful conversion."""

    output_path: Path
    columns: tuple[str, ...]
    rows_written: int


# ---------------------------------------------------------------------------
# Per-cell formatters
# ---------------------------------------------------------------------------

# A formatter takes a Python value (already extracted by pyarrow) that is
# guaranteed non-None and returns its TSV-cell string form. Null handling is
# performed by the caller before invoking the formatter.
Formatter = Callable[[object], str]


def _format_bool(v: object) -> str:
    return "true" if v else "false"


def _format_str(v: object) -> str:
    if not isinstance(v, str):  # pragma: no cover - defensive
        msg = f"expected str, got {type(v).__name__}"
        raise TypeError(msg)
    return v


def _format_iso(v: object) -> str:
    if not isinstance(v, (date, datetime, time)):  # pragma: no cover - defensive
        msg = f"expected date/datetime/time, got {type(v).__name__}"
        raise TypeError(msg)
    return v.isoformat()


def _format_decimal(v: object) -> str:
    if not isinstance(v, Decimal):  # pragma: no cover - defensive
        msg = f"expected Decimal, got {type(v).__name__}"
        raise TypeError(msg)
    return str(v)


def _format_via_str(v: object) -> str:
    return str(v)


def _formatter_for(field: pa.Field) -> Formatter:
    """Return a formatter for ``field`` or raise UnsupportedTypeError."""
    t = field.type
    if pa.types.is_boolean(t):
        return _format_bool
    if pa.types.is_integer(t) or pa.types.is_floating(t):
        return _format_via_str
    if pa.types.is_decimal(t):
        return _format_decimal
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return _format_str
    if pa.types.is_date(t) or pa.types.is_timestamp(t) or pa.types.is_time(t):
        return _format_iso
    if pa.types.is_null(t):
        # An all-null column; every value will be formatted via the null path,
        # so the formatter itself is never actually called. Return a sentinel.
        return _format_via_str
    msg = (
        f"Column {field.name!r} has unsupported type {t!s}; "
        f"parquet-to-tsv only handles scalar numeric, boolean, string, "
        f"decimal, and date/time types."
    )
    raise UnsupportedTypeError(msg)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def convert(
    input_path: str | os.PathLike[str],
    output_path: str | os.PathLike[str],
    *,
    null_string: str = "",
    on_illegal_char: OnIllegalChar = "error",
    batch_size: int = _DEFAULT_BATCH_SIZE,
) -> ConversionResult:
    """Convert a parquet file at ``input_path`` to a TSV file at ``output_path``.

    Args:
        input_path: Source parquet file.
        output_path: Destination TSV file. Overwritten atomically on success;
            untouched if the conversion fails.
        null_string: Rendered for SQL NULL cell values. Must not itself contain
            a tab, newline, or carriage return. Defaults to ``""``.
        on_illegal_char: How to handle tab/CR/LF inside string cells.
            ``"error"`` (default) raises :class:`IllegalCharError`; ``"replace"``
            substitutes a single space.
        batch_size: Rows per pyarrow batch. Larger uses more memory but fewer
            iterations.

    Returns:
        A :class:`ConversionResult` describing the output.

    Raises:
        ConversionError: Or one of its subclasses on any validation/IO failure.
    """
    in_p = Path(input_path)
    out_p = Path(output_path)

    _validate_args(in_p, out_p, null_string, on_illegal_char)

    try:
        pf = pq.ParquetFile(in_p)
    except (OSError, pa.ArrowInvalid, pa.ArrowIOError) as exc:
        msg = f"Could not open parquet file {in_p!s}: {exc}"
        raise ConversionError(msg) from exc

    schema: pa.Schema = pf.schema_arrow
    column_names: tuple[str, ...] = tuple(schema.names)
    formatters: list[Formatter] = [_formatter_for(schema.field(i)) for i in range(len(schema))]
    expected_rows: int = pf.metadata.num_rows

    _validate_header_chars(column_names)

    tmp_p = out_p.with_name(out_p.name + ".tmp")
    rows_written = 0

    try:
        with tmp_p.open("w", encoding="utf-8", newline="") as fh:
            _write_header(fh, column_names)
            rows_written = _write_body(
                fh,
                pf,
                column_names,
                formatters,
                null_string=null_string,
                on_illegal_char=on_illegal_char,
                batch_size=batch_size,
            )
            fh.flush()
            os.fsync(fh.fileno())

        if rows_written != expected_rows:
            msg = (
                f"Row count mismatch: parquet metadata reports {expected_rows} "
                f"rows but {rows_written} were written."
            )
            raise RowCountMismatchError(msg)  # noqa: TRY301 -- caught only for cleanup

        tmp_p.replace(out_p)
    except BaseException:
        with suppress(FileNotFoundError):
            tmp_p.unlink()
        raise

    return ConversionResult(
        output_path=out_p,
        columns=column_names,
        rows_written=rows_written,
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _validate_args(
    in_p: Path,
    out_p: Path,
    null_string: str,
    on_illegal_char: str,
) -> None:
    if on_illegal_char not in ("error", "replace"):
        msg = (
            f"on_illegal_char must be 'error' or 'replace', got {on_illegal_char!r}"
        )
        raise ValueError(msg)
    if any(c in null_string for c in "\t\n\r"):
        msg = "null_string must not contain tab, newline, or carriage return"
        raise ValueError(msg)
    if not in_p.exists():
        msg = f"Input parquet file does not exist: {in_p!s}"
        raise ConversionError(msg)
    if not in_p.is_file():
        msg = f"Input path is not a regular file: {in_p!s}"
        raise ConversionError(msg)
    try:
        in_resolved = in_p.resolve()
        out_resolved = out_p.resolve()
    except OSError as exc:
        msg = f"Could not resolve paths: {exc}"
        raise ConversionError(msg) from exc
    if in_resolved == out_resolved:
        msg = "Input and output refer to the same path; refusing to overwrite input."
        raise ConversionError(msg)
    out_dir = out_p.parent
    if not out_dir.exists():
        msg = f"Output directory does not exist: {out_dir!s}"
        raise ConversionError(msg)
    if not out_dir.is_dir():
        msg = f"Output parent is not a directory: {out_dir!s}"
        raise ConversionError(msg)


def _validate_header_chars(column_names: Iterable[str]) -> None:
    for name in column_names:
        if any(c in name for c in "\t\n\r"):
            msg = (
                f"Column name {name!r} contains tab/newline/CR; cannot be "
                f"safely written to TSV header."
            )
            raise IllegalCharError(msg)


def _write_header(fh: IO[str], column_names: tuple[str, ...]) -> None:
    fh.write("\t".join(column_names))
    fh.write("\n")


def _write_body(  # noqa: PLR0913 -- internal helper; options are kw-only
    fh: IO[str],
    pf: pq.ParquetFile,
    column_names: tuple[str, ...],
    formatters: list[Formatter],
    *,
    null_string: str,
    on_illegal_char: OnIllegalChar,
    batch_size: int,
) -> int:
    """Stream batches and write each row. Returns the count of rows written."""
    rows_written = 0
    n_cols = len(column_names)
    for batch in pf.iter_batches(batch_size=batch_size):
        # Pull each column to native Python once per batch, then iterate row-wise.
        columns = [batch.column(i).to_pylist() for i in range(n_cols)]
        n_rows = int(batch.num_rows)
        for r in range(n_rows):
            cells: list[str] = []
            for c in range(n_cols):
                v = columns[c][r]
                if v is None:
                    cells.append(null_string)
                    continue
                s = formatters[c](v)
                if "\t" in s or "\n" in s or "\r" in s:
                    if on_illegal_char == "error":
                        msg = (
                            f"Illegal character (tab/newline/CR) in column "
                            f"{column_names[c]!r} at row "
                            f"{rows_written + r}; pass on_illegal_char='replace' "
                            f"to substitute spaces."
                        )
                        raise IllegalCharError(msg)
                    s = s.translate(_REPLACEMENT_TABLE)
                cells.append(s)
            fh.write("\t".join(cells))
            fh.write("\n")
        rows_written += n_rows
    return rows_written
