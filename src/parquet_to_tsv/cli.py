"""Command-line interface for parquet-to-tsv."""

from __future__ import annotations

import argparse
import sys
from typing import TYPE_CHECKING

from parquet_to_tsv import __version__
from parquet_to_tsv.converter import (
    ConversionError,
    convert,
)

if TYPE_CHECKING:
    from collections.abc import Sequence


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="parquet-to-tsv",
        description=(
            "Stream a Parquet file to TSV with strict validation. "
            "Output is written atomically; partial files are never left "
            "behind on failure."
        ),
    )
    parser.add_argument(
        "-v",
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
        help="Print the parquet-to-tsv version and exit.",
    )
    parser.add_argument("input", help="Path to the input parquet file.")
    parser.add_argument("output", help="Path to write the output TSV file.")
    parser.add_argument(
        "--null-string",
        default="",
        help="String to write for SQL NULL values (default: empty string).",
    )
    parser.add_argument(
        "--on-illegal-char",
        choices=("error", "replace"),
        default="error",
        help=(
            "What to do when a cell value contains a tab, newline, or "
            "carriage return: 'error' (default) aborts; 'replace' substitutes "
            "a single space."
        ),
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=65536,
        help="Rows per pyarrow batch when streaming (default: 65536).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point. Returns process exit code."""
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.batch_size <= 0:
        print("error: --batch-size must be a positive integer", file=sys.stderr)  # noqa: T201
        return 2

    try:
        result = convert(
            args.input,
            args.output,
            null_string=args.null_string,
            on_illegal_char=args.on_illegal_char,
            batch_size=args.batch_size,
        )
    except ConversionError as exc:
        print(f"error: {exc}", file=sys.stderr)  # noqa: T201
        return 1
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)  # noqa: T201
        return 2

    print(  # noqa: T201
        f"wrote {result.rows_written} rows, {len(result.columns)} columns to "
        f"{result.output_path}",
        file=sys.stderr,
    )
    return 0
