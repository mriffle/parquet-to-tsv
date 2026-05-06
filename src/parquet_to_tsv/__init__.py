"""Streaming, validating Parquet to TSV converter."""

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version

from parquet_to_tsv.converter import (
    ConversionError,
    IllegalCharError,
    RowCountMismatchError,
    UnsupportedTypeError,
    convert,
)

try:
    __version__: str = _pkg_version("parquet-to-tsv")
except PackageNotFoundError:  # running from source tree without an install
    __version__ = "0.0.0+unknown"


__all__ = [
    "ConversionError",
    "IllegalCharError",
    "RowCountMismatchError",
    "UnsupportedTypeError",
    "__version__",
    "convert",
]
