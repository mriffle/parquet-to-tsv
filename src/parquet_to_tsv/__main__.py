"""Allow ``python -m parquet_to_tsv`` to invoke the CLI."""

from __future__ import annotations

import sys

from parquet_to_tsv.cli import main

if __name__ == "__main__":
    sys.exit(main())
