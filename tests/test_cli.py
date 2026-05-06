"""CLI smoke tests for parquet-to-tsv."""

from __future__ import annotations

import subprocess
import sys
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest

import parquet_to_tsv
from parquet_to_tsv import cli

if TYPE_CHECKING:
    from pathlib import Path

    from tests.conftest import WriteParquet


def _run(args: list[str]) -> subprocess.CompletedProcess[str]:
    """Run the installed console script as a subprocess (true smoke test)."""
    return subprocess.run(  # noqa: S603 -- args are constructed by the test, not user input
        [sys.executable, "-m", "parquet_to_tsv", *args],
        capture_output=True,
        text=True,
        check=False,
    )


def test_main_returns_zero_on_success(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": [1, 2], "b": ["x", "y"]})
    src = write_parquet(table)

    rc = cli.main([str(src), str(output_path)])

    assert rc == 0
    assert output_path.read_text(encoding="utf-8") == "a\tb\n1\tx\n2\ty\n"


def test_main_returns_nonzero_on_missing_input(
    tmp_path: Path,
    output_path: Path,
) -> None:
    rc = cli.main([str(tmp_path / "no.parquet"), str(output_path)])
    assert rc != 0
    assert not output_path.exists()


def test_main_returns_nonzero_on_illegal_char(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": ["bad\there"]})
    src = write_parquet(table)
    rc = cli.main([str(src), str(output_path)])
    assert rc != 0


def test_main_replace_mode_succeeds_with_illegal_char(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": ["a\tb"]})
    src = write_parquet(table)
    rc = cli.main([str(src), str(output_path), "--on-illegal-char", "replace"])
    assert rc == 0
    assert output_path.read_text(encoding="utf-8") == "a\na b\n"


def test_main_null_string_flag(
    write_parquet: WriteParquet,
    output_path: Path,
) -> None:
    table = pa.table({"a": pa.array([1, None], type=pa.int64())})
    src = write_parquet(table)
    rc = cli.main([str(src), str(output_path), "--null-string", "NA"])
    assert rc == 0
    assert output_path.read_text(encoding="utf-8") == "a\n1\nNA\n"


# --- Version flag -----------------------------------------------------------


def test_module_exposes_version_string() -> None:
    assert isinstance(parquet_to_tsv.__version__, str)
    assert parquet_to_tsv.__version__  # non-empty


@pytest.mark.parametrize("flag", ["-v", "--version"])
def test_main_version_flag_prints_program_and_version(
    flag: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc:
        cli.main([flag])
    assert exc.value.code == 0
    captured = capsys.readouterr().out.strip()
    parts = captured.split()
    assert parts[0] == "parquet-to-tsv"
    assert len(parts) >= 2
    assert parts[1] == parquet_to_tsv.__version__


# --- True subprocess smoke tests --------------------------------------------


def test_smoke_help() -> None:
    proc = _run(["--help"])
    assert proc.returncode == 0
    assert "usage" in proc.stdout.lower()


def test_smoke_end_to_end(write_parquet: WriteParquet, tmp_path: Path) -> None:
    table = pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]})
    src = write_parquet(table)
    out = tmp_path / "out.tsv"

    proc = _run([str(src), str(out)])

    assert proc.returncode == 0, proc.stderr
    assert out.read_text(encoding="utf-8") == "id\tname\n1\ta\n2\tb\n3\tc\n"


def test_smoke_missing_input_nonzero(tmp_path: Path) -> None:
    out = tmp_path / "out.tsv"
    proc = _run([str(tmp_path / "missing.parquet"), str(out)])
    assert proc.returncode != 0
    assert proc.stderr  # error message printed
    assert not out.exists()


def test_smoke_unknown_flag_rejected(
    write_parquet: WriteParquet,
    tmp_path: Path,
) -> None:
    table = pa.table({"a": [1]})
    src = write_parquet(table)
    out = tmp_path / "out.tsv"
    proc = _run([str(src), str(out), "--no-such-flag"])
    assert proc.returncode != 0


@pytest.mark.parametrize("flag", ["-v", "--version"])
def test_smoke_version_flag(flag: str) -> None:
    proc = _run([flag])
    assert proc.returncode == 0, proc.stderr
    line = proc.stdout.strip()
    assert line.startswith("parquet-to-tsv "), line
    assert line.split()[1] == parquet_to_tsv.__version__
