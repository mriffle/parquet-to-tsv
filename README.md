# parquet-to-tsv

A small, robust command-line tool that converts a Parquet file to a TSV
(tab-separated values) file. Built for use as a step inside computational
workflows where correctness, predictable failure, and modest memory use matter
more than features.

## What it does (and what it won't do)

- **Streams row groups.** The full table is never loaded into memory; rows are
  pulled from the parquet file in batches via `pyarrow`'s
  `iter_batches()` and written out one row at a time.
- **Atomic output.** Bytes are written to a sibling `.tmp` file, `fsync`'d,
  the row count is checked against the parquet metadata, and only then is
  the temp file `os.replace`'d into place. A failed conversion never leaves
  a partial output behind, and never overwrites an existing output file.
- **Fail-loud.** Tab, newline, and carriage-return characters inside string
  cells abort the conversion by default — TSV has no portable quoting rule,
  so silently emitting malformed output is worse than failing. Pass
  `--on-illegal-char replace` to substitute spaces instead.
- **Type-strict.** Numeric, boolean, string, decimal, and date/time columns
  are supported. Binary, list, struct, and map columns are rejected up
  front with a clear error rather than rendered as `b'...'` garbage.
- **NULL handling.** SQL `NULL` becomes the empty string by default; pick
  another marker with `--null-string` (e.g. `\N` or `NA`).
- **Reproducible exit codes.** `0` on success, `1` on a conversion error,
  `2` on bad arguments — predictable for shell pipelines, Snakemake,
  Nextflow, and the like.

## Installation

```bash
python3 -m venv venv
. venv/bin/activate
pip install -e ".[dev]"        # development install (tests, ruff, mypy)
# or
pip install .                  # runtime only
```

Requires Python 3.10+.

## Usage

```text
parquet-to-tsv [-h] [-v] [--null-string NULL_STRING]
               [--on-illegal-char {error,replace}]
               [--batch-size BATCH_SIZE]
               input output
```

### Examples

```bash
# Simplest possible invocation
parquet-to-tsv data.parquet data.tsv

# Use \N for NULL (PostgreSQL / MySQL convention)
parquet-to-tsv --null-string '\N' data.parquet data.tsv

# Don't fail on tabs/newlines inside cells; replace them with a single space
parquet-to-tsv --on-illegal-char replace data.parquet data.tsv

# Print the version (handy when this is a step in an automated workflow)
parquet-to-tsv -v
parquet-to-tsv --version
```

### Output format

- UTF-8 encoded.
- LF (`\n`) line endings, never CRLF.
- One header row of column names, in parquet schema order.
- One data row per parquet row.
- Booleans render as `true` / `false`. Dates and timestamps render via
  `isoformat()` (e.g. `2024-01-02`, `2024-01-02T03:04:05+00:00`).

## Running the Docker image

A Dockerfile based on `ubuntu:24.04` is included. Released images are
published to **three** registries on every release — Docker Hub, GitHub
Container Registry, and Quay.io. All three are byte-identical (built
once, pushed three times).

### Pull the published image

```bash
# Docker Hub
docker pull mriffle/parquet-to-tsv:latest
docker pull mriffle/parquet-to-tsv:1.2.3   # pin to a specific release

# GitHub Container Registry
docker pull ghcr.io/mriffle/parquet-to-tsv:latest
docker pull ghcr.io/mriffle/parquet-to-tsv:1.2.3

# Quay.io
docker pull quay.io/protio/parquet-to-tsv:latest
docker pull quay.io/protio/parquet-to-tsv:1.2.3
```

### Build it yourself

```bash
# The default fallback "0.0.0+unknown" is fine for ad-hoc local builds.
docker build -t parquet-to-tsv .

# To stamp the image with a specific PEP 440 version (e.g. matching a
# release tag — VERSION must be valid PEP 440, so a bare commit SHA will
# be rejected):
docker build --build-arg VERSION=1.2.3 -t parquet-to-tsv .
```

### Use it

The container's `ENTRYPOINT` is a small `exec "$@"` shim, so anything you
put after the image name is the command. The default working directory is
`/work` — mount the host directory containing your data there:

```bash
# Convert ./data.parquet -> ./data.tsv
docker run --rm -v "$PWD":/work parquet-to-tsv \
    parquet-to-tsv data.parquet data.tsv

# Print the version (useful in workflow logs)
docker run --rm parquet-to-tsv parquet-to-tsv --version

# No args: image prints help (default CMD)
docker run --rm parquet-to-tsv
```

The container runs as root by default so files written to mounted volumes
inherit Docker's usual ownership semantics. To get host-user ownership of
output files, pass `--user`:

```bash
docker run --rm --user "$(id -u):$(id -g)" \
    -v "$PWD":/work parquet-to-tsv \
    parquet-to-tsv data.parquet data.tsv
```

## Versioning

The version reported by `parquet-to-tsv -v` and baked into the Docker image
is derived from the git tag at build time via `setuptools-scm`. To cut a
release:

```bash
git tag v1.2.3
git push origin v1.2.3
# Then create a GitHub Release from that tag (UI or `gh release create`).
```

The Release workflow then builds the image once and pushes it to all
three registries with the tags `:1.2.3`, `:1.2`, `:1`, and `:latest`:

- `mriffle/parquet-to-tsv:*` (Docker Hub)
- `ghcr.io/mriffle/parquet-to-tsv:*` (GitHub Container Registry)
- `quay.io/protio/parquet-to-tsv:*` (Quay.io)

## Development

```bash
. venv/bin/activate
pytest                # unit + smoke tests
ruff check .          # lint
mypy                  # strict type-check
```

CI runs all three on every push and pull request, then builds the Docker
image and runs an end-to-end smoke test through a mounted volume.

## License

Apache 2.0 — see [LICENSE](LICENSE).
