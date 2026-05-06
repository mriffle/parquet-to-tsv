# syntax=docker/dockerfile:1.7

# -----------------------------------------------------------------------------
# Build stage: install the package + runtime deps into an isolated venv.
# Done in a separate stage so pip caches, wheels, and build tools never reach
# the final image.
# -----------------------------------------------------------------------------
FROM ubuntu:24.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        python3 \
        python3-venv \
        python3-pip \
 && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}"

WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY src ./src

# Version is normally derived from `git describe`, but the build context
# excludes .git/ for size. Callers (CI, release workflow, or a human running
# `docker build`) should pass --build-arg VERSION=<PEP440-version>. The
# fallback is a clearly-marked placeholder so unversioned builds are obvious.
ARG VERSION=0.0.0+unknown
ENV SETUPTOOLS_SCM_PRETEND_VERSION_FOR_PARQUET_TO_TSV=${VERSION}

RUN pip install --upgrade pip wheel setuptools \
 && pip install .


# -----------------------------------------------------------------------------
# Runtime stage: minimal Ubuntu + the system python that the venv was built
# against, plus the venv itself.
# -----------------------------------------------------------------------------
FROM ubuntu:24.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:${PATH}"

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        python3 \
 && rm -rf /var/lib/apt/lists/*

COPY --from=builder /opt/venv /opt/venv

COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

# Default working directory; mount your data here, e.g.
#   docker run --rm -v "$PWD":/work parquet-to-tsv \
#       parquet-to-tsv input.parquet output.tsv
WORKDIR /work

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["parquet-to-tsv", "--help"]
