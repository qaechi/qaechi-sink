# syntax=docker/dockerfile:1
# qaechi-sink image: the loader that writes result events into your tables, Parquet or a webhook.
#
# Releases are built from the PyPI package of the same version and published as
# ghcr.io/qaechi/sink by .github/workflows/image.yml:
#   docker build --build-arg VERSION=1.2.3 -t qaechi-sink .
# Without VERSION this checkout is installed instead (CI and local development):
#   docker build -t qaechi-sink .
#   docker run --env-file .env qaechi-sink
#
# The base image is pinned by digest and Dependabot proposes new ones. A released version is
# rebuilt on a newer base as the next revision (for example 1.2.3-r2), see image.yml.
FROM python:3.13.18-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7

LABEL org.opencontainers.image.source="https://github.com/qaechi/qaechi-sink" \
      org.opencontainers.image.licenses="Apache-2.0"

ARG VERSION=
# `all`: Kafka, PostgreSQL with pgvector, MySQL, MongoDB, Parquet and OpenTelemetry.
ARG EXTRAS=all
# Debian security updates first: the base image can lag behind them by days.
# Installers are removed at the end: the service never installs anything at runtime, and pip
# vendors an old copy of setuptools' pkg_resources that scanners report.
# The checkout is mounted only for this step (read-write, changes are thrown away), so source
# builds leave nothing of it in the image.
RUN --mount=type=bind,target=/src,rw \
    apt-get update && apt-get upgrade -y --no-install-recommends \
 && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir --upgrade pip \
 && if [ -n "$VERSION" ]; then spec="qaechi-sink[${EXTRAS}]==${VERSION}"; else spec="/src[${EXTRAS}]"; fi \
 && pip install --no-cache-dir "$spec" \
 && python -m pip uninstall -y setuptools wheel pip \
 && useradd --create-home --uid 10001 qaechi
USER qaechi
WORKDIR /home/qaechi
CMD ["qaechi-sink", "run"]
