# syntax=docker/dockerfile:1.9

ARG build_for=linux/amd64
ARG PYTHON_VERSION=3.11-slim-bookworm

# Stage 1: Builder stage for Python dependencies
FROM --platform=$build_for python:${PYTHON_VERSION} AS builder

# This approximately follows this guide: https://hynek.me/articles/docker-uv/
# Which creates a standalone environment with the dependencies.
# - Silence uv complaining about not being able to use hard links,
# - tell uv to byte-compile packages for faster application startups,
# - prevent uv from accidentally downloading isolated Python builds,
# - pick a Python (use `/usr/bin/python3.12` on uv 0.5.0 and later),
# - and finally declare `/app` as the target for `uv sync`.
ARG UV_INDEX_DOUGLAS_ADO_USERNAME

ENV UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/code/.venv \
    UV_INDEX_DOUGLAS_ADO_USERNAME="${UV_INDEX_DOUGLAS_ADO_USERNAME}"

COPY --from=ghcr.io/astral-sh/uv:0.11.7 /uv /uvx /bin/

RUN apt-get update -qy \
    && apt-get install -qyy --no-install-recommends \
       build-essential \
       libpq-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /_lock
# Since there's no point in shipping lock files, we move them
# into a directory that is NOT copied into the runtime image.
# The trailing slash makes COPY create `/_lock/` automagically.
COPY pyproject.toml uv.lock ./

# Synchronize dependencies.
# This layer is cached until uv.lock or pyproject.toml change.
# Build arg UV_INDEX_DOUGLAS_ADO_USERNAME is used only in this layer and not stored in the final image.
# The password is injected via a BuildKit secret and never stored in any layer.
RUN --mount=type=cache,target=/root/.cache \
    --mount=type=secret,id=UV_INDEX_DOUGLAS_ADO_PASSWORD \
    UV_INDEX_DOUGLAS_ADO_PASSWORD="$(cat /run/secrets/UV_INDEX_DOUGLAS_ADO_PASSWORD)" \
    uv sync \
      --frozen \
      --no-group dev \
      --group azure-pipelines

# Stage 2: Runtime stage
FROM --platform=$build_for python:${PYTHON_VERSION} AS runtime

ENV UV_PROJECT_ENVIRONMENT=/code/.venv \
    PATH="/code/.venv/bin:$PATH"

RUN apt-get update -qy \
    && apt-get install -qyy --no-install-recommends \
       libpq5 \
       git \
       jq \
       ssh-client \
       ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /code/.venv /code/.venv

WORKDIR /code
SHELL ["/bin/bash","-o","pipefail","-c"]