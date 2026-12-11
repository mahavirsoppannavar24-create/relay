# syntax=docker/dockerfile:1.7
#
# Relay image. One image serves every role; the command selects it:
#   relay serve    API process: carrier webhooks and media WebSockets, operator API, console
#   relay worker   Temporal worker, outbox dispatcher, inbox router
#   relay migrate  apply database migrations and exit
#
# Not executed in the environment this repository was written in (no container runtime
# available there): the definition follows the documented behaviour of uv and the base
# image and is unverified until built in CI.

ARG PYTHON_VERSION=3.12
ARG UV_VERSION=0.13.14

FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

# ---- build stage: resolve and install the locked dependency set into a virtualenv ---------
FROM python:${PYTHON_VERSION}-slim AS build

COPY --from=uv /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv

WORKDIR /src

# Dependencies first: this layer is rebuilt only when pyproject.toml or uv.lock change.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-project

# Then the project itself, installed as a regular (non-editable) package so the runtime
# stage needs nothing but the virtualenv. Package data (SQL migrations, console assets) is
# part of the wheel.
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable

# ---- runtime stage ------------------------------------------------------------------------
FROM python:${PYTHON_VERSION}-slim AS runtime

# Fixed numeric ids so file ownership is predictable under orchestrators that run as a
# non-root user by policy.
RUN groupadd --system --gid 10001 relay \
    && useradd --system --uid 10001 --gid relay --no-create-home --shell /usr/sbin/nologin relay

COPY --from=build /opt/venv /opt/venv

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    RELAY_HTTP__HOST=0.0.0.0 \
    RELAY_HTTP__PORT=18100

USER relay:relay
WORKDIR /home/relay

EXPOSE 18100

# The base image has no curl; the interpreter is enough. Meaningful for `serve` only: roles
# without an HTTP listener (worker, migrate) must disable it where they are deployed.
HEALTHCHECK --interval=15s --timeout=4s --start-period=20s --retries=3 \
    CMD ["python", "-c", "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:%s/healthz' % os.environ.get('RELAY_HTTP__PORT', '18100'), timeout=3).read()"]

ENTRYPOINT ["relay"]
CMD ["serve"]
