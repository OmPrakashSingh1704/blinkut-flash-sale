# syntax=docker/dockerfile:1
# Two stages. The build stage installs the locked dependencies into /app/.venv with uv;
# the runtime stage copies that finished venv and our code onto a clean Python image, so
# uv, its download cache and build files never ship. The venv layer is rebuilt only when
# pyproject.toml or uv.lock change; a code change reuses it.

FROM python:3.13-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
COPY pyproject.toml uv.lock ./
# The cache mount keeps downloaded wheels between builds on the same machine.
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev

# Same base as the build stage: the venv's python links to this image's interpreter.
FROM python:3.13-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PATH="/app/.venv/bin:$PATH"
RUN useradd --create-home app
COPY --from=build /app/.venv /app/.venv
COPY blinkut ./blinkut
COPY tools ./tools
COPY db ./db
USER app
# Each service overrides the command in docker-compose.yml.
CMD ["uvicorn", "blinkut.gateway.app:app", "--host", "0.0.0.0", "--port", "3000"]
