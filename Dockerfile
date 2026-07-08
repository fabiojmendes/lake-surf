# Use Python 3.14 slim image as builder
FROM python:3.14-slim AS builder

# Install uv from the official image
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

# Enable bytecode compilation
ENV UV_COMPILE_BYTECODE=1

# Use link mode copy instead of hardlink
ENV UV_LINK_MODE=copy

WORKDIR /app

# Install the project's dependencies first (for Docker caching)
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --frozen --no-install-project --no-dev

# Copy the rest of the source code
COPY . /app

# Sync the project itself (without dev dependencies)
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev

# Stage 2: Final runtime image
FROM python:3.14-slim

WORKDIR /app

# Copy the application source code (excluding what's in .dockerignore)
COPY . /app

# Copy the virtual environment from the builder
COPY --from=builder /app/.venv /app/.venv

# Place virtual environment binaries on the PATH
ENV PATH="/app/.venv/bin:$PATH"

# Configure entrypoint to allow passing arguments to parse_buoy.py
ENTRYPOINT ["python", "parse_buoy.py"]
