FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.5.1 /uv /usr/local/bin/uv

ENV DAGSTER_HOME=/opt/dagster/dagster_home \
    PYTHONPATH=/opt/dagster/app/src \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /opt/dagster/app

COPY pyproject.toml ./
RUN uv pip install --system --no-cache -r pyproject.toml

COPY src ./src
COPY contracts ./contracts

RUN mkdir -p "$DAGSTER_HOME" /opt/dagster/storage
COPY docker/dagster/dagster.yaml docker/dagster/workspace.yaml "$DAGSTER_HOME"/
