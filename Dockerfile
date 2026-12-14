# Prototype packaging only; image execution has not yet been verified.
FROM ghcr.io/astral-sh/uv:0.12.7 AS uv
FROM python:3.12-slim
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY mirror.py server.py ./
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 MIRROR_STATE_DIR=/state
USER 1000:1000
ENTRYPOINT ["/app/.venv/bin/python", "/app/server.py"]
