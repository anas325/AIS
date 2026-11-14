# Build from the repo root:  docker build -f ingestion/consumer/Dockerfile .
FROM ghcr.io/astral-sh/uv:python3.14-bookworm-slim

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY ingestion/consumer/main.py ./main.py

CMD ["uv", "run", "--no-sync", "python", "main.py"]
