# Reproducible environment: Python 3.12 + Java 17 (same versions as Dataproc Serverless 3.0)
FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps make \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir -e ".[dev]"

COPY . .

# Default: run the full pipeline on ./data (mount the folder with -v)
CMD ["python", "-m", "flights.main"]
