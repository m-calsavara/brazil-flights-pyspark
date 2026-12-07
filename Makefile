.PHONY: help install data pipeline test lint docker-build docker-pipeline docker-test package

YEAR ?= 2025
MONTHS ?= 1-12

help:  ## Show available commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  make %-16s %s\n", $$1, $$2}'

install:  ## Install the project and dev dependencies
	pip install -e ".[dev]"

data:  ## Download ANAC flight data and aerodrome registry (e.g. make data YEAR=2025 MONTHS=1-6)
	python scripts/download_data.py --year $(YEAR) --months $(MONTHS) --aerodromes

pipeline:  ## Run Bronze -> Silver -> Gold locally
	python -m flights.main

test:  ## Run the automated tests
	pytest

lint:  ## Check code style
	ruff check src tests scripts jobs

docker-build:  ## Build the Docker image
	docker build -t brazil-flights-pyspark .

docker-pipeline: docker-build  ## Run the pipeline inside Docker
	docker run --rm -v "$(PWD)/data:/app/data" brazil-flights-pyspark

docker-test: docker-build  ## Run the tests inside Docker
	docker run --rm brazil-flights-pyspark pytest

package:  ## Build dist/flights.zip to ship to Dataproc (GCP)
	mkdir -p dist && rm -f dist/flights.zip && cd src && zip -rq ../dist/flights.zip flights -x '*__pycache__*'
