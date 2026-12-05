.PHONY: install test sample run run-spark clean

VENV ?= .venv
PY ?= $(VENV)/bin/python

install:
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install --upgrade pip
	$(VENV)/bin/pip install -r requirements.txt

test:
	$(PY) -m pytest tests/ -v

sample:  ## teste rápido com a amostra (sem API, sem Java)
	$(PY) -m src.run_pipeline --engine pandas --sample

run:  ## carga completa 2025-01-01 a 2026-11-30 (motor pandas)
	$(PY) -m src.run_pipeline --engine pandas --start 2025-01-01 --end 2026-11-30

backfill:  ## histórico S3 UMA VEZ (Curva de Carga 2000–2026), depois só API
	$(PY) -m src.run_pipeline --source s3-backfill --backfill-once

backfill-sample:  ## backfill S3 só com 2025 (teste rápido, ~0,4 MB)
	$(PY) -m src.run_pipeline --source s3-backfill --backfill-once --years 2025

run-spark:  ## requer Java + pyspark (ver README)
	$(PY) -m src.run_pipeline --engine spark --start 2025-01-01 --end 2026-11-30

docker-test:  ## teste rápido com Docker (requer Docker instalado)
	docker compose up --build

clean:
	rm -rf data_lake state .pytest_cache
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null || true
