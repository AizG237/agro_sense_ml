SHELL := /bin/bash
.DEFAULT_GOAL := help
DC := docker compose
MC := $(DC) run --rm --no-deps --entrypoint sh minio-init -c

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*## "}{printf "  \033[36m%-12s\033[0m %s\n",$$1,$$2}'

env: ## Create .env from .env.example with random secrets (no overwrite)
	@test -f .env && echo ".env exists, keeping it" || { cp .env.example .env; \
	  for k in change-me-minio-root change-me-app-secret change-me-postgres change-me-grafana; do \
	    sed -i.bak "s/$$k/$$(openssl rand -hex 16)/" .env; done; rm -f .env.bak; echo ".env created"; \
	  s=/var/run/docker/containerd/containerd.sock; \
	  if [ ! -S /run/containerd/containerd.sock ] && [ -S $$s ]; then \
	    sed -i.bak "s#^CADVISOR_CONTAINERD_SOCKET=.*#CADVISOR_CONTAINERD_SOCKET=$$s#" .env; rm -f .env.bak; \
	    echo "cAdvisor: using dockerd-managed containerd ($$s)"; fi; }

data: ## Extract the raw archives found in data/raw (CAF + Kaggle)
	@cd data/raw && for z in *.zip; do [ -f "$$z" ] && unzip -n -q "$$z" -d "$${z%.zip}" && echo "extracted $$z"; done; true

fixtures: env ## Generate format-identical synthetic data in data/fixtures (runs in the simulator image)
	$(DC) --profile demo build simulator
	mkdir -p data/fixtures
	$(DC) --profile demo run --rm --no-deps --user "$$(id -u):$$(id -g)" --entrypoint python \
	  -v ./scripts:/scripts:ro -v ./data/fixtures:/out simulator /scripts/make_fixtures.py --out /out

build: env ## Build all images
	$(DC) --profile build build spark-base
	$(DC) --profile build --profile demo --profile jobs build

up: env build ## Start the platform (data plane, streaming, MLflow, API, observability)
	$(DC) up -d --wait
	@$(DC) ps --format 'table {{.Service}}\t{{.Status}}'

down: ## Stop containers (keep volumes)
	$(DC) --profile demo --profile jobs down

seed: ## Build reference catalog + NDVI archive, replay the season windows at full speed, wait for gold
	$(DC) run --rm simulator catalog
	$(DC) run --rm simulator replay --mode backfill
	@./scripts/wait_for_gold.sh

train: ## Train GBT, log to MLflow, register agrosense-yield@champion (API hot-reloads it within 30 s)
	$(DC) --profile jobs run --rm training

predict: ## Example call to the inference API
	curl -fsS -X POST http://localhost:8000/predict -H 'Content-Type: application/json' \
	  -d '{"field_id":"demo","region":"North","season":"Spring","soil_ph":6.4,"nitrogen_content":45,"fertilizer_amount":150}' ; echo

bench: ## API latency benchmark (60 s at 50 req/s from the loadgen container; prints p50/p95/p99)
	$(DC) --profile demo run --rm --no-deps loadgen loadgen --rps 50 --duration 60

demo: ## Live replay (accelerated) + API load generator; open Grafana on :3000
	$(DC) --profile demo up -d simulator loadgen
	@echo "Grafana http://localhost:3000  Prometheus http://localhost:9090  MLflow http://localhost:5000  API http://localhost:8000"

demo-faults: ## Restart the live simulator with a 60 % fault rate (triggers the sensor-fault alert)
	FAULT_RATE=0.6 $(DC) --profile demo up -d --force-recreate simulator

test: ## Lint + unit tests (lib + services) in a local venv
	@test -d .venv || python3.11 -m venv .venv
	.venv/bin/pip install -q -r requirements-dev.txt
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .
	.venv/bin/python -m pytest -q

logs: ## Follow logs (S=service to filter)
	$(DC) --profile demo logs -f --tail=100 $(S)

ls-lake: ## List the data lake content
	$(MC) 'mc alias set l http://minio:9000 $$MINIO_ROOT_USER $$MINIO_ROOT_PASSWORD >/dev/null; mc du --depth 2 l/; mc ls -r l/gold | tail -5'

inspect: ## Summary of silver/gold tables (row counts, quality columns), read through Spark
	$(DC) run --rm --no-deps -v ./scripts:/scripts:ro streaming python3 /scripts/inspect_lake.py

alerts: ## List alerts held by Alertmanager (name, severity, state, start)
	python3 scripts/alerts.py

clean: ## Remove containers AND volumes (data lake, topics, MLflow) — destructive
	$(DC) --profile demo --profile jobs --profile build down -v --remove-orphans

.PHONY: help env data fixtures build up down seed train predict bench demo demo-faults test logs ls-lake inspect alerts clean
