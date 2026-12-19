# Shortcuts for the commands in README.md. Plain `make` prints this list.
.DEFAULT_GOAL := help

help: ## Show available commands
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-18s %s\n", $$1, $$2}'

dirs:
	@mkdir -p data/sftp/inbound data/sftp/outbound data/sftp/archive

up: dirs ## Build and start the whole stack in the background
	docker compose up -d --build

up-observability: dirs ## Stack + local Loki/Grafana (set LOKI_URL=http://loki:3100 in .env)
	docker compose --profile observability up -d --build

db: dirs ## Start only OceanBase + SFTP (for `cargo run` on the host)
	docker compose up -d oceanbase sftp

migrate: ## Apply migrations + seed rules from the host (needs `make db` first)
	cargo run -- migrate

down: ## Stop the stack (keeps data volumes)
	docker compose down

reset: ## Stop the stack AND delete all data volumes
	docker compose down -v

logs: ## Follow logs of all services
	docker compose logs -f

logs-worker: ## Follow the worker's logs (scheduled scans, batches, audit export)
	docker compose logs -f worker

worker-status: ## Show what the worker is doing (its internal /status page)
	docker compose exec worker /usr/local/bin/benefit-evaluator healthcheck http://127.0.0.1:8081/status

ps: ## Show service status and health
	docker compose ps

run: migrate ## Run the API on the host (needs `make db` first)
	cargo run -- api

run-worker: ## Run the worker on the host (needs `make db` + `make migrate` first)
	cargo run -- worker

test: ## Run unit + integration tests
	cargo test

check: ## Format check, lint and tests (same as CI)
	cargo fmt --all -- --check
	cargo clippy --all-targets -- -D warnings
	cargo test

e2e: ## End-to-end test against the running OceanBase + SFTP (`make db` first)
	E2E=1 cargo test --release --test e2e -- --nocapture

demo-data: dirs ## Drop a 10,000-customer December file into the SFTP inbound folder
	cargo run --release --bin gen-data -- --customers 10000 --invalid 20 --out ./data/sftp/inbound

scan: ## Ask the worker to process inbound files now (instead of waiting for its schedule)
	curl -s -X POST -H "X-Actor: $${USER:-make}" "localhost:8080/api/batches/scan?wait=true"; echo

loadtest: dirs ## Batch + API load test against the running stack (CUSTOMERS=200000)
	scripts/loadtest.sh

sql: ## Open a SQL shell inside OceanBase
	docker compose exec oceanbase sh -c 'obclient -h127.0.0.1 -P2881 -uroot@test -p"$$OB_TENANT_PASSWORD" -D"$$OB_DATABASE"'

.PHONY: help dirs up up-observability db migrate down reset logs logs-worker worker-status ps run run-worker test check e2e demo-data scan loadtest sql
