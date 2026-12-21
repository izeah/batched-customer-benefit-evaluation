# Shortcuts for the commands in README.md. Plain `make` prints this list.
#
# Three Docker Compose stacks (separate projects, one shared network):
#   infra  = OceanBase + SFTP (+ Loki/Grafana)   compose.infra.yml
#   app    = migrate (one-shot) + api            compose.app.yml
#   worker = worker (scheduler, batches, audit)  compose.worker.yml
.DEFAULT_GOAL := help

INFRA  := docker compose -f compose.infra.yml
APP    := docker compose -f compose.app.yml
WORKER := docker compose -f compose.worker.yml

help: ## Show available commands
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-18s %s\n", $$1, $$2}'

dirs:
	@mkdir -p data/sftp/inbound data/sftp/outbound data/sftp/archive

# ---- Docker: three stacks ----

up: up-infra up-app up-worker ## Start everything: infra, then the app stack, then the worker stack

up-infra: dirs ## Stack "infra": OceanBase + SFTP; waits until healthy (2-5 min on first boot)
	$(INFRA) up -d --wait --wait-timeout 900

up-app: ## Stack "app": migrate (one-shot) + API on :8080; waits until healthy
	$(APP) up -d --build --wait --wait-timeout 300

up-worker: ## Stack "worker": scheduler + batches + audit export; waits until healthy
	$(WORKER) up -d --build --wait --wait-timeout 300

up-observability: dirs ## Everything + local Loki/Grafana (set LOKI_URL=http://loki:3100 in .env first)
	$(INFRA) --profile observability up -d --wait --wait-timeout 900
	$(MAKE) up-app up-worker

down: ## Stop all three stacks (keeps data volumes)
	-$(WORKER) down
	-$(APP) down
	-$(INFRA) --profile observability down

down-app: ## Stop only the app stack (the worker keeps processing files)
	$(APP) down

down-worker: ## Stop only the worker stack (the API keeps answering)
	$(WORKER) down

reset: ## Stop all stacks AND delete all data (volumes + ./data/sftp)
	-$(WORKER) down -v
	-$(APP) down -v
	-$(INFRA) --profile observability down -v
	rm -rf ./data/sftp

ps: ## Status and health of all three stacks
	@echo "== infra";  $(INFRA) --profile observability ps -a
	@echo "== app";    $(APP) ps -a
	@echo "== worker"; $(WORKER) ps -a

logs-app: ## Follow the API's logs (and the migrate job's)
	$(APP) logs -f

logs-worker: ## Follow the worker's logs (scheduled scans, batches, audit export)
	$(WORKER) logs -f

logs-infra: ## Follow OceanBase + SFTP logs
	$(INFRA) logs -f

worker-status: ## Show what the worker is doing (its internal /status page)
	$(WORKER) exec worker /usr/local/bin/benefit-evaluator healthcheck http://127.0.0.1:8081/status

# ---- On the host (faster edit-compile loop): needs `make up-infra` ----

migrate: ## Apply migrations + seed rules from the host
	cargo run -- migrate

run-app: migrate ## Run the API on the host (terminal 1; reads .env, DB at 127.0.0.1:2881)
	cargo run -- api

run-worker: ## Run the worker on the host (terminal 2; SFTP at 127.0.0.1:2222, status on :8081)
	cargo run -- worker

run:
	@echo "Pick one: 'make run-app' (API) or 'make run-worker' (worker), each in its own terminal."; exit 1

# ---- Tests ----

test: ## Run unit + integration tests (no Docker needed)
	cargo test

check: ## Format check, lint and tests (same as CI)
	cargo fmt --all -- --check
	cargo clippy --all-targets -- -D warnings
	cargo test

e2e: ## End-to-end test against OceanBase + SFTP (needs `make up-infra`)
	E2E=1 cargo test --release --test e2e -- --nocapture

# ---- Demo ----

demo-data: dirs ## Drop a 10,000-customer December file into the SFTP inbound folder
ifdef period
	cargo run --release --bin gen-data -- --customers 10000 --invalid 20 --period ${period} --out ./data/sftp/inbound
else
	cargo run --release --bin gen-data -- --customers 10000 --invalid 20 --out ./data/sftp/inbound
endif

scan: ## Ask the worker to process inbound files now (instead of waiting for its schedule)
	curl -s -X POST -H "X-Actor: $${USER:-make}" "localhost:8080/api/batches/scan?wait=true"; echo

verify: ## Check the newest batch against the generator's expected result (PERIOD=202612)
	scripts/verify-batch.sh

loadtest: dirs ## Batch + API load test against the running stacks (CUSTOMERS=200000)
	scripts/loadtest.sh

sql: ## Open a SQL shell inside OceanBase
	$(INFRA) exec oceanbase sh -c 'obclient -h127.0.0.1 -P2881 -uroot@test -p"$$OB_TENANT_PASSWORD" -D"$$OB_DATABASE"'

.PHONY: help dirs up up-infra up-app up-worker up-observability down down-app down-worker reset ps \
	logs-app logs-worker logs-infra worker-status migrate run-app run-worker run test check e2e demo-data scan verify loadtest sql
