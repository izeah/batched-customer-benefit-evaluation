# Shortcuts for the commands in README.md. Plain `make` prints this list.
.DEFAULT_GOAL := help

help: ## Show available commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

up: ## Build and start the whole stack in the background
	docker compose up -d --build

db: ## Start only OceanBase + SFTP (for `cargo run` on the host)
	docker compose up -d oceanbase sftp

down: ## Stop the stack (keeps data volumes)
	docker compose down

reset: ## Stop the stack AND delete all data volumes
	docker compose down -v

logs: ## Follow logs of all services
	docker compose logs -f

ps: ## Show service status and health
	docker compose ps

run: ## Run the service on the host (needs `make db` first)
	cargo run

test: ## Run unit + integration tests
	cargo test

check: ## Format check, lint and tests (same as CI)
	cargo fmt --all -- --check
	cargo clippy --all-targets -- -D warnings
	cargo test

sql: ## Open a SQL shell inside OceanBase
	docker compose exec oceanbase sh -c 'obclient -h127.0.0.1 -P2881 -uroot@test -p"$$OB_TENANT_PASSWORD" -D"$$OB_DATABASE"'

.PHONY: help up db down reset logs ps run test check sql
