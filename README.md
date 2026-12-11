# Batched Customer Benefit Evaluation

A prototype **Benefit Evaluator** for a bank: every month it receives pooled
customer data over SFTP, evaluates each customer against business rules that
can change at any time, sends the benefits each customer is eligible for to
Core Banking over SFTP, and records an audit trail of every action.

| | |
|---|---|
| Core backend | Rust 2024 + [Axum](https://github.com/tokio-rs/axum) 0.8 on Tokio |
| Rule engine | [Zen Engine](https://github.com/gorules/zen) 2.1 (GoRules JDM decision graphs) |
| Database | [OceanBase](https://github.com/oceanbase/oceanbase) CE 4.4 LTS, MySQL mode (via `sqlx`) |
| File transfer | SFTP (OpenSSH server container) |
| Audit / observability | OceanBase append-only audit table + Grafana Cloud (Loki) |
| Deployment | Docker Compose, multi-arch images (amd64 and Apple Silicon arm64) |

> **Status:** Day 1 of 7 done (project skeleton, Docker stack, health checks,
> CI). See [Timeline](#timeline) for what is built and what is next.

---

## Contents

- [The problem](#the-problem)
- [Architecture](#architecture)
- [Design decisions](#design-decisions)
- [Features](#features)
- [Getting started (macOS)](#getting-started-macos)
- [Demo](#demo)
- [Project layout](#project-layout)
- [Development](#development)
- [Timeline](#timeline)
- [Troubleshooting](#troubleshooting)

---

## The problem

The bank runs benefit programmes based on customers' transactions, for example:

- **Credit card cashback:** customers whose credit card transactions add up to
  **IDR 10,000,000 or more in a month** receive cashback.
- **December mortgage rate:** customers who **apply for a mortgage in December**
  receive a lower rate.

These programmes "are not exhaustive and may change anytime", so the rules
cannot be hard-coded. An external Customer Data system sends pooled customer
data every month; the Benefit Evaluator decides which benefits apply to which
customer and sends the result to Core Banking. Because this is a financial
system, every action must leave an audit trail.

Scope of this project is the **Benefit Evaluator** box below: the rules
database, the rule engine and the glue around them. The brief asks for the
simplest solution that satisfies all requirements.

## Architecture

```mermaid
flowchart LR
    CD[(Customer Data<br/>external system)]
    CB([Core Banking])
    GC([Grafana Cloud<br/>Loki])

    subgraph BE[Benefit Evaluator - this repo]
        direction TB
        API[Axum HTTP API<br/>rules admin, batch status, health]
        ING[Batch ingester<br/>stream + aggregate CSV]
        ENG[Rule engine<br/>Zen Engine decisions]
        OUT[Benefit writer<br/>outbound CSV]
        DB[(OceanBase<br/>rules, versions,<br/>batches, audit log)]
        API --> DB
        ING --> ENG
        ENG -- load active rule versions --> DB
        ENG --> OUT
        ING -- batch state --> DB
    end

    CD -- SFTP /inbound<br/>monthly file --> ING
    OUT -- SFTP /outbound<br/>benefits file --> CB
    BE -- audit events --> GC
```

### Batch flow (planned, built over Days 2 to 6)

```mermaid
sequenceDiagram
    autonumber
    participant CD as Customer Data
    participant SFTP as SFTP server
    participant BE as Benefit Evaluator
    participant DB as OceanBase
    participant CB as Core Banking
    participant GC as Grafana Cloud

    CD->>SFTP: upload customer_transactions_YYYYMM.csv (+ .done marker)
    BE->>SFTP: poll /inbound, find complete file
    BE->>DB: register batch (file name + SHA-256), skip if already processed
    BE->>DB: load active rule versions for the period
    BE->>BE: stream rows, aggregate per customer, evaluate with Zen Engine
    BE->>SFTP: write customer_benefits_YYYYMM.csv to /outbound
    BE->>DB: mark batch done, store counts, append audit events
    BE-->>GC: ship audit events (structured logs)
    CB->>SFTP: pick up benefits file
```

## Design decisions

The guiding rule from the brief is **the simplest solution that satisfies all
the requirements**. Each choice below names what it solves and what it costs.

| # | Decision | Why | Trade-off |
|---|---|---|---|
| 1 | **Rules are data, not code.** Each benefit rule is a Zen Engine decision (JSON) stored in OceanBase. | Business can change programmes without a deploy; Zen decision tables are readable by non-engineers and can be edited in the GoRules visual editor. | Rule authors need to learn the JDM format (mitigated by the editor). |
| 2 | **Rule versions are immutable.** Editing a rule creates a new version; old versions are never updated or deleted. | Auditors can answer "which exact rule produced this benefit?" for any past batch. Every benefit row records the rule version used. | More rows; a small amount of version bookkeeping. |
| 3 | **SFTP instead of plain FTP.** | Plain FTP sends credentials and customer data in clear text, which a bank cannot accept. SFTP is the usual bank-to-bank file transfer. The brief's "FTP" box is kept, just secured. | Requires SSH keys or passwords to be managed. |
| 4 | **Streaming batch, one pass.** Read the CSV row by row, aggregate per customer, evaluate, write. | Handles millions of rows with flat memory; no extra queue or cluster needed. | A single evaluator instance per file (enough for monthly volume; can be sharded later by customer ID ranges). |
| 5 | **Idempotent batches.** A batch is keyed by file name + SHA-256 checksum; a `.done` marker signals a complete upload. | Safe re-runs: re-delivering the same file never produces duplicate benefits; half-uploaded files are never read. | Needs agreement with the sender on the marker file convention. |
| 6 | **Audit trail in two places.** An append-only `audit_events` table in OceanBase (system of record) and the same events shipped to Grafana Cloud as structured logs. | The DB copy is queryable and durable for regulators; Grafana Cloud gives dashboards, search and alerting. | Two sinks to keep consistent; the DB is the source of truth. |
| 7 | **Money as decimal, never float.** Amounts use `rust_decimal` and `DECIMAL(20,2)` columns. | Floating point cannot represent IDR amounts exactly. | Slightly more verbose arithmetic. |
| 8 | **One service, clean layers.** `http` → `domain` → `infra`; the domain layer has no I/O. | Simple to run and review; business logic is unit-testable without Docker. | Not microservices; can be split later if needed. |
| 9 | **Configuration from environment variables only**, secrets never logged. | 12-factor, works the same in Docker and locally; `Debug` output masks the DB password. | — |
| 10 | **Distroless, non-root runtime image.** | No shell or package manager in production, small attack surface (about 50 MB). | Debugging needs `docker compose logs` rather than a shell inside the container. |

## Features

Legend: ✅ done · 🚧 in progress · ⬜ planned

| Feature | Status | Day |
|---|---|---|
| Axum service with liveness (`/health/live`) and readiness (`/health/ready`, checks OceanBase) | ✅ | 1 |
| Typed configuration from environment, password masked in logs | ✅ | 1 |
| Structured JSON logging (`LOG_FORMAT=json`), graceful shutdown on SIGTERM | ✅ | 1 |
| Docker Compose stack: OceanBase CE (MySQL mode), SFTP server, app | ✅ | 1 |
| Multi-stage Dockerfile, distroless non-root runtime | ✅ | 1 |
| CI on GitHub Actions: `fmt`, `clippy -D warnings`, tests, Docker build | ✅ | 1 |
| Zen Engine wired in and proven with a cashback decision-table test | ✅ | 1 |
| Database schema and migrations (rules, rule versions, batches, benefits, audit) | ⬜ | 2 |
| Rule management API: create rule, publish new version, activate/deactivate, list history | ⬜ | 2 |
| Seed rules: credit card cashback (≥ IDR 10M/month), December mortgage rate | ⬜ | 3 |
| Rule loader: compile active rule versions from OceanBase into Zen decisions | ⬜ | 3 |
| SFTP ingest with `.done` marker, streaming CSV parsing, per-customer monthly aggregation | ⬜ | 4 |
| Idempotent batch registry (file name + checksum) | ⬜ | 4 |
| Parallel evaluation of customers against all active rules | ⬜ | 5 |
| Outbound benefits CSV to SFTP for Core Banking | ⬜ | 5 |
| Batch API: trigger a run, see status and counts | ⬜ | 5 |
| Append-only audit table + Grafana Cloud (Loki) shipping | ⬜ | 6 |
| End-to-end test (file in → benefits file out) | ⬜ | 6 |
| Test data generator (e.g. 1M transactions) and performance numbers | ⬜ | 7 |

## Getting started (macOS)

Tested target: MacBook Pro M-series (Apple Silicon), 16 GB RAM, OrbStack.
Intel Macs and Linux work the same way; all images are multi-arch.

### 1. Prerequisites

```bash
# Homebrew (skip if you have it): https://brew.sh
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"

# Docker runtime: OrbStack (lighter than Docker Desktop on Apple Silicon)
brew install orbstack
open -a OrbStack

# Rust toolchain (only needed to run tests or the app outside Docker)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
rustc --version   # 1.94 or newer
```

**Memory:** OceanBase "mini" mode uses about 6 GB. In OrbStack open
**Settings → System → Memory limit** and make sure it is at least **8 GB**.

### 2. Clone and configure

```bash
git clone https://github.com/izeah/batched-customer-benefit-evaluation.git
cd batched-customer-benefit-evaluation
cp .env.example .env      # local-only settings, git-ignored
```

### 3. Start the whole stack

```bash
make up          # = docker compose up -d --build
make ps          # wait until oceanbase shows "healthy" (2-5 minutes on first boot)
```

### 4. Check it works

```bash
curl -s localhost:8080/health/live
# {"status":"ok"}

curl -s localhost:8080/health/ready
# {"status":"ready","database":"up"}     (503 "not_ready" while OceanBase boots)
```

Other useful commands (`make` lists them all):

```bash
make logs        # follow all logs
make sql         # SQL shell inside OceanBase
make down        # stop, keep data
make reset       # stop and delete all data
```

### Running the app on the host instead (faster edit-compile loop)

```bash
make db          # start only OceanBase + SFTP in Docker
make run         # cargo run, reads .env, connects to 127.0.0.1:2881
```

### Service endpoints

| Service | Address | Credentials (local dev defaults from `.env.example`) |
|---|---|---|
| Benefit Evaluator API | http://localhost:8080 | – |
| OceanBase (MySQL protocol) | `127.0.0.1:2881`, database `benefit_evaluator` | user `root@test`, password `DB_PASSWORD` |
| SFTP | `sftp -P 2222 benefit@localhost` | password `SFTP_PASSWORD` |

The SFTP folders are bind-mounted to the host so you can drop and inspect files
directly: `./data/sftp/inbound` (customer data in) and `./data/sftp/outbound`
(benefits out).

## Demo

> The demo below describes the **target** experience. Steps marked ⬜ are not
> built yet and will be filled in as the matching day lands.

1. ✅ **Start the stack:** `make up`, then `curl localhost:8080/health/ready`.
2. ⬜ **Look at the rules:** `GET /api/rules` lists the two seeded programmes
   (credit card cashback, December mortgage rate) with their active version.
3. ⬜ **Generate a month of data:** a generator writes e.g. 100,000 customers'
   transactions for December 2026 to `./data/sftp/inbound/` plus a `.done` marker.
4. ⬜ **Run the batch:** the evaluator picks the file up from SFTP (or
   `POST /api/batches` triggers it), then `GET /api/batches/{id}` shows
   status, rows read, customers evaluated, benefits granted and duration.
5. ⬜ **See the output:** `./data/sftp/outbound/customer_benefits_202612.csv`
   lists each eligible customer, benefit code and the rule version used.
6. ⬜ **Change a rule live:** publish a new version of the cashback rule
   (say the threshold drops to IDR 8M), rerun for a new month, and compare.
   The old batch still points at the old version.
7. ⬜ **Follow the audit trail:** `GET /api/audit?batch_id=...` in the API and
   the same events in Grafana Cloud (Explore → Loki).
8. ⬜ **Idempotency:** drop the same file again; it is detected and skipped,
   and the skip itself is audited.

## Project layout

```text
.
├── src/
│   ├── main.rs          # bootstrap: config, logging, DB pool, HTTP server, graceful shutdown
│   ├── lib.rs           # crate root, module map
│   ├── config.rs        # typed config from env vars (+ unit tests)
│   ├── state.rs         # shared state passed to handlers
│   ├── http/            # Axum routes and handlers (health today)
│   ├── domain/          # business logic, no I/O (rules, evaluation, aggregation)
│   └── infra/           # adapters: OceanBase (db.rs), SFTP, Grafana Cloud
├── tests/               # integration tests (HTTP, Zen Engine)
├── migrations/          # SQL migrations (from Day 2)
├── docs/learning/       # daily learning notes (Bahasa Indonesia)
├── Dockerfile           # multi-stage build -> distroless runtime
├── docker-compose.yml   # oceanbase + sftp + app
├── Makefile             # shortcuts for common commands
└── .env.example         # configuration template (copy to .env)
```

## Development

```bash
make test        # unit + integration tests (no Docker needed)
make check       # what CI runs: fmt check, clippy -D warnings, tests
```

Environment variables (see `.env.example` for the full list):

| Variable | Default | Meaning |
|---|---|---|
| `APP_HTTP_ADDR` | `0.0.0.0:8080` | HTTP bind address |
| `DB_HOST` / `DB_PORT` | `127.0.0.1` / `2881` | OceanBase address |
| `DB_USER` | `root@test` | OceanBase user (`user@tenant`) |
| `DB_PASSWORD` | empty | OceanBase password |
| `DB_NAME` | `benefit_evaluator` | Database name |
| `DB_MAX_CONNECTIONS` | `10` | Pool size |
| `LOG_FORMAT` | pretty | `json` for one JSON object per line |
| `RUST_LOG` | `info,...` | Log level filter |

## Timeline

Seven working days, 4 to 6 hours each, plus one buffer day.

| Day | Date | Scope | Status |
|---|---|---|---|
| 1 | Sat 12 Dec 2026 | Project setup: Rust/Axum skeleton, config, health checks, Dockerfile, Compose with OceanBase + SFTP, CI, README | ✅ Done (started early, 11 Dec) |
| 2 | Sun 13 Dec | Database schema + migrations; rule API with immutable versions | ⬜ |
| 3 | Mon 14 Dec | Zen Engine rules (cashback, December mortgage), load active versions from DB, unit tests | ⬜ |
| 4 | Tue 15 Dec | SFTP ingest, streaming CSV parsing, per-customer monthly aggregation, idempotent batches | ⬜ |
| 5 | Wed 16 Dec | Parallel evaluation, outbound benefits file, batch API | ⬜ |
| 6 | Thu 17 Dec | Audit trail (append-only table + Grafana Cloud), end-to-end test | ⬜ |
| 7 | Fri 18 Dec | Large test data, performance numbers, final README and demo, submit | ⬜ |
| – | Sat 19 Dec | Buffer | – |

## Troubleshooting

| Symptom | Fix |
|---|---|
| `oceanbase` stays `starting` for a long time | First boot takes 2 to 5 minutes. Watch `docker compose logs -f oceanbase` until it prints `boot success!`. |
| `oceanbase` exits / `boot failed!` | Usually not enough memory. Raise the OrbStack memory limit to 8 GB or more, then `make reset && make up`. |
| `/health/ready` returns 503 | OceanBase is still booting or unreachable; check `make ps`. |
| `429 Too Many Requests` when pulling images | Docker Hub's anonymous pull limit. Run `docker login`, or wait an hour. |
| Port 2881, 2222 or 8080 already in use | Stop the other process or change the left side of the port mapping in `docker-compose.yml`. |

## License

MIT, see [LICENSE](LICENSE).
