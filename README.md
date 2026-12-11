# Batched Customer Benefit Evaluation

A **Benefit Evaluator** for a bank: every month it receives pooled customer
data over SFTP, evaluates each customer against business rules that can change
at any time (Zen Engine decisions stored in OceanBase), sends the benefits each
customer is eligible for to Core Banking over SFTP, and keeps a tamper-evident
audit trail in OceanBase that is also shipped to Grafana Cloud.

| | |
|---|---|
| Core backend | Rust 2024 + [Axum](https://github.com/tokio-rs/axum) 0.8 on Tokio |
| Rule engine | [Zen Engine](https://github.com/gorules/zen) 2.1 (GoRules JDM decisions) |
| Database | [OceanBase](https://github.com/oceanbase/oceanbase) CE 4.4 LTS, MySQL mode (via `sqlx`) |
| File transfer | SFTP (OpenSSH server container, pure-Rust client `russh`) |
| Audit trail | Append-only, hash-chained table in OceanBase + export to Grafana Cloud Logs (Loki) |
| Deployment | Docker Compose; multi-arch images (amd64 and Apple Silicon arm64); distroless runtime |

**Measured** (conditions in [docs/LOADTEST.md](docs/LOADTEST.md); every run
checks the output is exactly right):

| Run | Batch | API dry-run |
|---|---|---|
| CI, real OceanBase, app in Docker, 4 vCPU | 200k customers / 1.1M rows in **2.8 s** (~393k rows/s) | **26k TPS**, p99 5.7 ms |
| Dev container, MySQL 8 stand-in, 4 vCPU | 1M customers / 5.5M rows in **16.6 s** (~333k rows/s), peak ~1 GB RAM | **35.7k TPS**, p99 4.0 ms |

**Interview notes:** [docs/DESIGN-NOTES.md](docs/DESIGN-NOTES.md)
(Bahasa Indonesia: [docs/DESIGN-NOTES.id.md](docs/DESIGN-NOTES.id.md)): why each
decision, alternatives, obstacles, debugging, Rust vs Go, system design.

---

## Contents

- [The problem](#the-problem)
- [Architecture](#architecture)
- [How a batch works](#how-a-batch-works)
- [Design decisions](#design-decisions)
- [Features](#features)
- [Getting started (macOS)](#getting-started-macos)
- [Demo](#demo)
- [API reference](#api-reference)
- [Audit trail in Grafana (Cloud or local)](#audit-trail-in-grafana-cloud-or-local)
- [Testing and load testing](#testing-and-load-testing)
- [Project layout](#project-layout)
- [Configuration](#configuration)
- [Timeline](#timeline)
- [Troubleshooting](#troubleshooting)

---

## The problem

The bank runs benefit programmes based on customers' transactions, for example:

- **Credit card cashback:** customers whose credit card purchases add up to
  **IDR 10,000,000 or more in a month** receive cashback (implemented as 1%,
  capped at IDR 500,000; the numbers live in the rule, not in code).
- **December mortgage rate:** customers who **apply for a mortgage in December**
  receive a lower rate (implemented as 0.50 percentage points).

These programmes "are not exhaustive and may change anytime", so rules cannot
be hard-coded. An external Customer Data system sends pooled customer data
every month; the Benefit Evaluator decides which benefits apply and sends the
result to Core Banking. Because this is a bank, every action leaves an audit trail.

## Architecture

```mermaid
flowchart LR
    CD[(Customer Data<br/>external system)]
    CB([Core Banking])
    GC([Grafana Cloud<br/>Loki])

    subgraph BE[Benefit Evaluator - this repo, one Rust service]
        direction TB
        SCH[Scheduler / POST /api/batches/scan]
        PIPE[Batch pipeline<br/>stream, validate, aggregate]
        ENG[Zen Engine<br/>parallel evaluation]
        API[Axum API<br/>rules, batches, audit, dry-run]
        EXP[Audit exporter<br/>transactional outbox]
        DB[(OceanBase<br/>rules + immutable versions<br/>batches, benefits<br/>hash-chained audit log)]
        SCH --> PIPE --> ENG
        ENG -- active rule versions --> DB
        PIPE -- batch, benefits, audit --> DB
        API --> DB
        EXP -- read new events --> DB
    end

    CD -- SFTP files/inbound<br/>CSV + .done marker --> PIPE
    PIPE -- SFTP files/outbound<br/>CSV + .done marker --> CB
    EXP -- Loki push API --> GC
```

Inside the service: `http` (routing) → `service` (use cases) → `domain` (pure
logic, no I/O) + `infra` (OceanBase, SFTP, Loki). See
[DESIGN-NOTES §3](docs/DESIGN-NOTES.md#3-why-this-architecture).

## How a batch works

```mermaid
sequenceDiagram
    autonumber
    participant CD as Customer Data
    participant SFTP as SFTP server
    participant BE as Benefit Evaluator
    participant DB as OceanBase
    participant CB as Core Banking
    participant GC as Grafana Cloud

    CD->>SFTP: customer_events_202612.csv, then .done (contains SHA-256)
    BE->>SFTP: scheduler finds a file with its .done marker
    BE->>BE: download, SHA-256 while streaming, compare with marker
    BE->>DB: claim file by SHA-256 (already done? skip + audit)
    BE->>DB: load + compile ACTIVE rule versions (snapshot stored on the batch)
    BE->>BE: stream CSV, validate rows, aggregate per customer
    BE->>BE: evaluate customers on N threads with Zen Engine
    BE->>DB: store granted benefits
    BE->>SFTP: upload customer_benefits_202612.csv (.part, rename), then .done
    BE->>DB: batch COMPLETED + audit event (one transaction)
    BE->>SFTP: move inbound file to files/archive
    BE-->>GC: exporter ships new audit events
    CB->>SFTP: picks up the benefits file
```

Failure anywhere between loading rules and uploading = batch `FAILED` with the
reason, partial rows removed, `BATCH_FAILED` audited, **nothing sent to Core
Banking**. If more than 1% of rows are invalid (configurable) the whole file is
rejected; otherwise invalid rows are skipped and listed.

### Files

Inbound `customer_events_YYYYMM.csv` (one row per event):

```csv
customer_id,event_id,event_date,product,event_type,amount
C000000001,E000000000001,2026-12-03,CREDIT_CARD,PURCHASE,1500000.50
C000000001,E000000000002,2026-12-09,MORTGAGE,APPLICATION,850000000.00
```

Outbound `customer_benefits_YYYYMM.csv` (one row per benefit granted):

```csv
batch_id,period,customer_id,benefit_code,rule_version,payload
01a26574-...,2026-12,C000000001,CC_CASHBACK,1,"{""benefitType"":""CASHBACK"",""cashbackAmount"":""15000.01"",""cashbackRate"":""0.01"",""currency"":""IDR""}"
01a26574-...,2026-12,C000000001,MORTGAGE_DEC_RATE,1,"{""benefitType"":""MORTGAGE_RATE_DISCOUNT"",""rateDiscountPct"":""0.5""}"
```

Each file is followed by a `.done` marker that contains the file's SHA-256.

## Design decisions

The guiding rule from the brief is **the simplest solution that satisfies all
the requirements**. Full reasoning, alternatives and trade-offs:
[DESIGN-NOTES §5](docs/DESIGN-NOTES.md#5-key-design-decisions-and-the-alternatives-considered).

| # | Decision | Why |
|---|---|---|
| 1 | **Rules are data**: Zen decisions (JSON) in OceanBase | Programmes change without a deploy; decision tables are readable by the business and editable in the GoRules editor. |
| 2 | **Immutable rule versions**; activation moves a pointer | Any past benefit can be explained: each benefit row and each batch records the exact rule version. |
| 3 | **Generic monthly aggregate** `events[product][type] = {count, sum, firstDate, lastDate}` | A new programme on a new product needs only a new rule. |
| 4 | **SFTP instead of plain FTP** | Plain FTP sends credentials and customer data in clear text. |
| 5 | **Streaming single pass + parallel evaluation** | Millions of rows with memory proportional to customers, not rows; no queue or cluster needed. |
| 6 | **Idempotency by content hash, `.done` markers, atomic `.part` rename** | Re-sent files are never processed twice; half-written files are never read or published. |
| 7 | **All-or-nothing batches** with a reject threshold | No partial month of benefits reaches Core Banking. |
| 8 | **Audit in OceanBase (system of record) + Grafana Cloud (copy)** via a transactional outbox | Nothing lost when Grafana Cloud is down; changes and their audit commit together. |
| 9 | **Hash-chained audit log** with `/api/audit/verify` | Editing or deleting any past audit row is detectable. |
| 10 | **Exact money** (`rust_decimal` end to end, also inside Zen) | `9,999,999.99` never becomes `10,000,000`. |
| 11 | **One stateless service, clean layers** | Simple to run and review; more instances can share the work safely. |
| 12 | **Distroless non-root image, config from env, secrets masked in logs** | Small attack surface; nothing secret in the repo or the logs. |

## Features

| Feature | Status |
|---|---|
| Axum service, liveness `/health/live`, readiness `/health/ready` (checks OceanBase) | ✅ |
| OceanBase schema migrations at startup; default rules seeded on first start | ✅ |
| Rule management API: create, new version (validated before saving), activate, deactivate, history | ✅ |
| Dry-run evaluation API (active rules or a specific version) for testing a rule before activating it | ✅ |
| SFTP polling scheduler + manual trigger; `.done` marker and checksum verification | ✅ |
| Streaming CSV parsing with per-row validation; rejected rows stored with reasons | ✅ |
| Per-customer monthly aggregation with exact decimals | ✅ |
| Parallel evaluation with Zen Engine (one thread per core) | ✅ |
| Outbound benefits CSV to SFTP with atomic publish and checksum marker | ✅ |
| Idempotent batches (same file content processed once), retry by re-upload after failure | ✅ |
| Batch API: list, detail with per-phase timings, rejections; customer benefit history | ✅ |
| Hash-chained, append-only audit log + verification endpoint | ✅ |
| Audit export to Grafana Cloud Logs (Loki) via transactional outbox; local Loki + Grafana profile | ✅ |
| Structured JSON logging, graceful shutdown | ✅ |
| Multi-stage Dockerfile, distroless non-root runtime, multi-arch compose stack | ✅ |
| Unit tests, HTTP tests, end-to-end test, load test with correctness check | ✅ |
| CI: fmt, clippy, tests, e2e + load test against real OceanBase in GitHub Actions | ✅ |
| Authentication / maker-checker approval for rule changes | ⬜ out of scope, see DESIGN-NOTES §11 |

## Getting started (macOS)

Target: MacBook Pro with Apple Silicon (M-series), 16 GB RAM, OrbStack. Intel
Macs and Linux work the same way; all images are multi-arch.

### 1. Prerequisites

```bash
# Homebrew (skip if installed): https://brew.sh
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"

# Docker runtime: OrbStack (light on Apple Silicon)
brew install orbstack
open -a OrbStack

# Rust toolchain (for tests, the data generator and running outside Docker)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
rustc --version   # 1.94 or newer

# Optional: jq for the demo, oha for the API load test
brew install jq oha
```

**Memory:** OceanBase "mini" mode uses about 6 GB. In OrbStack open
**Settings → System → Memory limit** and set at least **8 GB**.

### 2. Clone and configure

```bash
git clone https://github.com/izeah/batched-customer-benefit-evaluation.git
cd batched-customer-benefit-evaluation
cp .env.example .env      # local-only settings, git-ignored
```

### 3. Start the stack

```bash
make up          # builds the app image and starts oceanbase + sftp + app
make ps          # wait until oceanbase is "healthy" (2-5 minutes on first boot)
curl -s localhost:8080/health/ready
# {"status":"ready","database":"up"}
```

`make` lists every shortcut (`make logs`, `make sql`, `make down`, `make reset`, ...).

### Running the app on the host (faster edit-compile loop)

```bash
make db          # only OceanBase + SFTP in Docker
make run         # cargo run, reads .env (DB at 127.0.0.1:2881, SFTP at 127.0.0.1:2222)
```

## Demo

Everything below runs against the local stack (`make up`). The SFTP folders are
mounted on your Mac at `./data/sftp/{inbound,outbound,archive}`, so you can open
them in Finder.

**1. The rules from the brief are already there**

```bash
curl -s localhost:8080/api/rules | jq '.[] | {code, active_version, description}'
```

**2. Try a customer without running a batch (dry run)**

```bash
curl -s -X POST localhost:8080/api/evaluate -H 'content-type: application/json' -d '{
  "customer_id": "C1", "period": "2026-12",
  "events": [
    {"event_date": "2026-12-03", "product": "CREDIT_CARD", "event_type": "PURCHASE",    "amount": "12500000.00"},
    {"event_date": "2026-12-09", "product": "MORTGAGE",    "event_type": "APPLICATION", "amount": "900000000"}
  ]}' | jq
# -> CC_CASHBACK (cashbackAmount "125000") and MORTGAGE_DEC_RATE (rateDiscountPct "0.5")
```

**3. The Customer Data system delivers December's file**

```bash
make demo-data   # 10,000 customers, 20 invalid rows, into ./data/sftp/inbound (+ .done)
cat data/sftp/customer_events_202612.expected.json   # what the result must be
```

**4. Run the batch** (or wait up to 30 s for the scheduler)

```bash
make scan
# {"files":[{"outcome":"completed","file":"customer_events_202612.csv","batch_id":"01a2...","benefits_granted":1216}]}
curl -s localhost:8080/api/batches | jq '.[0] | {status, rows_read, rows_rejected, customers_evaluated, benefits_granted, timings, customers_per_second}'
```

**5. See the output for Core Banking**

```bash
head -3 data/sftp/outbound/customer_benefits_202612.csv
cat data/sftp/outbound/customer_benefits_202612.csv.done      # SHA-256 of the file
curl -s "localhost:8080/api/batches/<batch_id>/rejections" | jq '.[0]'   # why rows were rejected
```

**6. Send the same file again: it is skipped, not paid twice**

```bash
make demo-data && make scan
# {"files":[{"outcome":"duplicate","original_batch_id":"01a2..."}]}
```

**7. The business changes the rule live** (threshold 10M → 5M as a new version)

```bash
curl -s localhost:8080/api/rules/CC_CASHBACK/versions/1 | jq '.decision' \
  | sed 's/>= 10000000/>= 5000000/' \
  | jq '{decision: ., change_note: "Year-end promo: 5M threshold", activate: true}' \
  | curl -s -X POST localhost:8080/api/rules/CC_CASHBACK/versions \
      -H 'content-type: application/json' -H 'X-Actor: faiz' -d @- | jq '{code, active_version}'
cargo run --release --bin gen-data -- --customers 10000 --period 202611 --out ./data/sftp/inbound
make scan        # November batch uses CC_CASHBACK v2; the December batch still points at v1
```

**8. Follow and verify the audit trail**

```bash
curl -s "localhost:8080/api/audit?limit=50" | jq '.[] | {id, action, actor, entity_id}'
curl -s localhost:8080/api/audit/verify
# {"valid":true,"events_checked":9,...}
```

**9. (Optional) See it in Grafana:** follow
[Audit trail in Grafana](#audit-trail-in-grafana-cloud-or-local), then query
`{app="benefit-evaluator", kind="audit"} | json` in Explore.

## API reference

Mutating calls require an `X-Actor` header (who is making the change; it is
written to the audit log). Errors are `{"error": {"code", "message"}}`.

| Method | Path | Purpose |
|---|---|---|
| GET | `/health/live` | Process is up |
| GET | `/health/ready` | Database reachable (503 otherwise) |
| GET | `/api/rules` | All rules with active and latest version |
| POST | `/api/rules` | Create a rule `{code, name, description, decision, change_note, activate}` |
| GET | `/api/rules/{code}` | Rule with version history |
| POST | `/api/rules/{code}/versions` | New immutable version `{decision, change_note, activate}` (validated first) |
| GET | `/api/rules/{code}/versions/{v}` | One version including its decision JSON and checksum |
| POST | `/api/rules/{code}/activate` | `{version}`: make a version active |
| POST | `/api/rules/{code}/deactivate` | Stop a programme |
| POST | `/api/evaluate[?rule=&version=]` | Dry-run one customer `{customer_id, period, events[]}` |
| POST | `/api/batches/scan[?wait=true]` | Process inbound files now (202, or the report with `wait=true`) |
| GET | `/api/batches` | Recent batches with counts, timings, throughput |
| GET | `/api/batches/{id}` | One batch |
| GET | `/api/batches/{id}/rejections` | Rejected rows with line number and reason |
| GET | `/api/customers/{id}/benefits` | Benefits a customer received, per period |
| GET | `/api/audit?batch_id=&entity_type=&entity_id=&after_id=&limit=` | Audit events |
| GET | `/api/audit/verify` | Recompute the hash chain, report the first broken event |
| GET | `/api/audit/export` | Grafana Cloud export status (cursor, last error) |

## Audit trail in Grafana (Cloud or local)

Every audit event is in the `audit_events` table (system of record). When
`LOKI_URL` is set, a background exporter also pushes each event to Loki, one
log line per event, labels `app="benefit-evaluator"`, `kind="audit"`, `env`, `action`.

### Grafana Cloud (one-time setup, about 5 minutes)

You need three values: the Loki **URL**, the Loki **User** (a number), and an
**access policy token** that can write logs. Never paste the token into chat,
issues or commits; it only goes into your local `.env`.

1. Sign in at <https://grafana.com> and open the **Cloud Portal**. Select your stack.
2. On the **Loki** card click **Details**. Copy the **URL** (for example
   `https://logs-prod-020.grafana.net`) and the **User** (a number such as `1234567`).
3. Open your Grafana stack, then **Administration → Users and access → Cloud access policies**.
4. Click **Create access policy**. Display name: `benefit-evaluator-audit`.
   Realm: this stack. Scopes: tick **logs: Write** only. Click **Create**.
5. On the new policy click **Add token**, give it a name and (recommended) an
   expiration date, click **Create**, then **Copy to clipboard**. The token is
   shown only once.
6. Put the values in your local `.env`:

   ```bash
   LOKI_URL=https://logs-prod-020.grafana.net   # your URL from step 2, no path
   LOKI_USER=1234567                            # your User from step 2
   LOKI_TOKEN=glc_...                           # the token from step 5
   LOKI_ENV_LABEL=local
   ```

7. Restart the app and check the exporter:

   ```bash
   docker compose up -d app
   curl -s localhost:8080/api/audit/export
   # {"enabled":true,"last_exported_id":12,"last_error":null,...}
   ```

8. In Grafana Cloud open **Explore**, pick the Logs data source
   (`grafanacloud-<stack>-logs`) and run:
   `{app="benefit-evaluator", kind="audit"} | json`

If `last_error` shows `HTTP 401`, the User or token is wrong; `HTTP 403` means
the policy lacks the `logs:write` scope. Grafana docs:
[access policies and tokens](https://grafana.com/docs/grafana-cloud/security-and-account-management/authentication-and-permissions/access-policies/create-access-policies/),
[finding the Loki endpoint](https://grafana.com/docs/grafana-cloud/send-data/logs/authenticate-to-query-logs/).

### Local Loki + Grafana (no account needed)

```bash
echo 'LOKI_URL=http://loki:3100' >> .env
make up-observability        # oceanbase + sftp + app + loki + grafana
open http://localhost:3000   # Grafana, Loki data source pre-configured; Explore -> {app="benefit-evaluator"}
```

## Testing and load testing

```bash
make test        # unit + HTTP tests (no Docker needed)
make check       # what CI runs: fmt check, clippy -D warnings, tests
make db && make e2e        # end-to-end test against OceanBase + SFTP
make up && make loadtest   # batch (200k customers) + 30 s API load test
CUSTOMERS=1000000 make loadtest
```

- The **end-to-end test** (`tests/e2e.rs`) uses its own database and SFTP
  folders, and checks: exact counts and cashback total, outbound checksum,
  duplicate skip, a new rule version changing results, a bad file failing as a
  whole with nothing sent, customer history, audit verification, Loki export.
- The **load test** (`scripts/loadtest.sh`) fails if the output does not match
  the generator's expected result. Results: [docs/LOADTEST.md](docs/LOADTEST.md).
- **CI** runs everything on GitHub Actions, including the e2e and load test
  against the real OceanBase image, and checks that audit events reached Loki.

## Project layout

```text
.
├── src/
│   ├── main.rs              # bootstrap: config, DB wait + migrate + seed, scheduler, exporter, HTTP
│   ├── config.rs            # typed config from env (secrets masked)
│   ├── error.rs             # HTTP error type
│   ├── state.rs             # shared state, cached compiled rules for the dry-run API
│   ├── domain/              # pure logic: period, customer events + aggregation, evaluation (Zen), audit chain
│   ├── service/             # use cases: rules, batch pipeline, scheduler, audit export
│   ├── infra/               # OceanBase stores, SFTP client, Loki client
│   ├── http/                # Axum routes: health, rules, evaluate, batches, audit
│   ├── testdata.rs          # deterministic data generator with expected results
│   └── bin/gen_data.rs      # CLI for the generator
├── rules/                   # the two programmes from the brief (Zen JDM), seeded on first start
├── migrations/              # SQL schema
├── tests/                   # health (HTTP), zen_smoke, e2e
├── scripts/loadtest.sh      # batch + API load test with correctness check
├── docs/                    # DESIGN-NOTES (EN/ID), LOADTEST, learning notes (ID)
├── docker/                  # Grafana provisioning for the local observability profile
├── Dockerfile               # multi-stage build -> distroless non-root runtime
├── docker-compose.yml       # oceanbase + sftp + app (+ loki + grafana profile)
└── Makefile                 # shortcuts
```

## Configuration

All settings are environment variables (`.env` for local runs; see `.env.example`).

| Variable | Default | Meaning |
|---|---|---|
| `APP_HTTP_ADDR` | `0.0.0.0:8080` | HTTP bind address |
| `DB_HOST` / `DB_PORT` | `127.0.0.1` / `2881` | OceanBase address |
| `DB_USER` / `DB_PASSWORD` / `DB_NAME` | `root@test` / – / `benefit_evaluator` | OceanBase credentials (`user@tenant`) |
| `DB_MAX_CONNECTIONS` | `10` | Pool size |
| `SFTP_HOST` / `SFTP_PORT` | `127.0.0.1` / `2222` | SFTP server |
| `SFTP_USER` / `SFTP_PASSWORD` | `benefit` / – | SFTP credentials |
| `SFTP_HOST_KEY_FINGERPRINT` | empty | Pin the server key (`SHA256:...`); empty accepts any (dev only) |
| `SFTP_INBOUND_DIR` / `SFTP_OUTBOUND_DIR` / `SFTP_ARCHIVE_DIR` | `files/inbound` / `files/outbound` / `files/archive` | Remote folders |
| `SCHEDULER_ENABLED` / `POLL_INTERVAL_SECS` | `true` / `30` | Automatic polling |
| `BATCH_MAX_REJECT_RATIO` | `0.01` | Fail the file above this share of invalid rows |
| `EVAL_WORKERS` | number of CPUs | Evaluation threads |
| `INSERT_CHUNK_SIZE` | `1000` | Rows per multi-row INSERT |
| `WORK_DIR` | system temp | Local scratch space |
| `LOKI_URL` / `LOKI_USER` / `LOKI_TOKEN` / `LOKI_ENV_LABEL` | empty / – / – / `local` | Audit export; empty URL disables it |
| `SEED_DEFAULT_RULES` | `true` | Seed the two programmes when the rule table is empty |
| `LOG_FORMAT` / `RUST_LOG` | pretty / `info,...` | `json` for one JSON object per line |

## Timeline

Planned as seven working days of 4 to 6 hours, plus one buffer day.

| Day | Date | Scope | Status |
|---|---|---|---|
| 1 | Sat 12 Dec 2026 | Setup: Rust/Axum skeleton, config, health checks, Dockerfile, Compose (OceanBase + SFTP), CI | ✅ Done |
| 2 | Sun 13 Dec | Schema + migrations; rule API with immutable versions | ✅ Done |
| 3 | Mon 14 Dec | Zen rules (cashback, December mortgage), load active versions from DB, unit tests | ✅ Done |
| 4 | Tue 15 Dec | SFTP ingest, streaming CSV, per-customer aggregation, idempotent batches | ✅ Done |
| 5 | Wed 16 Dec | Parallel evaluation, outbound file, batch API | ✅ Done |
| 6 | Thu 17 Dec | Audit trail (hash-chained table + Grafana Cloud), end-to-end test | ✅ Done |
| 7 | Fri 18 Dec | Data generator, load test, documentation, demo | ✅ Done |
| – | Sat 19 Dec | Buffer | – |

## Troubleshooting

| Symptom | Fix |
|---|---|
| `oceanbase` stays `starting` | First boot takes 2 to 5 minutes; `docker compose logs -f oceanbase` until `boot success!`. |
| `oceanbase` exits / `boot failed!` | Not enough memory. Raise the OrbStack memory limit to 8 GB or more, then `make reset && make up`. |
| `/health/ready` returns 503 | OceanBase still booting or unreachable; check `make ps`. |
| A file stays in `data/sftp/inbound` | It needs a `<name>.done` marker next to it. `POST /api/batches/scan?wait=true` shows the reason (`"outcome":"waiting"`). |
| Batch `FAILED` | `GET /api/batches/{id}` shows `error`; `.../rejections` lists bad rows. Fix the file and upload it again to retry. |
| `/api/audit/export` shows `HTTP 401/403` | Wrong Loki User/token, or the token lacks `logs:write` (see Grafana section). |
| `429 Too Many Requests` pulling images | Docker Hub's anonymous pull limit. `docker login`, or wait. |
| Ports 2881, 2222, 8080, 3000, 3100 in use | Stop the other process or change the left side of the port mapping in `docker-compose.yml`. |

## License

MIT, see [LICENSE](LICENSE).
