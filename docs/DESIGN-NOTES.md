# Design notes

Interview preparation for the Batched Customer Benefit Evaluation take-home.
Each section answers one question a reviewer is likely to ask. Numbers come
from real runs; see [LOADTEST.md](LOADTEST.md) for the conditions.

Bahasa Indonesia: [DESIGN-NOTES.id.md](DESIGN-NOTES.id.md).

---

## 1. Why does this project exist? What problem does it solve?

A bank runs benefit programmes (cashback, lower mortgage rates, ...) based on
what customers did in a month. Today's examples:

- credit card purchases of at least IDR 10,000,000 in a month earn cashback;
- applying for a mortgage in December earns a lower rate.

Three things make this hard:

1. **The rules change all the time.** Marketing launches and ends programmes
   every month. If every change needs a developer and a deployment, the bank is
   slow and the code fills up with dead `if` statements.
2. **The volume is large.** "Millions of customers transact every day." The
   monthly file has millions of rows.
3. **It is a bank.** Every decision must be explainable later: which rule, which
   version, which data, who changed what, and proof that nobody tampered with
   the record.

The Benefit Evaluator takes the monthly customer data, decides who gets which
benefit using rules that the business can change without a deploy, sends the
result to Core Banking, and keeps an audit trail that can prove its own integrity.

## 2. How does the app work, step by step?

```text
Customer Data system                   Benefit Evaluator                             Core Banking
--------------------                   -----------------                             ------------
upload customer_events_202612.csv  -->  1. worker: scheduled scan (every 30 s), or a scan
                                           request queued by POST /api/batches/scan
upload customer_events_202612.csv.done  2. sees the .done marker -> file is complete
   (marker contains the file SHA-256)   3. downloads the file, computing SHA-256 while streaming
                                        4. checks the hash against the marker
                                        5. claims the file by hash in OceanBase (idempotency),
                                           as a lease renewed every 30 s while it works
                                        6. loads the ACTIVE rule versions, compiles them once
                                        7. streams the CSV: validates each row,
                                           folds valid rows into one aggregate per customer
                                        8. evaluates every customer with Zen Engine
                                           on N threads (N = CPU cores)
                                        9. stores granted benefits in OceanBase
                                       10. writes customer_benefits_202612.csv
                                       11. uploads it as .part, renames it, then
                                           writes the .done marker with its SHA-256   --> picks up the file
                                       12. marks the batch COMPLETED + writes the audit
                                           event in ONE transaction
                                       13. archives the inbound file
                                       14. the audit exporter (also in the worker) ships
                                           new audit events to Grafana Cloud (Loki)
```

Steps 1 to 14 all run in the **worker** process. The **API** process only
serves HTTP: rule management, dry-run, batch and audit queries, and queueing
manual scan requests. See section 5.10.

If anything fails between 6 and 11, the batch is marked FAILED with the reason,
partial benefit rows are deleted, a `BATCH_FAILED` audit event is written, and
**nothing is sent to Core Banking**. It is all or nothing.

### The rule contract

Each rule is a Zen Engine decision (JSON, "JDM"). Its input is the customer's month:

```json
{
  "customerId": "C000000042",
  "period": { "year": 2026, "month": 12, "key": "2026-12" },
  "events": {
    "CREDIT_CARD": { "PURCHASE":    { "count": 14, "sum": 12500000.00, "firstDate": "2026-12-01", "lastDate": "2026-12-30" } },
    "MORTGAGE":    { "APPLICATION": { "count": 1,  "sum": 850000000,   "firstDate": "2026-12-09", "lastDate": "2026-12-09" } }
  }
}
```

It must return `{"eligible": true|false, ...}`; when eligible, every other field
is the benefit payload sent to Core Banking. The cashback rule is a decision
table: `events.CREDIT_CARD.PURCHASE.sum ?? 0 >= 10000000` gives
`cashbackAmount = round(min([sum * 0.01, 500000]), 2)`.

The aggregate is **generic** (`events[product][event_type]`). A new programme on
a new product, for example "deposit 50M into savings", is a new rule only. No
code change, no deploy.

## 3. Why this architecture?

The brief fixes the boxes: Customer Data -> FTP -> Benefit Evaluator (rules DB +
Zen Engine) -> FTP -> Core Banking, audit to Grafana Cloud. Inside the box, the
brief asks for **the simplest solution that satisfies all requirements**. So:

- **One codebase and one image, two processes, not microservices.** One Rust
  binary does ingestion, evaluation, output, the rule admin API and the audit
  export, but it runs in two roles: `api` (HTTP only) and `worker` (the
  scheduler, the batch pipeline and the audit export), plus a one-shot
  `migrate` job. They share only the database; there are no service-to-service
  calls, no message broker and no cluster scheduler. Section 5.10 explains why
  the split is worth it and why it stops there.
- **The database is the only state.** Rules, versions, batches, the idempotency
  registry, scan requests and the audit log all live in OceanBase. Both
  processes are stateless, so more of either can be started at any time (see
  section 7).
- **Layers inside the service:** `http` (routing, JSON) -> `service` (use cases)
  -> `domain` (pure business logic, no I/O) + `infra` (OceanBase, SFTP, Loki).
  The domain layer is unit tested without Docker; the rule engine, aggregation,
  validation and the audit hash chain all live there.

## 4. Which system design approach and patterns, and why?

| Pattern | Where | Why |
|---|---|---|
| **Batch processing, streaming single pass** | parse + aggregate | Monthly data, millions of rows. Read once, constant memory per row, memory grows only with the number of customers. |
| **Rules as data (business rules engine)** | Zen Engine decisions stored in OceanBase | Rules change without deploys; business can read decision tables; the GoRules editor can edit them visually. |
| **Immutable versioning / append-only** | `benefit_rule_versions`, `audit_events` | Old versions are never updated, so any past batch can be explained and re-run exactly. Every batch stores the rule versions it used; every benefit row stores its rule version. |
| **Idempotent consumer** | `inbound_files` keyed by SHA-256 | FTP senders retry and re-send. The same content is processed once; duplicates are skipped and audited. A failed file can be retried by re-uploading it. |
| **Completion marker + checksum** | `.done` files | Never read a half-uploaded file; detect corrupted transfers. Same convention outbound for Core Banking. |
| **Atomic publish** | upload `.part`, rename | Core Banking never sees a partial file. |
| **All-or-nothing batch** | failure path | A bank should not pay half a month of cashback because row 3,000,001 was bad. A reject threshold (default 1%) decides between "skip bad rows" and "stop". |
| **Transactional outbox** | audit export to Loki | Audit events are written in the same DB transaction as the change. A background exporter ships them to Grafana Cloud using a cursor. If Grafana Cloud is down, nothing is lost. |
| **Hash chain (tamper evidence)** | `audit_events.prev_hash/hash` | Any edit or deletion of a past audit row breaks the chain; `GET /api/audit/verify` finds the first broken event. |
| **API / worker split** | `benefit-evaluator api` and `... worker` | Request traffic and background work have different load, failure and scaling profiles; separating them keeps a 5M-row batch from slowing the API and lets each restart and scale on its own. |
| **Database as a work queue** | `scan_requests` | The API hands a manual scan to the worker without knowing where it runs. A conditional `UPDATE ... WHERE status = 'PENDING'` lets exactly one worker take each request. |
| **Lease + heartbeat (with fencing)** | `inbound_files` claim | A claim expires unless renewed, so a dead worker never leaves a file stuck; the owner re-checks the claim before publishing and commits only while it still owns it, so a slow worker cannot publish after losing it. |
| **Leader election by lease** | `audit_export_cursor.lease_owner` | With several workers, exactly one exports to Loki at a time; the others take over if it stops. |
| **Data parallelism** | evaluation | Customers are independent, so they are split into chunks, one per CPU core. No locks during evaluation. |

## 5. Key design decisions and the alternatives considered

### 5.1 Where do rules live, and in what form?

- **Chosen:** Zen Engine JDM decisions stored as JSON in OceanBase, one row per
  immutable version, a pointer to the active version.
- **Alternatives rejected:**
  - *Hard-coded Rust functions per benefit.* Fastest to write, but every
    programme change is a code change, review, deploy. Fails "may change anytime".
  - *Rules as rows of thresholds (rule_type, field, operator, value).* Looks
    flexible, but you end up writing your own rule engine, and combinations
    (AND/OR, tiers, caps) get awkward fast. Zen already solves it and was
    required by the brief.
  - *Decision files on disk / in Git.* Good for developers, but then a rule
    change is a deploy again, and the DB has no record of what was active when.

### 5.2 Rule versions: update in place or immutable?

- **Chosen:** immutable versions. "Edit" = insert version N+1; "activate" moves a pointer.
- **Why:** an auditor asks "why did customer X get cashback in December?". The
  benefit row says `CC_CASHBACK v1`; v1 is still in the table byte for byte
  (with a SHA-256 checksum), and the audit log says who activated it and when.
- **Trade-off:** more rows, which is irrelevant at this scale.

### 5.3 FTP or SFTP?

- **Chosen:** SFTP (OpenSSH server container, pure-Rust client `russh`).
- **Why:** plain FTP sends the password and customer data in clear text. Banks
  use SFTP for file exchange. The architecture is unchanged ("FTP" in the brief
  means file transfer).
- **Client choice:** `russh` + `russh-sftp` (pure Rust, async) over `ssh2`
  (wraps the C library libssh2 and needs OpenSSL), so the build has no C
  dependency to manage and runs on a distroless image.
- **Host key:** `SFTP_HOST_KEY_FINGERPRINT` pins the server key in production;
  empty means "accept and log", for local development only.

### 5.4 How to process millions of rows?

- **Chosen:** stream the file once, keep one aggregate per customer in a hash
  map, sort by customer id, evaluate in parallel, write output.
- **Alternatives rejected:**
  - *Load rows into OceanBase and aggregate with SQL `GROUP BY`.* Doubles the
    I/O (write 5.5M rows, then read them), makes the database the bottleneck,
    and the rule engine still needs per-customer objects in memory.
  - *Message queue (Kafka) + streaming workers.* Built for continuous streams,
    not a monthly file. Adds a cluster to run for no gain.
  - *Sort the file externally first.* Only needed if customers do not fit in
    memory: 1M customers took ~1 GB peak. Noted as the scaling path.
- **Measured:** 1M customers / 5.5M rows in 16.6 s on 4 vCPU (LOADTEST.md).

### 5.5 Why store every granted benefit in the database too?

The outbound file goes to Core Banking; the `customer_benefits` table is the
bank's own record ("what did we decide for customer X in each month, with which
rule version?"), queryable via `GET /api/customers/{id}/benefits`. Only
granted benefits are stored (about 12% of customers in the test data), with
multi-row `INSERT`s of 1,000 rows.

### 5.6 Audit trail: database, Grafana Cloud, or both?

- **Chosen:** both. OceanBase `audit_events` is the system of record; Grafana
  Cloud (Loki) gets a copy for search, dashboards and alerts.
- **Why not Grafana Cloud only:** it is an external SaaS, retention is a
  pricing setting, it can be unreachable, and it is not transactional with our
  changes. A regulator-grade record must not depend on a network call.
- **Why not DB only:** the brief asks for Grafana Cloud, and operations teams
  need search and alerting.
- **How they stay in sync:** transactional outbox + cursor (section 4).
- **What is audited:** rule created / new version / activated / deactivated,
  batch started / completed / failed, duplicate skipped, file rejected, service
  started. Per-customer decisions are in `customer_benefits`, not in the chain,
  to keep the chain small and the batch fast.

### 5.7 Why a hash chain, and why are audit IDs not AUTO_INCREMENT?

- Append-only by convention is not enough; a DBA could edit a row. With a hash
  chain, editing or deleting any event is detectable. (In production you would
  also give the app an INSERT-only grant and anchor the latest hash somewhere
  external, for example in the Loki stream, which already receives every hash.)
- **OceanBase detail:** in a distributed database, AUTO_INCREMENT values are
  unique but not guaranteed to be gapless or in commit order. The chain needs
  both, so IDs come from a single-row `audit_chain_head` locked with
  `SELECT ... FOR UPDATE`. That serialises audit writes, which is fine because
  there are a handful per batch, not one per customer.
- JSON that is hashed (`details`, rule decisions) is stored as `LONGTEXT`
  in canonical form (sorted keys) because a JSON column may re-format the
  document and change the bytes.

### 5.8 Money

- `rust_decimal` everywhere, `DECIMAL`-style exact arithmetic, amounts with at
  most 2 decimals. Zen Engine also uses `Decimal` internally; the input is
  built directly as `Decimal` (not through `f64` JSON), so `9,999,999.99` is
  never rounded up to `10,000,000`. Payload numbers are written as decimal
  strings (`"cashbackAmount": "125000"`).
- Unit test: `9999999.99` -> no cashback; `10000000.00` -> cashback (inclusive).

### 5.9 Deployment

- Multi-stage Dockerfile, runtime on `gcr.io/distroless/cc-debian13:nonroot`:
  ~50 MB, no shell, non-root. All images are multi-arch (works on Apple Silicon).
- Configuration from environment variables only; secrets never printed (custom
  `Debug` implementations mask them; there is a unit test for it).
- Migrations run in a one-shot `migrate` job (compose service, a Kubernetes
  Job or init container in production) before the API and the worker start;
  it also seeds the two programmes from the brief if the rule table is empty.
  The API and the worker only wait until the schema is current. sqlx's
  migration lock (`GET_LOCK`) is switched off because it is not dependable
  across MySQL-compatible engines, so "exactly one process migrates" is
  enforced by the deployment instead.
- Locally the deployment is **three Docker Compose projects**: `infra`
  (OceanBase, SFTP, optional Loki/Grafana; owns the volumes and creates the
  `benefit-evaluator` network), `app` (migrate + API) and `worker`. App and
  worker join the network as external and reach the shared services by name.
  So `make up-app` / `make down-worker` start, stop or rebuild one side
  without touching the other, the same way they would be deployed as two
  separate releases in production (with the database as a managed service).
  `migrate` sits in the app stack because the API ships first; the worker never
  migrates, it waits until the schema is current, so the two stacks can start
  in any order.
- Docker healthchecks for both long-running services call the binary itself
  (`benefit-evaluator healthcheck URL`), because the distroless image has no
  shell or curl. Both restart `unless-stopped`; the worker gets a 2-minute
  stop grace period to finish a running batch.

### 5.10 API and worker as separate processes

**Before:** one process ran the HTTP API, a `tokio::time::interval` scheduler
that scanned SFTP every 30 s, the batch pipeline and the Loki exporter.
**Now:** `benefit-evaluator api` serves HTTP only; `benefit-evaluator worker`
runs the scheduler, manual scan requests, the batch pipeline and the exporter.
Same code, same image, different command.

**Why split?**

- **Isolation of load.** A batch uses every core for evaluation and a lot of
  memory (~1 GB for 1M customers). In one process that competes with API
  requests; a rule admin or a dry-run call should not get slow because the
  monthly batch is running. Now the API can be given small CPU/memory limits
  and the worker big ones.
- **Isolation of failure.** If a batch crashes the worker (out of memory, a
  panic in a native library), the API stays up and keeps answering. If the API
  is redeployed, a running batch is not killed.
- **Independent scaling.** The API scales with request traffic (any number of
  replicas behind a load balancer). The worker scales with files. Scaling the
  old single process for API traffic also multiplied schedulers polling SFTP.
- **Clear operations.** Each side is its own Compose stack: `make logs-worker`
  is the batch log, `make down-app` stops the API while the worker keeps
  processing files (and the other way round); each has its own health check,
  restart policy and stop timeout.

**How the API asks for a scan now.** The API never touches SFTP. `POST
/api/batches/scan` inserts a `PENDING` row in `scan_requests`; the worker polls
that table every second, takes all pending requests (`UPDATE ... SET RUNNING
WHERE id = ? AND status = 'PENDING'`, so two workers never take the same one),
runs one scan and writes the report back. With `?wait=true` the API polls the
row and returns the report, so `make scan` and the e2e test work as before. A
request that is already waiting is joined instead of queueing another.

**Alternatives considered.**

| Option | Why not (here) |
|---|---|
| Keep one process, add a flag to turn the scheduler off | Still one deployable, the API still ran manual scans, and nothing stopped two instances with the flag on from scanning together. |
| Separate crates / repos / images | More build and release work for no gain: the two roles share the domain, the stores and the config. One image with a subcommand is the common pattern (Rails/Sidekiq, Django management commands). |
| Message broker (RabbitMQ, Kafka, Redis) between API and worker | A whole cluster to run for a few manual scans a month. The database is already there, is transactional and is the system of record. Polling one indexed table once a second is negligible load. |
| Kubernetes CronJob (or a host crontab) instead of a long-running worker | Fine for production on Kubernetes: `worker` could gain a `--once` mode. But a long-running worker also serves manual requests within a second and drains cleanly; for Docker Compose it is the simpler setup. |
| Worker calls itself over HTTP (the API proxies to the worker) | The API would need to know worker addresses and would break with several workers. |

**Can two workers process the same file?** No.

1. The file claim is `INSERT IGNORE` on the SHA-256 primary key: only one
   worker wins; the other sees `in_progress` and moves on. Same content sent
   again later: `duplicate`.
2. The claim is a **lease**: the owner renews `updated_at` every 30 s
   (`BATCH_CLAIM_LEASE_SECS / 4`). If the worker dies (container killed, OOM,
   machine lost), the claim stops being renewed; after 120 s another worker may
   take it over with one conditional `UPDATE` that re-checks owner and age, so
   only one takeover wins. The dead run's batch is closed as `FAILED`
   ("abandoned", `BATCH_ABANDONED` audit event) and its partial benefits are
   deleted.
3. **Fencing:** before uploading to Core Banking the worker checks it still
   owns the claim, and the final `COMPLETED` update only succeeds `WHERE
   batch_id = <mine>`. A worker that was paused past its lease cannot publish
   or commit. The remaining window (a pause of > 2 minutes exactly between the
   check and the upload) would lead to the same output file being written
   again with the same name and content, which Core Banking must already
   tolerate because SFTP deliveries can be retried.
4. Before the split this gap existed too: a killed process left the file
   `PROCESSING` forever. The lease closes it.

**The audit exporter** moved to the worker as well (it is background work), and
there must be only one exporter, otherwise two would read the same cursor and
push the same events twice. With several worker replicas, a lease on the
cursor row (`lease_owner`, `lease_until`, 30 s, renewed every round) elects one
exporter; if it stops, another takes over within 30 s. Its status (target, last
success, last error) is stored next to the cursor so `GET /api/audit/export`
on the API can still report it.

**What it cost.** One new table (`scan_requests`), six columns on
`audit_export_cursor`, a `migrate` job, three Compose files instead of one, a health endpoint on the
worker, and manual scans now take up to one poll interval (1 s) to start.

## 6. Why Rust (compared with Go) for this workload?

Fair comparison, from someone whose main language is Go:

| Topic | Rust | Go |
|---|---|---|
| Correctness at compile time | No null, `Result` must be handled, data races are compile errors (the borrow checker). Exhaustive `match`. | `nil` panics and unchecked errors are possible; races found at run time with `-race`. |
| CPU-heavy batch work | No GC pauses, zero-cost abstractions, predictable memory: 1M customers ~1 GB peak, flat throughput. | Very good too, but GC work grows with millions of small objects (one aggregate per customer). |
| Money | `rust_decimal` integrates with serde, sqlx and Zen Engine (Zen is written in Rust and uses `Decimal`). | Needs a third-party decimal library; easy to slip into `float64`. |
| Zen Engine | Native crate, no FFI. | Go binding exists, but calls cross into Rust through cgo. |
| Concurrency model | async (Tokio) for I/O + plain threads for CPU; the compiler checks what may cross threads (`Send`/`Sync`). | goroutines are simpler to write; the scheduler handles both I/O and CPU. |
| Learning curve / speed of writing | Steeper: ownership, lifetimes, async traits. Compile times are longer. | Faster to learn and to write, faster compiles. |
| Binary / image | Single static-ish binary, ~5 MB, distroless image ~50 MB. | Similar. |

Honest summary: Go would also work well here. Rust's advantages that actually
showed up in this project: the compiler caught a real thread-safety question
(section 8, Zen's `Variable` is not `Send`), money stayed exact end to end, and
throughput is stable without GC tuning. The cost was more time fighting the
compiler and longer builds.

## 7. How would it scale further?

- **Vertical:** evaluation scales with cores (`EVAL_WORKERS`).
- **Horizontal:** the API and the worker scale separately
  (`docker compose -f compose.worker.yml up -d --scale worker=3`; the worker's port is not published,
  so replicas do not clash). To use several workers on one month, split the
  monthly file (by customer-id range) into several files; each worker claims
  different files. The file claim (lease), the scan request queue, the export
  lease and the audit chain head lock are all multi-instance safe.
- **Memory limit:** beyond ~10M customers per file, sort or partition the file
  first (external sort by customer id), then aggregate one customer at a time
  with constant memory.
- **Database:** OceanBase is distributed; `customer_benefits` can be partitioned
  by period.

## 8. Obstacles hit during development and how they were solved

| # | Obstacle | How it showed up | Fix |
|---|---|---|---|
| 1 | **Docker Hub rate limit** in the development environment | `429 Too Many Requests` pulling OceanBase and Rust images | Developed and load tested against MySQL 8 (same wire protocol), and moved the OceanBase verification to GitHub Actions, which runs the e2e test and load test against the real OceanBase image on every push. |
| 2 | **Zen Engine values are not thread-safe** | `zen_expression::Variable` uses `Rc` (not `Send`), so evaluation futures cannot move between Tokio worker threads | Verified that the compiled `Decision` itself is `Send + Sync`, shared it via `Arc`, and run evaluation on plain OS threads (`std::thread::scope`) with `futures::executor::block_on`. The batch calls it through `spawn_blocking`, so HTTP stays responsive. |
| 3 | **sqlx 0.9 refuses dynamic SQL strings** | compile error "dynamic SQL strings should be audited for possible injections" | Kept SQL literal where possible; where a query is built from compile-time constants only, wrapped it in `AssertSqlSafe` with a comment. User input always goes through bind parameters. |
| 4 | **SFTP rename across mounts** | archiving `inbound -> archive` failed with a generic SFTP "Failure" | inbound and archive were two different Docker mounts, and `rename` cannot cross mount points (EXDEV). Mounted one parent folder (`./data/sftp`) instead. Archiving failures after a successful batch are now warnings, because idempotency already prevents re-processing. |
| 5 | **MySQL 8 auth plugin** | `RSA auth backend disabled` connecting to local MySQL | MySQL 8 defaults to `caching_sha2_password`, which needs TLS or RSA. OceanBase uses `mysql_native_password`, so only the local test user was switched. |
| 6 | **OceanBase specifics** | AUTO_INCREMENT not ordered across nodes; sqlx's migrator uses `GET_LOCK()` | Audit IDs from a locked chain-head row; migration locking disabled (one instance migrates at startup). |
| 7 | **JSON re-formatting breaks hashes** | a JSON column may normalise whitespace/key order | Canonical JSON stored as `LONGTEXT`. |
| 8 | **Borrow checker in the CSV loop** | reusing a `Vec<&str>` of fields borrowed from a record that is overwritten next iteration | Borrow the fields into a fixed `[&str; 6]` array per row: no allocation and no borrow across iterations. |
| 9 | **Performance found by measuring** | evaluation was the slowest phase | The input object was rebuilt for every rule; now built once per customer and deep-copied per rule: evaluation -28% (2,265 -> 1,631 ms for 200k customers). |
| 10 | **Docker image missing files** | CI Docker build failed: `couldn't read rules/CC_CASHBACK.json` | Seed decisions are embedded with `include_str!` at compile time, so the build context needs `rules/`; added `COPY rules ./rules`. CI's Docker build caught it. |

## 9. How do you find the point of failure?

Layers of evidence, from fastest to deepest:

1. **Batch status:** `GET /api/batches/{id}` shows `status`, `error` (the full
   error chain, e.g. `an active rule failed to compile: ...`), row counts and
   per-phase timings (`download_ms`, `parse_aggregate_ms`, `evaluate_ms`, ...).
   A slow phase is visible immediately.
2. **Rejected rows:** `GET /api/batches/{id}/rejections` lists line number,
   reason (`event_date 2026-11-30 is outside the file period 2026-12`) and the
   raw line, so the sender can fix their export.
3. **Audit trail:** `GET /api/audit?batch_id=...` shows the story of a batch
   (started, completed or failed with reason), and of every rule change (who,
   when, which version, checksum). `GET /api/audit/verify` proves the trail is intact.
4. **Structured logs:** `LOG_FORMAT=json`, one JSON object per line with
   `batch_id`, `file`, counts and timings; every HTTP request is traced
   (`tower-http` TraceLayer). In Grafana: `{app="benefit-evaluator"} | json`.
5. **Readiness:** `/health/ready` checks the database; `/api/audit/export`
   shows whether Grafana Cloud export is working (`last_error`, `last_success_at`).
6. **Error design:** typed errors (`thiserror`) in the domain (each row error
   says exactly what is wrong), `anyhow` context on every I/O step
   (`open remote files/inbound/x.csv: ...`), and HTTP 500 responses never leak
   internals: the detail goes to the log, the client gets a generic message.
7. **Tests that localise failures:** unit tests per domain rule (boundary
   9,999,999.99 vs 10,000,000.00, December only, cap), an end-to-end test that
   asserts exact counts and the exact cashback total, and a load test that
   fails if the output does not match the generator's expected result.
8. **Dry run:** `POST /api/evaluate?rule=CC_CASHBACK&version=3` evaluates one
   customer against a specific version without storing anything, so a rule
   author can debug a rule before activating it.

## 10. Testing strategy

| Level | What | Where |
|---|---|---|
| Unit | period parsing, row validation (8 kinds of bad data), aggregation with exact decimals, both seed rules incl. boundaries and caps, contract validation, parallel == sequential, hash chain (valid, tampered, deleted), config secrets masking | `src/**` `#[cfg(test)]` |
| HTTP | health endpoints without a DB (503 when DB is down) | `tests/health.rs` |
| End-to-end | real DB + SFTP + HTTP: batch with exact output check, duplicate skip, new rule version changes results, bad file fails as a whole and sends nothing, customer history, audit verify, Loki export with auth | `tests/e2e.rs` |
| Load | 200k and 1M customers batch + 30 s API run, with correctness check | `scripts/loadtest.sh` |
| CI | all of the above on GitHub Actions, e2e and load test against OceanBase CE | `.github/workflows/ci.yml` |

## 11. What I would do next in production

- Authentication (OIDC for the admin API, actor from the token instead of
  the `X-Actor` header) and a maker-checker flow: one person proposes a rule
  version, another approves activation.
- SFTP key-based auth and a pinned host key; TLS to OceanBase.
- INSERT-only DB grant for audit tables; periodic external anchoring of the
  latest audit hash.
- Metrics (Prometheus / Grafana Cloud metrics): batch duration, rows/s, rejects.
- Rule effective dates (`valid_from`/`valid_to`) so a programme can be
  scheduled in advance.

## 12. Questions to expect, short answers

- **"Why is the scheduler a separate worker?"** Different load, failure and
  scaling profile from the API: a batch must not slow the API, a crash in one
  must not take down the other, and each scales on its own. Same image,
  different command, so it costs almost nothing to build. (Section 5.10.)
- **"How does the API trigger a batch if it doesn't run batches?"** It writes a
  row in `scan_requests`; the worker picks it up within a second and writes the
  report back. The database is the queue; no broker needed.
- **"What if a worker dies mid-batch?"** Its file claim is a lease renewed
  every 30 s. After 120 s without renewal another worker takes the file over,
  closes the dead batch as abandoned and processes the file once.
- **"Two workers, one file?"** One wins the claim, the other skips it
  (`in_progress`). Tested in the e2e test with two scheduled workers.
- **"Why three Compose stacks?"** So the app and the worker really are deployed
  separately: stopping, rebuilding or scaling one never touches the other. The
  shared pieces (database, SFTP) live in their own stack, as a managed database
  would in production. Demo: `make down-app`, the worker still processes the
  next file.

- **"Why not a message queue?"** Monthly batch; a queue adds a cluster and
  gives nothing a file + idempotency registry does not already give.
- **"What if the same file is sent twice?"** Same SHA-256 -> skipped and audited.
- **"What if the file is half uploaded?"** No `.done` marker -> not touched;
  marker checksum mismatch -> waits.
- **"What if the rule changes in the middle of a batch?"** The batch loads a
  snapshot of active versions at start and records it; changes apply to the next batch.
- **"How do you know the output is correct?"** Deterministic generator computes
  the expected result independently; e2e and load tests compare exactly,
  including the cashback total to the cent.
- **"What TPS?"** API dry-run: ~26k requests/s with p99 5.7 ms on real
  OceanBase in CI (4 vCPU, app in Docker, load generator on the same machine);
  ~35.7k requests/s, p99 ~4 ms in the dev container. Batch on OceanBase:
  200k customers / 1.1M rows in 2.8 s (~393k rows/s, ~71k customers/s);
  1M customers / 5.5M rows in 16.6 s in the dev container. Every run checks
  that the output is exactly right. Conditions in LOADTEST.md.
