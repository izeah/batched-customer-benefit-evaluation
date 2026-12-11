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
upload customer_events_202612.csv  -->  1. scheduler (every 30 s) or POST /api/batches/scan
upload customer_events_202612.csv.done  2. sees the .done marker -> file is complete
   (marker contains the file SHA-256)   3. downloads the file, computing SHA-256 while streaming
                                        4. checks the hash against the marker
                                        5. claims the file by hash in OceanBase (idempotency)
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
                                       14. the audit exporter ships new audit events
                                           to Grafana Cloud (Loki)
```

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

- **One service, not microservices.** One Rust binary does ingestion,
  evaluation, output, the rule admin API and the audit export. A monthly batch
  does not need a queue, a cluster scheduler or service-to-service calls. Every
  extra component is something else to deploy, monitor and secure.
- **The database is the only state.** Rules, versions, batches, the idempotency
  registry and the audit log all live in OceanBase. The service is stateless,
  so a second instance can be started at any time (see section 7).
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
- Migrations run at startup; the two programmes from the brief are seeded if the
  rule table is empty.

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
- **Horizontal:** split the monthly file (by customer-id range) into several
  files; several instances can process different files at the same time. The
  file claim (`INSERT IGNORE` on the SHA-256 primary key) and the audit chain
  head lock are already multi-instance safe.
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
