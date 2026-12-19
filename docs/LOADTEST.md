# Load test results

Two things are measured, because the system has two kinds of work:

1. **Batch throughput**: how fast one monthly file goes from SFTP inbound to the
   benefits file in SFTP outbound (the real job of the system).
2. **API throughput (TPS)**: how many dry-run evaluations per second
   `POST /api/evaluate` serves (one customer, all active rules). This is the
   number to quote when someone asks "what TPS?", but the batch numbers are the
   ones that matter for the monthly run.

Every batch run is checked for correctness, not just speed: the generator
computes the expected number of benefits (and the exact cashback total) and the
load test fails if the evaluator's output differs.

## How to reproduce

```bash
make up                                     # or: make up-infra, then make run-app + make run-worker
scripts/loadtest.sh                         # 200k customers (~1.1M rows) + 30 s API test
CUSTOMERS=1000000 scripts/loadtest.sh       # 1M customers (~5.5M rows)
```

The API part needs [`oha`](https://github.com/hatoo/oha) (`cargo install oha` or
`brew install oha`). Results land in `loadtest/results/` (git-ignored).

## Run 1: development container (11 Dec 2026)

**Conditions, stated honestly:**

| | |
|---|---|
| Machine | Cloud dev container, 4 vCPU Intel Xeon @ 2.10 GHz, 15 GB RAM |
| Database | **MySQL 8.0.46** on the same machine (OceanBase image could not be pulled there because of Docker Hub rate limits; OceanBase is exercised in CI, see run 2) |
| SFTP | `linuxserver/openssh-server` container on the same machine |
| App | release build on the host, `EVAL_WORKERS=4` |
| Rules | 2 active rules (credit card cashback, December mortgage) |
| Data | `gen-data`, ~5.5 events per customer, 20% heavy card users, 3% mortgage applicants, 100 invalid rows mixed in |
| Load generator | `oha` on the same 4 vCPUs (it competes with the app for CPU, so API numbers are a lower bound) |

### Batch

| Customers | Rows | File | Pipeline time | Rows/s | Customers/s | Benefits (expected = actual) |
|---|---|---|---|---|---|---|
| 200,000 | 1,107,338 | 73 MB | **3.3 s** | 333,637 | 60,314 | 24,783 ✔ |
| 1,000,000 | 5,529,012 | 366 MB | **16.6 s** | 332,812 | 60,194 | 124,223 ✔ |

Phase breakdown for 1M customers (ms):

| download | parse + aggregate | evaluate | persist benefits | write file | upload | total |
|---|---|---|---|---|---|---|
| 1,169 | 4,167 | 8,428 | 2,484 | 248 | 104 | 16,613 |

- Throughput is flat from 200k to 1M customers: the pipeline scales linearly.
- Peak memory (VmHWM) for the 1M run: **~1.06 GB**; resident after the batch: ~360 MB.
- Evaluation is the biggest phase (two Zen decisions per customer, 4 threads,
  ~240k decision evaluations per second).

### API

`POST /api/evaluate`, one customer with 3 events, 2 rules, 30 s, 64 concurrent connections:

| TPS | Success | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|---|
| **35,752** | 100% (1,072,760 requests) | 1.72 ms | 2.79 ms | 3.96 ms | 5.78 ms |

### One optimisation found by measuring

The first version rebuilt the rule input for every rule. Building it once per
customer and giving each rule a deep copy cut the evaluation phase for 200k
customers from **2,265 ms to 1,631 ms (-28%)**, total batch from 4.45 s to 3.30 s.

## Run 2: GitHub Actions with real OceanBase (11 Dec 2026)

The `integration` job in `.github/workflows/ci.yml` runs the same script against
the real stack from `docker-compose.yml` (since 19 Dec: the `infra`, `app` and
`worker` Compose stacks). Every CI run repeats this; the numbers
are in the job summary and the `loadtest-results` artifact.
Recorded run: [48802238054](https://github.com/izeah/batched-customer-benefit-evaluation/actions/runs/48802238054) (commit `7f83bc8`).

**Conditions:**

| | |
|---|---|
| Machine | GitHub-hosted `ubuntu-latest` runner (public repository: 4 vCPU, 16 GB RAM) |
| Database | **OceanBase CE 4.4.2 LTS**, `MODE=mini`, in Docker on the same runner |
| SFTP | `linuxserver/openssh-server` container |
| App | the production Docker image (distroless), started by `docker compose` |
| Audit export | enabled, to a local Loki container |
| Load generator | `oha` on the same runner |

**Batch** (200,000 customers, 1,100,088 rows, 72.9 MB, 100 invalid rows):

| Pipeline time | Rows/s | Customers/s | Benefits (expected = actual) |
|---|---|---|---|
| **2.80 s** | 392,748 | 71,403 | 24,655 ✔ |

| download | parse + aggregate | evaluate | persist benefits | write file | upload | total |
|---|---|---|---|---|---|---|
| 264 | 747 | 1,218 | 457 | 34 | 41 | 2,801 |

**API** (`POST /api/evaluate`, 30 s, 64 connections):

| TPS | Success | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|---|
| **26,054** | 100% (781,638 requests) | 2.32 ms | 3.88 ms | 5.65 ms | 7.67 ms |

**Also verified in the same job:** the end-to-end test passed against OceanBase
(5,000 customers, duplicate, new rule version, failing file, audit, Loki export);
after the load test `/api/audit/verify` returned `valid: true` and the audit
events were found in Loki through its query API.

Why the API number is lower than run 1: here the app runs inside Docker with
OceanBase (6 GB memory limit, its own CPU use) and `oha` on the same 4 vCPUs.
The batch is faster than run 1 because the runner's CPUs are faster per core
and the database writes (`persist benefits`) were quicker on OceanBase.

## Run 3: API + worker split, real OceanBase in Docker (19 Dec 2026)

First 1M-customer run on **real OceanBase** (CE 4.4.2, mini mode) after the
scheduler moved into its own worker process. Dev container, 4 vCPU, 16 GB RAM;
OceanBase, SFTP, API and worker all in Docker on the same machine; the batch
was picked up by the worker's **scheduled** scan (no manual trigger).

| Metric | Value |
|---|---|
| File | 366 MB, 5,528,127 rows, 1,000,000 customers |
| Benefits granted | 93,690 (generator expected 93,690) |
| Pipeline time (download to archive) | 21.7 s |
| Throughput | ~255k rows/s, ~49k customers/s |
| Phases (ms) | download 1,459 · parse + aggregate 3,766 · evaluate 8,969 · persist benefits 7,213 · write output 121 · upload 86 |

**Failure drill in the same run.** Two worker replicas were running
(`--scale worker=2`, `BATCH_CLAIM_LEASE_SECS=20`). The second worker saw the
file claimed and skipped it (`in_progress`). The worker processing the batch
was killed with `docker kill` 5 s in. 23 s later the surviving worker's
scheduled scan took the file over (`BATCH_ABANDONED` for the dead run), and
processed it once, with the exact expected result above. The audit chain
verified (`valid: true`) and, with local Loki and two workers running, exactly
one worker exported (18 events in the database, 18 lines in Loki).

The batch is slower than run 2 because OceanBase, the worker and the load all
share 4 vCPUs here, and OceanBase mini mode is capped; persisting 93k benefits
took 7 s of the 21.7 s.

**Three separate stacks, same machine (19 Dec, later run).** After the split
into the `infra`, `app` and `worker` Compose projects, `make loadtest` gave:
200k customers / 1,106,573 rows in **3.09 s** (358k rows/s), output exactly as
expected; API **23,965 TPS**, p99 6.87 ms, 100% success (`oha`, 20 s, c=64).

## How to read these numbers in an interview

- A bank's monthly file of 1M customers is processed in well under a minute on
  4 cores; the requirement is "monthly", so there is a lot of headroom.
- The design scales out by splitting files (for example by customer-id range)
  across worker replicas; file claims (with lease), the scan request queue, the
  export lease and the audit chain all work with several workers. The API
  scales separately.
- The API TPS number measures the rule engine path over HTTP, not the batch.
