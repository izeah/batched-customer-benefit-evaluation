#!/usr/bin/env bash
# Load test for the Benefit Evaluator.
#
#   1. Batch throughput: generate a monthly file, drop it in the SFTP inbound
#      folder, trigger a scan, and report rows/s and customers/s per phase.
#   2. API throughput: hammer POST /api/evaluate with `oha` and report TPS and
#      latency percentiles.
#
# Usage (stack running, e.g. `make up`):
#   scripts/loadtest.sh                       # 200k customers (~1.1M rows)
#   CUSTOMERS=1000000 scripts/loadtest.sh     # 1M customers (~5.5M rows)
#
# Env: BASE_URL (http://localhost:8080), INBOUND_DIR (./data/sftp/inbound),
#      CUSTOMERS (200000), PERIOD (202612), API_DURATION (30s), API_CONCURRENCY (64),
#      GEN_DATA (path to gen-data binary), RESULTS_DIR (./loadtest/results)
set -euo pipefail

BASE_URL=${BASE_URL:-http://localhost:8080}
INBOUND_DIR=${INBOUND_DIR:-./data/sftp/inbound}
CUSTOMERS=${CUSTOMERS:-200000}
PERIOD=${PERIOD:-202612}
API_DURATION=${API_DURATION:-30s}
API_CONCURRENCY=${API_CONCURRENCY:-64}
RESULTS_DIR=${RESULTS_DIR:-./loadtest/results}
GEN_DATA=${GEN_DATA:-}
SEED=${SEED:-$(date +%s)}

if [[ -z "$GEN_DATA" ]]; then
  cargo build --release --quiet --bin gen-data
  GEN_DATA=./target/release/gen-data
fi
mkdir -p "$RESULTS_DIR"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
out="$RESULTS_DIR/$stamp.md"

curl -fsS "$BASE_URL/health/ready" >/dev/null || { echo "service not ready at $BASE_URL"; exit 1; }

echo "== Batch: generating $CUSTOMERS customers for $PERIOD (seed $SEED)"
"$GEN_DATA" --customers "$CUSTOMERS" --period "$PERIOD" --seed "$SEED" --invalid 100 \
  --out "$INBOUND_DIR" --expected-dir "$RESULTS_DIR" > "$RESULTS_DIR/expected-$stamp.json"
file="$INBOUND_DIR/customer_events_$PERIOD.csv"
size_mb=$(python3 -c "import os;print(round(os.path.getsize('$file')/1e6,1))")

sha=$(cat "$file.done")
echo "== Batch: processing (file sha256 ${sha:0:12}...)"
start=$(python3 -c 'import time;print(time.time())')
batch=""
# Ask the worker to scan now (the API queues the request; the worker's own
# schedule would also pick the file up within POLL_INTERVAL_SECS).
curl -s -o /dev/null -X POST -H "X-Actor: loadtest" "$BASE_URL/api/batches/scan" || true
for _ in $(seq 1 1200); do
  batch=$(curl -fsS "$BASE_URL/api/batches?limit=20" | python3 -c "
import json,sys
for b in json.load(sys.stdin):
    if b['file_sha256']=='$sha' and b['status'] in ('COMPLETED','FAILED'):
        print(json.dumps(b)); break")
  [[ -n "$batch" ]] && break
  sleep 0.5
done
end=$(python3 -c 'import time;print(time.time())')
[[ -n "$batch" ]] || { echo "batch did not finish in time"; exit 1; }
[[ $(python3 -c "import json,sys;print(json.loads(sys.argv[1])['status'])" "$batch") == COMPLETED ]] \
  || { echo "batch failed: $batch"; exit 1; }

python3 - "$batch" "$RESULTS_DIR/expected-$stamp.json" "$start" "$end" "$size_mb" > "$RESULTS_DIR/batch-$stamp.md" <<'PY'
import json, sys
b = json.loads(sys.argv[1]); exp = json.load(open(sys.argv[2]))
wall = float(sys.argv[4]) - float(sys.argv[3]); size = sys.argv[5]
t = b["timings"]
ok = (b["rows_read"] == exp["rows"] and b["benefits_granted"] == exp["benefits_total"]
      and b["customers_evaluated"] == exp["customers"])
total_s = t["total_ms"] / 1000
print("### Batch run")
print()
print(f"| Metric | Value |\n|---|---|")
print(f"| File | {size} MB, {b['rows_read']:,} rows, {b['customers_evaluated']:,} customers |")
print(f"| Benefits granted | {b['benefits_granted']:,} (expected {exp['benefits_total']:,}) |")
print(f"| Result matches generator | {'yes' if ok else 'NO'} |")
print(f"| Pipeline time (download to archive) | {total_s:.2f} s |")
print(f"| Wall time seen by this script (incl. polling) | {wall:.2f} s |")
print(f"| Throughput | {b['rows_read']/total_s:,.0f} rows/s, {b['customers_evaluated']/total_s:,.0f} customers/s |")
print()
print("| Phase | ms |\n|---|---|")
for k in ["download_ms","parse_aggregate_ms","evaluate_ms","persist_benefits_ms","write_output_ms","upload_ms","total_ms"]:
    print(f"| {k.replace('_ms','')} | {t[k]:,} |")
if not ok:
    sys.exit("batch result does not match expected values")
PY
cat "$RESULTS_DIR/batch-$stamp.md"

echo
echo "== API: POST /api/evaluate for $API_DURATION at concurrency $API_CONCURRENCY"
OHA=${OHA:-$(command -v oha || true)}
if [[ -z "$OHA" || ! -x "$OHA" ]]; then
  echo "oha not installed (cargo install oha), skipping API load test"
  cp "$RESULTS_DIR/batch-$stamp.md" "$out"
  exit 0
fi
body='{"customer_id":"C1","period":"2026-12","events":[
 {"event_date":"2026-12-03","product":"CREDIT_CARD","event_type":"PURCHASE","amount":"6500000.00"},
 {"event_date":"2026-12-11","product":"CREDIT_CARD","event_type":"PURCHASE","amount":"4200000.50"},
 {"event_date":"2026-12-20","product":"MORTGAGE","event_type":"APPLICATION","amount":"900000000"}]}'
"$OHA" -z "$API_DURATION" -c "$API_CONCURRENCY" --no-tui --output-format json \
  -m POST -H 'content-type: application/json' -d "$body" "$BASE_URL/api/evaluate" > "$RESULTS_DIR/api-$stamp.json"

python3 - "$RESULTS_DIR/api-$stamp.json" "$API_CONCURRENCY" > "$RESULTS_DIR/api-$stamp.md" <<'PY'
import json, sys
r = json.load(open(sys.argv[1])); s = r["summary"]; p = r["latencyPercentiles"]
codes = r.get("statusCodeDistribution", {})
print("### API run: POST /api/evaluate")
print()
print("| Metric | Value |\n|---|---|")
print(f"| Concurrency | {sys.argv[2]} |")
print(f"| Requests/s (TPS) | {s['requestsPerSec']:,.0f} |")
print(f"| Success rate | {s['successRate']*100:.2f}% |")
print(f"| Status codes | {codes} |")
for k in ["p50","p90","p99","p99.9"]:
    if k in p and p[k] is not None:
        print(f"| Latency {k} | {p[k]*1000:.2f} ms |")
PY
cat "$RESULTS_DIR/api-$stamp.md"
cat "$RESULTS_DIR/batch-$stamp.md" "$RESULTS_DIR/api-$stamp.md" > "$out"
echo
echo "Results written to $out"
