#!/usr/bin/env bash
# Check the newest batch against what the data generator says the result must be.
#
#   scripts/verify-batch.sh                      # December demo file (make demo-data)
#   PERIOD=202611 scripts/verify-batch.sh
#
# Compares: rows read, rejected rows, customers, benefits (API vs expected JSON),
# the outbound file's SHA-256 vs its .done marker, and the cashback total in
# the outbound CSV vs the expected total, to the cent.
set -euo pipefail

BASE_URL=${BASE_URL:-http://localhost:8080}
PERIOD=${PERIOD:-202612}
SFTP_DIR=${SFTP_DIR:-./data/sftp}
expected="$SFTP_DIR/customer_events_$PERIOD.expected.json"
outbound="$SFTP_DIR/outbound/customer_benefits_$PERIOD.csv"

[[ -f "$expected" ]] || { echo "missing $expected (run make demo-data first)"; exit 1; }
[[ -f "$outbound" ]] || { echo "missing $outbound (has the batch run? make scan)"; exit 1; }

batches=$(curl -fsS "$BASE_URL/api/batches?limit=50")
marker=$(cat "$outbound.done")
actual_sha=$(python3 -c "import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],'rb').read()).hexdigest())" "$outbound")

python3 - "$batches" "$expected" "$outbound" "$marker" "$actual_sha" "$PERIOD" <<'PY'
import csv, json, sys
from decimal import Decimal

batches, exp_path, out_path, marker, actual_sha, period = sys.argv[1:]
exp = json.load(open(exp_path))
want = f"{period[:4]}-{period[4:]}"
batch = next((b for b in json.loads(batches)
              if b["status"] == "COMPLETED" and b["period"] == want), None)
if batch is None:
    sys.exit(f"no COMPLETED batch for period {want}")

cashback = Decimal(0)
rows = 0
with open(out_path, newline="") as f:
    for r in csv.DictReader(f):
        rows += 1
        if r["benefit_code"] == "CC_CASHBACK":
            cashback += Decimal(json.loads(r["payload"])["cashbackAmount"])

checks = [
    ("rows read", batch["rows_read"], exp["rows"]),
    ("rows rejected", batch["rows_rejected"], exp["invalid_rows"]),
    ("customers evaluated", batch["customers_evaluated"], exp["customers"]),
    ("benefits granted", batch["benefits_granted"], exp["benefits_total"]),
    ("rows in outbound file", rows, exp["benefits_total"]),
    ("cashback total (IDR)", str(cashback.normalize()), str(Decimal(exp["cashback_total"]).normalize())),
    ("outbound SHA-256 = .done marker", actual_sha, marker.strip()),
    ("outbound SHA-256 = batch record", actual_sha, batch["output_sha256"]),
]
print(f"batch {batch['id']} ({batch['file_name']})")
ok = True
for name, got, expected in checks:
    good = got == expected
    ok &= good
    shown = got if len(str(got)) < 20 else str(got)[:12] + "..."
    print(f"  {'OK  ' if good else 'FAIL'} {name}: {shown}" + ("" if good else f" (expected {expected})"))
print("RESULT: matches the expected output exactly" if ok else "RESULT: MISMATCH")
sys.exit(0 if ok else 1)
PY
