# Runbook demo end-to-end (untuk presentasi)

Urutan langkah untuk mendemokan seluruh sistem secara live, dari mesin yang
bersih sampai load test. Tiap langkah punya **perintah** dan **output yang
diharapkan**. Semua output di bawah diambil dari run sungguhan dengan
OceanBase CE 4.4.2 asli di Docker (19 Des 2026). ID batch, waktu, dan angka
performa pasti berbeda di mesinmu; jumlah baris, nasabah, benefit, dan total
cashback harus **sama persis**, karena generator datanya deterministik.

Durasi: sekitar 15 menit untuk langkah 2 sampai 12. Langkah 1 (boot pertama
OceanBase, 2 sampai 5 menit) sebaiknya dijalankan **sebelum** presentasi dimulai.

Gambaran yang akan ditunjukkan:

```text
stack "infra"   oceanbase, sftp, loki, grafana    <- dipakai bersama
stack "app"     migrate (sekali jalan) + api :8080
stack "worker"  worker (scheduler 30 detik, batch, ekspor audit)
                semua tersambung lewat network Docker "benefit-evaluator"
```

---

## 0. Persiapan (sekali, sebelum hari presentasi)

```bash
brew install jq oha                       # jq untuk membaca JSON, oha untuk load test API
cd batched-customer-benefit-evaluation
git fetch origin && git switch main && git pull   # setelah PR di-merge
cp .env.example .env
```

Buka `.env`, isi `LOKI_URL=http://loki:3100` (Loki lokal untuk demo Grafana).
`LOKI_USER` dan `LOKI_TOKEN` biarkan kosong. Kalau mau pakai Grafana Cloud,
isi tiga nilai itu sesuai README bagian Grafana Cloud.

Build sekali supaya generator data siap dan demo tidak menunggu compile:

```bash
cargo build --release --bin gen-data
```

Pastikan OrbStack memory limit minimal 8 GB (OceanBase mini butuh ~6 GB).

## 1. Nyalakan tiga stack (sebelum presentasi)

```bash
make up-observability      # infra (+ Loki/Grafana), lalu app, lalu worker
```

Tiap stack ditunggu sampai healthy (`--wait`). Akhir output yang diharapkan:

```text
 Container infra-oceanbase-1 Healthy
 Container infra-sftp-1 Healthy
 Container infra-grafana-1 Healthy
 ...
 Container app-migrate-1 Exited
 Container app-api-1 Healthy
 ...
 Container worker-worker-1 Healthy
```

Tanpa Grafana: `make up`. Hanya satu stack: `make up-infra`, `make up-app`,
`make up-worker`.

## 2. Tunjukkan tiga stack yang terpisah

```bash
docker compose ls
```

```text
NAME      STATUS        CONFIG FILES
app       running(1)    .../compose.app.yml
infra     running(4)    .../compose.infra.yml
worker    running(1)    .../compose.worker.yml
```

```bash
make ps
```

Yang diharapkan: `infra-oceanbase-1` healthy, `infra-sftp-1` healthy,
`app-migrate-1` **Exited (0)** (job sekali jalan, memang sudah selesai),
`app-api-1` healthy dengan port `8080`, `worker-worker-1` healthy **tanpa**
port yang dibuka ke luar.

Poin bicara: satu image, tiga peran. Migrasi hanya dijalankan satu proses
(`migrate`), API dan worker hanya berbagi database.

## 3. Health check

```bash
curl -s localhost:8080/health/ready
make worker-status
```

```text
{"status":"ready","database":"up"}
{"worker_id":"7cc346c128c4","scheduler_enabled":true,"poll_interval_secs":30,
 "scanning":false,"scans":1,"last_trigger":"schedule","last_files":0,"last_error":null, ...}
```

## 4. Scheduler hanya ada di worker

```bash
make logs-worker           # Ctrl+C untuk keluar
```

Tiap 30 detik muncul satu baris:

```text
worker-1 | INFO benefit_evaluator::service::worker: scan finished trigger=Schedule requests=0 files=0 completed=0 ...
```

Lalu buktikan API tidak pernah scan (output kosong):

```bash
docker compose -f compose.app.yml logs api | grep "scan finished"
```

## 5. Aturan bisnis dan dry-run

```bash
curl -s localhost:8080/api/rules | jq '.[] | {code, active_version}'
```

```text
{ "code": "CC_CASHBACK", "active_version": 1 }
{ "code": "MORTGAGE_DEC_RATE", "active_version": 1 }
```

```bash
curl -s -X POST localhost:8080/api/evaluate -H 'content-type: application/json' -d '{
  "customer_id": "C1", "period": "2026-12",
  "events": [
    {"event_date": "2026-12-03", "product": "CREDIT_CARD", "event_type": "PURCHASE",    "amount": "12500000.00"},
    {"event_date": "2026-12-09", "product": "MORTGAGE",    "event_type": "APPLICATION", "amount": "900000000"}
  ]}' | jq '.benefits[] | {rule_code, payload}'
```

```text
{ "rule_code": "CC_CASHBACK", "payload": { "cashbackAmount": "125000", "cashbackRate": "0.01", ... } }
{ "rule_code": "MORTGAGE_DEC_RATE", "payload": { "rateDiscountPct": "0.5", ... } }
```

Poin bicara: aturan disimpan sebagai data (Zen decision di OceanBase), bisa
diganti tanpa deploy.

## 6. Customer Data mengirim file bulan Desember

```bash
make demo-data
```

```text
wrote ./data/sftp/inbound/customer_events_202612.csv (3.7 MB, 55194 rows, 10000 customers) in 0.0s
expected results: ./data/sftp/customer_events_202612.expected.json
{ "rows": 55194, "valid_rows": 55174, "invalid_rows": 20, "customers": 10000,
  "cashback_eligible": 946, "mortgage_eligible": 270, "benefits_total": 1216,
  "cashback_total": "134923841.74" }
```

File `expected.json` adalah jawaban yang benar, dihitung generator secara
terpisah dari aplikasi.

## 7. Proses sekarang (atau tunggu maksimal 30 detik)

```bash
make scan
```

```text
{"files":[{"batch_id":"01a28f71-...","benefits_granted":1216,"file":"customer_events_202612.csv",
  "outcome":"completed"}],"request_id":"01a28f71-..."}
```

Poin bicara: API hanya menulis permintaan ke tabel `scan_requests`; worker
mengambilnya dalam ±1 detik, memproses, lalu menulis laporannya kembali.
Kalau scheduler sudah keburu memproses filenya, `files` akan kosong; itu
normal, lanjut ke langkah 8.

## 8. Cocokkan hasil dengan jawaban yang benar

```bash
make verify
```

```text
batch 01a28f71-4b2c-... (customer_events_202612.csv)
  OK   rows read: 55194
  OK   rows rejected: 20
  OK   customers evaluated: 10000
  OK   benefits granted: 1216
  OK   rows in outbound file: 1216
  OK   cashback total (IDR): 134923841.74
  OK   outbound SHA-256 = .done marker: 573c46df062d...
  OK   outbound SHA-256 = batch record: 573c46df062d...
RESULT: matches the expected output exactly
```

Detail tambahan kalau ditanya:

```bash
curl -s "localhost:8080/api/batches?limit=1" | jq '.[0] | {status, rows_read, rows_rejected, benefits_granted, timings}'
curl -s "localhost:8080/api/batches/<batch_id>/rejections" | jq '.[0]'
#  {"line_no": 2713, "reason": "event_date \"2026-02-30\" is not a YYYY-MM-DD date", ...}
curl -s localhost:8080/api/customers/C000000002/benefits | jq
#  MORTGAGE_DEC_RATE, rule_version 1, period 2026-12
ls data/sftp/outbound data/sftp/archive
```

## 9. File yang sama dikirim ulang (idempotensi)

```bash
make demo-data && make scan
```

```text
{"files":[{"file":"customer_events_202612.csv","original_batch_id":"01a28f71-...","outcome":"duplicate"}], ...}
```

Isi sama, SHA-256 sama, jadi tidak diproses dua kali.

## 10. Audit trail

```bash
curl -s "localhost:8080/api/audit?limit=50" | jq -r '.[] | "\(.id) \(.action) \(.actor)"'
curl -s localhost:8080/api/audit/verify
```

```text
1 RULE_CREATED system:seed
2 RULE_CREATED system:seed
3 SERVICE_STARTED system
4 SERVICE_STARTED system
5 SCAN_REQUESTED faiz
6 BATCH_STARTED system:batch
7 BATCH_COMPLETED system:batch
8 SCAN_REQUESTED faiz
9 BATCH_DUPLICATE_SKIPPED system:batch
{"valid":true,"events_checked":9,"first_broken_id":null,"reason":null}
```

Poin bicara: audit di-hash berantai; ubah atau hapus satu baris lama, `verify`
langsung menunjuk baris pertama yang rusak.

## 11. Audit sampai di Loki / Grafana

```bash
curl -s localhost:8080/api/audit/export
```

```text
{"enabled":true,"target":"http://loki:3100/loki/api/v1/push","last_exported_id":8,"last_error":null, ...}
```

Buka <http://localhost:3000> → **Explore** → data source Loki → query:

```text
{app="benefit-evaluator", kind="audit"} | json
```

Jumlah baris di Grafana sama dengan jumlah event audit (9 di contoh ini).
Exporter jalan di worker; kalau worker lebih dari satu, hanya satu yang
mengekspor (lease di database).

## 12. Bukti app dan worker benar-benar terpisah

Matikan stack app, kirim file bulan November, worker tetap memprosesnya:

```bash
make down-app
cargo run --release --bin gen-data -- --customers 5000 --period 202611 --out ./data/sftp/inbound
make logs-worker           # dalam ≤ 30 detik: "batch completed ... customer_events_202611.csv"
```

```text
worker-1 | INFO ...: batch completed batch_id="01a28f71-f727-..." file="customer_events_202611.csv" rows=27420 customers=5000 ...
worker-1 | INFO ...: scan finished trigger=Schedule requests=0 files=1 completed=1 ...
```

Nyalakan lagi API dan cocokkan hasilnya:

```bash
make up-app
PERIOD=202611 make verify          # RESULT: matches the expected output exactly
```

Kebalikannya juga berlaku: `make down-worker` → API tetap menjawab
(`curl -s localhost:8080/api/rules`), dan permintaan scan menunggu di
database sampai worker hidup lagi (`make up-worker`).

## 13. (Opsional) Worker mati di tengah batch

Dua worker, lease dipendekkan jadi 20 detik supaya demonya cepat:

```bash
BATCH_CLAIM_LEASE_SECS=20 docker compose -f compose.worker.yml up -d --scale worker=2 --wait
cargo run --release --bin gen-data -- --customers 1000000 --period 202610 --out ./data/sftp/inbound
curl -s "localhost:8080/api/batches?limit=1" | jq '{status, period}'   # ulangi sampai "PROCESSING", "2026-10"
docker stats --no-stream | grep worker   # worker dengan CPU tinggi = yang sedang memproses
docker kill worker-worker-1              # (atau worker-worker-2, yang CPU-nya tinggi)
```

Tunggu 30 sampai 60 detik:

```bash
curl -s "localhost:8080/api/batches?limit=2" | jq '.[] | {status, period, benefits_granted, error}'
PERIOD=202610 make verify
```

```text
{ "status": "COMPLETED", "period": "2026-10", "benefits_granted": 94224, "error": null }
{ "status": "FAILED",    "period": "2026-10", "benefits_granted": 0,
  "error": "abandoned: the worker stopped mid-run and its claim expired after 20s; ..." }
RESULT: matches the expected output exactly
```

Kembalikan ke normal (1 worker, lease 120 detik):

```bash
docker compose -f compose.worker.yml up -d --scale worker=1 --wait
```

## 14. Load test

```bash
make loadtest              # 200.000 nasabah (~1,1 juta baris) + API 30 detik
```

Contoh hasil di dev container 4 vCPU (angka di Mac M4 biasanya lebih baik):

```text
| Benefits granted | 24,847 (expected 24,847) |
| Result matches generator | yes |
| Pipeline time (download to archive) | 3.09 s |
| Throughput | 358,114 rows/s, 64,725 customers/s |
...
| Requests/s (TPS) | 23,965 |
| Success rate | 100.00% |
| Latency p99 | 6.87 ms |
```

Hasil lengkap tersimpan di `loadtest/results/<waktu>.md`.

## 15. Test otomatis end-to-end

```bash
make e2e
```

```text
e2e ok: 27667 rows, 5000 customers, 621 benefits, 22 audit events
test result: ok. 1 passed; 0 failed
```

Test ini memakai database dan folder SFTP sendiri, jadi aman dijalankan
saat stack demo menyala. Yang dicek: hasil persis, duplikat, versi aturan
baru, file rusak gagal total, scan lewat API dikerjakan worker, worker mati
diambil alih, dua worker satu file, audit, ekspor Loki.

## 16. Selesai

```bash
make down                  # hentikan semua stack, data tetap ada
make reset                 # hentikan semua dan hapus semua data (mulai dari nol)
```

---

## Kalau ada yang tidak jalan saat demo

| Gejala | Solusi |
|---|---|
| `make up-infra` lama | Boot pertama OceanBase 2 sampai 5 menit. `make logs-infra` sampai `boot success!`. |
| `make up-app` gagal: `network benefit-evaluator declared as external, but could not be found` | Stack infra belum jalan: `make up-infra` dulu. |
| `app-migrate-1` Exited (1) | `docker compose -f compose.app.yml logs migrate`; biasanya OceanBase belum siap, ulangi `make up-app`. |
| `make scan` mengembalikan `202` | Worker mati atau sibuk: `make ps`, `make logs-worker`. |
| `make verify` bilang "no COMPLETED batch" | Batch belum selesai atau file belum punya `.done`. Lihat `make logs-worker`. |
| `make verify` FAIL setelah `make loadtest` | Load test juga memakai periode 202612, jadi batch terbaru adalah milik load test. Jalankan `make verify` sebelum load test (urutan di runbook ini). |
| `/api/audit/export` → `"enabled":false` | `LOKI_URL` belum di `.env` saat worker start: isi, lalu `make up-worker`. |
| Port 8080/2881/2222/3000/3100 terpakai | Hentikan proses lain, atau ubah sisi kiri mapping port di file `compose.*.yml`. |
