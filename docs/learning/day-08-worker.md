# Hari 8: memisahkan scheduler jadi worker sendiri

Lanjutan dari [day-02-07.md](day-02-07.md). Topiknya: kenapa dan bagaimana
"cron" bulanan dipindah dari proses API ke proses worker terpisah. Alasan
lengkap untuk interview ada di
[DESIGN-NOTES.id.md §5.10](../DESIGN-NOTES.id.md#510-api-dan-worker-sebagai-proses-terpisah).

---

## 1. Sebelum dan sesudah

**Sebelum:** `src/main.rs` menyalakan semuanya dalam satu proses:

```text
main()
 ├─ migrate + seed aturan
 ├─ tokio::spawn(scheduler::run)      <- "cron": scan SFTP tiap 30 detik
 ├─ tokio::spawn(audit_export::run)   <- kirim audit ke Loki
 └─ axum::serve(...)                  <- API HTTP
```

**Sesudah:** satu binary, tiga command (lihat `src/main.rs`):

```text
benefit-evaluator migrate   -> src/cmd/migrate.rs  (sekali jalan, lalu exit 0)
benefit-evaluator api       -> src/cmd/api.rs      (hanya HTTP, default)
benefit-evaluator worker    -> src/cmd/worker.rs   (scheduler + scan manual + ekspor audit)
```

Ketiganya memakai image yang sama (`benefit-evaluator:local`), bedanya hanya
`command:`. Ini seperti di Go kalau
kamu punya `cmd/api/main.go` dan `cmd/worker/main.go` dalam satu module, hanya
saja di sini dijadikan subcommand satu binary supaya image-nya cukup satu.

### Tiga stack Docker Compose

Di lokal ada tiga file Compose, masing-masing jadi **project** sendiri:

```text
compose.infra.yml   name: infra    oceanbase, sftp (+ loki, grafana)   -> membuat network "benefit-evaluator"
compose.app.yml     name: app      migrate (sekali jalan) + api         -> join network itu (external: true)
compose.worker.yml  name: worker   worker                               -> join network itu (external: true)
```

Karena satu network, container di stack app dan worker bisa memanggil
`oceanbase:2881` dan `sftp:2222` lewat nama, walaupun beda project. Volume
hanya ada di stack infra, jadi `make down-app` atau `make down-worker` tidak
menyentuh data.

Di Go analoginya: dua binary yang di-deploy sebagai dua service terpisah,
memakai database yang sama.

Perintahnya:

```bash
make up            # up-infra, lalu up-app, lalu up-worker (masing-masing --wait sampai healthy)
make down-app      # hanya API yang mati; worker tetap memproses file
make up-app
make run-app       # di host: migrate + API (terminal 1)
make run-worker    # di host: worker (terminal 2)
```

Kenapa `migrate` di stack app? Karena API yang dirilis duluan. Worker tidak
pernah migrasi; ia hanya menunggu sampai skema terbaru
(`db::wait_for_schema`), jadi stack worker boleh dinyalakan lebih dulu.

## 2. Kenapa dipisah (versi singkat)

- Batch makan semua core dan ~1 GB RAM. API jangan ikut lambat.
- Worker crash (misal OOM) -> API tetap hidup. API di-redeploy -> batch tidak mati.
- API di-scale sesuai trafik, worker sesuai jumlah file.
- Log dan health terpisah: `make logs-worker`, `make ps`.

## 3. Bagaimana API memicu scan kalau API tidak boleh menjalankan batch?

**File:** `src/http/batches.rs` (fungsi `scan`), `src/infra/scan_request_store.rs`,
`src/service/worker.rs`, migrasi `migrations/20261219000001_worker_split.sql`.

Database dipakai sebagai antrian kecil:

```text
make scan
  -> POST /api/batches/scan?wait=true        (API)
       INSERT scan_requests (status=PENDING)
       lalu cek baris itu tiap 250 ms
  -> worker cek tabel tiap 1 detik            (worker)
       UPDATE ... SET status=RUNNING WHERE id=? AND status='PENDING'
       jalankan BatchService::scan()
       UPDATE ... SET status=DONE, report=...
  -> API melihat DONE, mengembalikan laporan
```

Kunci pentingnya `WHERE ... AND status = 'PENDING'`: kalau dua worker mencoba
mengambil permintaan yang sama, hanya satu `UPDATE` yang mengubah baris
(`rows_affected() == 1`). Yang lain dapat 0 dan tidak mengerjakannya. Ini pola
"compare and set" lewat SQL; di Go kamu akan menulis query yang persis sama.

## 4. Loop worker: `tokio::select!`

**File:** `src/service/worker.rs`

```rust
let trigger = tokio::select! {
    _ = shutdown.changed() => break,
    _ = schedule.tick(), if settings.scheduler_enabled => Trigger::Schedule,
    _ = requests.tick() => Trigger::Request,
};
```

`tokio::select!` menunggu beberapa future sekaligus dan menjalankan cabang yang
selesai duluan. Setara dengan `select { case <-ctx.Done(): ... case <-ticker.C: ... }`
di Go. `if settings.scheduler_enabled` adalah "guard": cabang itu dimatikan
kalau scheduler di-nonaktifkan.

Scan sendiri dijalankan **di luar** `select!`, jadi sinyal SIGTERM tidak
memotong batch di tengah jalan. Loop baru keluar setelah scan selesai. Itu
sebabnya worker di `compose.worker.yml` diberi `stop_grace_period: 2m`.

Sinyal shutdown dikirim lewat `tokio::sync::watch` (`src/cmd/worker.rs`).
Mirip `context.WithCancel` di Go: satu pihak mengirim `true`, semua penerima
melihatnya.

## 5. Lease: supaya worker yang mati tidak membuat file macet

**File:** `src/infra/batch_store.rs` (`claim_file`, `renew_claim`, `finish_claim`),
`src/service/batch.rs` (`heartbeat`, `Fence`, `mark_abandoned`).

Klaim file dulu hanya `INSERT IGNORE`. Masalahnya: kalau proses di-kill saat
batch jalan, status file tetap `PROCESSING` selamanya dan tidak ada yang mau
memprosesnya lagi. Sekarang klaim adalah **lease**:

1. Worker yang memegang klaim memperbarui `updated_at` tiap 30 detik
   (task `heartbeat` di-`tokio::spawn`, lalu `abort()` saat selesai).
2. Kalau `updated_at` lebih tua dari 120 detik, worker lain boleh mengambil
   alih dengan `UPDATE ... WHERE batch_id = <pemilik lama> AND updated_at < cutoff`.
   Kondisinya dicek ulang di dalam statement yang sama, jadi tidak mungkin dua
   worker sama-sama menang.
3. Batch lama ditutup `FAILED` dengan alasan "abandoned" dan audit `BATCH_ABANDONED`.
4. **Fencing:** sebelum upload ke Core Banking dan saat commit, worker mengecek
   bahwa klaim masih miliknya (`WHERE batch_id = <milikku>`). Worker yang
   kehilangan klaim tidak bisa publish atau commit.

`AtomicBool` dipakai untuk memberi tahu dari task heartbeat ke pipeline bahwa
klaim hilang. Di Go ini `atomic.Bool`.

## 6. Hanya satu exporter audit

**File:** `src/service/audit_export.rs`, `src/infra/audit_store.rs` (`acquire_export_lease`).

Exporter Loki ikut pindah ke worker. Kalau worker ada tiga replika, jangan
sampai tiga-tiganya membaca cursor yang sama lalu mengirim event yang sama tiga
kali. Solusinya **leader election** sederhana dengan lease di baris cursor:

```sql
UPDATE audit_export_cursor SET lease_owner = ?, lease_until = ?
WHERE sink = 'loki' AND (lease_owner = ? OR lease_owner IS NULL OR lease_until < NOW)
```

Yang berhasil (`rows_affected == 1`) jadi exporter; yang lain menunggu dan
mencoba lagi tiap 5 detik. Kalau exporter mati, lease-nya habis dalam 30 detik
dan worker lain mengambil alih.

Status ekspor (target, sukses terakhir, error terakhir) sekarang disimpan di
tabel yang sama, karena API tidak lagi bisa membacanya dari memori.

## 7. Migrasi jadi job sendiri

**File:** `src/cmd/migrate.rs`, `src/infra/db.rs` (`wait_for_schema`).

Lock migrasi sqlx dimatikan (tidak bisa diandalkan di semua engine kompatibel
MySQL). Kalau API dan worker sama-sama migrasi saat start, keduanya bisa balapan.
Maka: service `migrate` di stack app jalan sekali, lalu exit 0. `api` punya
`depends_on: migrate: condition: service_completed_successfully`. Worker ada di
stack lain, jadi `depends_on` tidak bisa menyeberang project; karena itu di
dalam kode API dan worker sama-sama hanya **menunggu** sampai semua migrasi
tercatat di `_sqlx_migrations`.

## 8. Healthcheck tanpa shell

Image runtime distroless: tidak ada `sh`, tidak ada `curl`. Jadi healthcheck di
compose memanggil binary sendiri:

```yaml
test: ["CMD", "/usr/local/bin/benefit-evaluator", "healthcheck", "http://127.0.0.1:8081/health/ready"]
```

`src/cmd/healthcheck.rs` melakukan GET dan exit 0 kalau status 2xx.

## 9. Cara melihatnya sendiri

Langkah lengkap untuk presentasi, dengan output yang diharapkan:
[DEMO-RUNBOOK.id.md](../DEMO-RUNBOOK.id.md). Versi singkat:

```bash
make up
docker compose ls    # app, infra, worker
make ps              # app-migrate-1 Exited (0), app-api-1 healthy, worker-worker-1 healthy
make logs-worker     # tiap 30 detik: "scan finished" trigger=Schedule
make demo-data && make scan && make verify
docker compose -f compose.app.yml logs api | grep "scan finished"   # kosong: API tidak pernah scan
```

## Latihan

1. Tambahkan mode `benefit-evaluator worker --once`: satu scan lalu exit (cocok
   untuk Kubernetes CronJob). Petunjuk: panggil `BatchService::scan()` langsung
   dari `src/cmd/worker.rs`, tanpa loop.
2. Jalankan `docker compose -f compose.worker.yml up -d --scale worker=2`, taruh satu file, lalu lihat
   di log kedua worker: siapa yang dapat `completed` dan siapa yang dapat
   `in_progress`?
3. Turunkan `BATCH_CLAIM_LEASE_SECS` ke 20 di `.env`, lalu ulangi percobaan
   "kill worker di tengah batch". Apa yang berubah?
