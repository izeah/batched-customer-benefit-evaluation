# Catatan desain (Bahasa Indonesia)

Bahan persiapan interview untuk take-home Batched Customer Benefit Evaluation.
Tiap bagian menjawab satu pertanyaan yang kemungkinan besar ditanyakan. Angka
berasal dari pengujian sungguhan; kondisi pengujiannya ada di
[LOADTEST.md](LOADTEST.md). Versi bahasa Inggris: [DESIGN-NOTES.md](DESIGN-NOTES.md).

Istilah teknis (batch, idempotent, outbox, hash chain, dll.) sengaja dibiarkan
dalam bahasa Inggris karena begitu juga yang akan dipakai interviewer.

---

## 1. Kenapa project ini dibuat? Masalah apa yang diselesaikan?

Bank menjalankan program benefit (cashback, bunga KPR lebih rendah, dll.)
berdasarkan apa yang dilakukan nasabah dalam sebulan. Contoh dari brief:

- transaksi kartu kredit minimal Rp10.000.000 dalam sebulan dapat cashback;
- nasabah yang mengajukan KPR di bulan Desember dapat bunga lebih rendah.

Tiga hal yang membuatnya sulit:

1. **Aturannya sering berubah.** Tim marketing membuka dan menutup program tiap
   bulan. Kalau setiap perubahan butuh developer dan deploy, bank jadi lambat dan
   kodenya penuh `if` yang sudah tidak terpakai.
2. **Volumenya besar.** Jutaan nasabah bertransaksi tiap hari, file bulanannya
   berisi jutaan baris.
3. **Ini bank.** Setiap keputusan harus bisa dijelaskan di kemudian hari: aturan
   apa, versi berapa, data mana, siapa mengubah apa, dan bukti bahwa catatannya
   tidak dimanipulasi.

Benefit Evaluator menerima data nasabah bulanan, menentukan siapa dapat benefit
apa memakai aturan yang bisa diubah bisnis tanpa deploy, mengirim hasilnya ke
Core Banking, dan menyimpan audit trail yang bisa membuktikan keutuhannya sendiri.

## 2. Cara kerja aplikasi, langkah demi langkah

```text
Sistem Customer Data                  Benefit Evaluator                                Core Banking
--------------------                  -----------------                                ------------
upload customer_events_202612.csv -->  1. worker: scan terjadwal (tiap 30 detik), atau
                                          permintaan scan dari POST /api/batches/scan
upload ...csv.done (berisi SHA-256)    2. melihat marker .done -> file sudah lengkap
                                       3. download file sambil menghitung SHA-256
                                       4. cocokkan hash dengan isi marker
                                       5. "klaim" file berdasarkan hash di OceanBase (idempotensi),
                                          berupa lease yang diperpanjang tiap 30 detik
                                       6. ambil versi aturan yang AKTIF, compile sekali
                                       7. baca CSV secara streaming: validasi tiap baris,
                                          gabungkan baris valid jadi satu agregat per nasabah
                                       8. evaluasi semua nasabah dengan Zen Engine
                                          di N thread (N = jumlah core CPU)
                                       9. simpan benefit yang diberikan ke OceanBase
                                      10. tulis customer_benefits_202612.csv
                                      11. upload sebagai .part, rename, lalu tulis
                                          marker .done berisi SHA-256-nya            --> mengambil file
                                      12. tandai batch COMPLETED + tulis audit event
                                          dalam SATU transaksi
                                      13. pindahkan file masuk ke folder archive
                                      14. exporter audit (juga di worker) mengirim
                                          event baru ke Grafana Cloud (Loki)
```

Langkah 1 sampai 14 semuanya jalan di proses **worker**. Proses **API** hanya
melayani HTTP: kelola aturan, dry-run, query batch dan audit, dan menitipkan
permintaan scan manual. Lihat bagian 5.10.

Kalau ada yang gagal di langkah 6 sampai 11, batch ditandai FAILED beserta
alasannya, baris benefit yang sudah tersimpan dihapus, audit `BATCH_FAILED`
ditulis, dan **tidak ada yang dikirim ke Core Banking**. Semua atau tidak sama sekali.

### Kontrak aturan

Setiap aturan adalah decision Zen Engine (JSON, format "JDM"). Inputnya adalah
ringkasan sebulan seorang nasabah:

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

Outputnya wajib `{"eligible": true|false, ...}`. Kalau eligible, field lainnya
menjadi payload benefit yang dikirim ke Core Banking. Aturan cashback berupa
decision table: `events.CREDIT_CARD.PURCHASE.sum ?? 0 >= 10000000` menghasilkan
`cashbackAmount = round(min([sum * 0.01, 500000]), 2)`.

Agregatnya **generik** (`events[produk][jenis_event]`). Program baru untuk produk
baru, misalnya "setor tabungan 50 juta", cukup dengan aturan baru. Tanpa ubah
kode, tanpa deploy.

## 3. Kenapa arsitekturnya seperti ini?

Brief sudah menentukan kotaknya: Customer Data -> FTP -> Benefit Evaluator (DB
aturan + Zen Engine) -> FTP -> Core Banking, audit ke Grafana Cloud. Di dalam
kotak itu, brief meminta **solusi paling sederhana yang memenuhi semua requirement**.
Maka:

- **Satu codebase dan satu image, dua proses, bukan microservices.** Satu binary
  Rust mengerjakan ingest, evaluasi, output, API admin aturan, dan ekspor audit,
  tapi dijalankan dalam dua peran: `api` (hanya HTTP) dan `worker` (scheduler,
  pipeline batch, ekspor audit), ditambah job sekali jalan `migrate`. Keduanya
  hanya berbagi database; tidak ada panggilan antar service, tidak ada message
  broker, tidak ada cluster scheduler. Bagian 5.10 menjelaskan kenapa pemisahan
  ini layak dan kenapa berhenti di situ.
- **Database adalah satu-satunya state.** Aturan, versi, batch, registry
  idempotensi, permintaan scan, dan audit log semuanya di OceanBase. Kedua proses
  stateless, jadi masing-masing bisa ditambah kapan saja (lihat bagian 7).
- **Layer di dalam service:** `http` (routing, JSON) -> `service` (use case) ->
  `domain` (logika bisnis murni, tanpa I/O) + `infra` (OceanBase, SFTP, Loki).
  Layer domain diuji tanpa Docker; rule engine, agregasi, validasi, dan hash chain
  audit semuanya di sana. Mirip handler/service/repository di Go.

## 4. Pendekatan system design dan pola yang dipakai, dan kenapa

| Pola | Di mana | Kenapa |
|---|---|---|
| **Batch processing, streaming satu kali baca** | parse + agregasi | Data bulanan, jutaan baris. Dibaca sekali, memori per baris konstan, memori hanya bertambah sesuai jumlah nasabah. |
| **Aturan sebagai data (business rules engine)** | decision Zen disimpan di OceanBase | Aturan berubah tanpa deploy; bisnis bisa membaca decision table; bisa diedit visual di editor GoRules. |
| **Versi immutable / append-only** | `benefit_rule_versions`, `audit_events` | Versi lama tidak pernah diubah, jadi batch lama bisa dijelaskan dan diulang persis. Tiap batch menyimpan versi aturan yang dipakai; tiap baris benefit menyimpan versi aturannya. |
| **Idempotent consumer** | `inbound_files` dengan kunci SHA-256 | Pengirim FTP sering mengirim ulang. Isi file yang sama diproses sekali saja; duplikat dilewati dan dicatat di audit. File yang gagal bisa diulang dengan upload ulang. |
| **Marker selesai + checksum** | file `.done` | Tidak pernah membaca file yang belum selesai di-upload; mendeteksi transfer rusak. Konvensi yang sama untuk file keluar ke Core Banking. |
| **Publish atomik** | upload `.part`, lalu rename | Core Banking tidak pernah melihat file setengah jadi. |
| **Batch all-or-nothing** | jalur gagal | Bank tidak boleh membayar cashback setengah bulan hanya karena baris ke-3.000.001 rusak. Ambang reject (default 1%) menentukan "lewati baris rusak" atau "hentikan". |
| **Transactional outbox** | ekspor audit ke Loki | Audit event ditulis dalam transaksi DB yang sama dengan perubahannya. Exporter di background mengirimnya ke Grafana Cloud dengan cursor. Kalau Grafana Cloud mati, tidak ada yang hilang. |
| **Hash chain (bukti anti-manipulasi)** | `audit_events.prev_hash/hash` | Mengubah atau menghapus baris audit lama akan memutus rantai; `GET /api/audit/verify` menemukan event pertama yang rusak. |
| **Pemisahan API / worker** | `benefit-evaluator api` dan `... worker` | Trafik request dan kerja background punya profil beban, kegagalan, dan skala yang berbeda; dipisah supaya batch 5 juta baris tidak memperlambat API, dan masing-masing bisa restart dan di-scale sendiri. |
| **Database sebagai antrian kerja** | `scan_requests` | API menitipkan scan manual ke worker tanpa perlu tahu worker ada di mana. `UPDATE ... WHERE status = 'PENDING'` bersyarat memastikan tiap permintaan diambil tepat satu worker. |
| **Lease + heartbeat (dengan fencing)** | klaim `inbound_files` | Klaim kedaluwarsa kalau tidak diperpanjang, jadi worker yang mati tidak membuat file macet; pemilik mengecek ulang klaimnya sebelum publish dan hanya commit selama masih pemiliknya, jadi worker yang lambat tidak bisa publish setelah kehilangan klaim. |
| **Leader election lewat lease** | `audit_export_cursor.lease_owner` | Dengan beberapa worker, hanya satu yang ekspor ke Loki pada satu waktu; yang lain mengambil alih kalau ia berhenti. |
| **Data parallelism** | evaluasi | Nasabah saling independen, jadi dibagi per chunk, satu per core CPU. Tidak ada lock selama evaluasi. |

## 5. Keputusan desain utama dan alternatif yang dipertimbangkan

### 5.1 Aturan disimpan di mana dan dalam bentuk apa?

- **Dipilih:** decision JDM Zen Engine disimpan sebagai JSON di OceanBase, satu
  baris per versi immutable, dengan penunjuk ke versi aktif.
- **Alternatif yang ditolak:**
  - *Fungsi Rust per benefit (hard-code).* Paling cepat ditulis, tapi tiap
    perubahan program = ubah kode, review, deploy. Gagal memenuhi "may change anytime".
  - *Aturan sebagai baris threshold (field, operator, value).* Terlihat fleksibel,
    tapi akhirnya kita menulis rule engine sendiri, dan kombinasi (AND/OR, tier,
    batas maksimum) cepat jadi rumit. Zen sudah menyelesaikannya dan diminta brief.
  - *File decision di disk / Git.* Enak untuk developer, tapi perubahan aturan jadi
    deploy lagi, dan DB tidak punya catatan versi mana yang aktif kapan.

### 5.2 Versi aturan: diubah langsung atau immutable?

- **Dipilih:** versi immutable. "Edit" = tambah versi N+1; "aktifkan" = pindah penunjuk.
- **Kenapa:** auditor bertanya "kenapa nasabah X dapat cashback bulan Desember?".
  Baris benefit menyebut `CC_CASHBACK v1`; v1 masih ada byte per byte (dengan
  checksum SHA-256), dan audit log mencatat siapa yang mengaktifkannya dan kapan.
- **Konsekuensi:** baris lebih banyak, tidak berarti di skala ini.

### 5.3 FTP atau SFTP?

- **Dipilih:** SFTP (container OpenSSH, client Rust murni `russh`).
- **Kenapa:** FTP biasa mengirim password dan data nasabah tanpa enkripsi. Bank
  memakai SFTP untuk pertukaran file. Arsitekturnya tetap sama ("FTP" di brief
  maksudnya transfer file).
- **Pilihan library:** `russh` + `russh-sftp` (Rust murni, async) dibanding
  `ssh2` (membungkus library C libssh2 dan butuh OpenSSL), supaya build tidak
  bergantung pada library C dan bisa jalan di image distroless.
- **Host key:** `SFTP_HOST_KEY_FINGERPRINT` mengunci kunci server di production;
  kosong berarti "terima dan catat di log", hanya untuk development.

### 5.4 Bagaimana memproses jutaan baris?

- **Dipilih:** baca file sekali secara streaming, simpan satu agregat per nasabah
  di hash map, urutkan per customer id, evaluasi paralel, tulis output.
- **Alternatif yang ditolak:**
  - *Masukkan semua baris ke OceanBase lalu `GROUP BY`.* I/O jadi dua kali lipat
    (tulis 5,5 juta baris lalu baca lagi), database jadi bottleneck, dan rule
    engine tetap butuh objek per nasabah di memori.
  - *Message queue (Kafka) + streaming worker.* Dibuat untuk aliran data terus-
    menerus, bukan file bulanan. Menambah cluster tanpa manfaat.
  - *Sort file di luar memori dulu.* Hanya perlu kalau nasabah tidak muat di
    memori: 1 juta nasabah butuh puncak ~1 GB. Dicatat sebagai jalur scaling.
- **Terukur:** 1 juta nasabah / 5,5 juta baris dalam 16,6 detik di 4 vCPU.

### 5.5 Kenapa benefit juga disimpan di database?

File keluar untuk Core Banking; tabel `customer_benefits` adalah catatan bank
sendiri ("apa keputusan kita untuk nasabah X tiap bulan, dengan versi aturan
mana?"), bisa dicek lewat `GET /api/customers/{id}/benefits`. Hanya benefit yang
diberikan yang disimpan (sekitar 12% nasabah di data uji), dengan multi-row
`INSERT` 1.000 baris sekali kirim.

### 5.6 Audit trail: database, Grafana Cloud, atau keduanya?

- **Dipilih:** keduanya. `audit_events` di OceanBase adalah system of record;
  Grafana Cloud (Loki) mendapat salinan untuk pencarian, dashboard, dan alert.
- **Kenapa tidak Grafana Cloud saja:** itu SaaS eksternal, retensinya diatur
  paket harga, bisa tidak terjangkau, dan tidak satu transaksi dengan perubahan kita.
  Catatan untuk regulator tidak boleh bergantung pada panggilan network.
- **Kenapa tidak DB saja:** brief meminta Grafana Cloud, dan tim operasional butuh
  pencarian dan alert.
- **Cara sinkron:** transactional outbox + cursor (bagian 4).
- **Yang diaudit:** aturan dibuat / versi baru / diaktifkan / dinonaktifkan, batch
  mulai / selesai / gagal, duplikat dilewati, file ditolak, service start.
  Keputusan per nasabah ada di `customer_benefits`, bukan di rantai audit, supaya
  rantainya kecil dan batch tetap cepat.

### 5.7 Kenapa hash chain, dan kenapa ID audit bukan AUTO_INCREMENT?

- Append-only "berdasarkan kesepakatan" tidak cukup; DBA bisa saja mengubah baris.
  Dengan hash chain, perubahan atau penghapusan event mana pun bisa dideteksi.
  (Di production, app juga diberi grant INSERT-only dan hash terakhir dijangkarkan
  ke tempat eksternal, misalnya stream Loki yang sudah menerima setiap hash.)
- **Detail OceanBase:** di database terdistribusi, nilai AUTO_INCREMENT unik tapi
  tidak dijamin tanpa celah dan tidak dijamin urut sesuai commit. Rantai butuh
  keduanya, jadi ID diambil dari satu baris `audit_chain_head` yang dikunci dengan
  `SELECT ... FOR UPDATE`. Penulisan audit jadi berurutan, tidak masalah karena
  per batch hanya beberapa event, bukan satu per nasabah.
- JSON yang di-hash (`details`, decision aturan) disimpan sebagai `LONGTEXT`
  dalam bentuk kanonik (key terurut), karena kolom JSON bisa memformat ulang
  dokumen dan mengubah byte-nya.

### 5.8 Uang

- `rust_decimal` di semua tempat, aritmetika eksak, maksimal 2 desimal. Zen Engine
  juga memakai `Decimal` di dalamnya; input dibangun langsung sebagai `Decimal`
  (bukan lewat JSON `f64`), jadi `9.999.999,99` tidak pernah terbulatkan jadi
  `10.000.000`. Angka di payload ditulis sebagai string desimal (`"cashbackAmount": "125000"`).
- Unit test: `9999999.99` -> tidak dapat cashback; `10000000.00` -> dapat (inklusif).

### 5.9 Deployment

- Dockerfile multi-stage, runtime `gcr.io/distroless/cc-debian13:nonroot`:
  ~50 MB, tanpa shell, non-root. Semua image multi-arch (jalan di Apple Silicon).
- Konfigurasi hanya dari environment variable; secret tidak pernah dicetak
  (implementasi `Debug` khusus yang menyamarkannya, ada unit test-nya).
- Migrasi jalan di job sekali jalan `migrate` (service compose; di production bisa
  Kubernetes Job atau init container) sebelum API dan worker start; job ini juga
  men-seed dua program dari brief kalau tabel aturan kosong. API dan worker hanya
  menunggu sampai skema terbaru. Lock migrasi sqlx (`GET_LOCK`) dimatikan karena
  tidak bisa diandalkan di semua engine yang kompatibel MySQL, jadi aturan "hanya
  satu proses yang migrasi" dijamin oleh cara deploy.
- Di lokal, deployment-nya **tiga project Docker Compose**: `infra` (OceanBase,
  SFTP, Loki/Grafana opsional; pemilik volume dan pembuat network
  `benefit-evaluator`), `app` (migrate + API), dan `worker`. App dan worker
  bergabung ke network itu sebagai external dan memanggil service bersama
  lewat nama. Jadi `make up-app` / `make down-worker` menyalakan, mematikan,
  atau me-rebuild satu sisi tanpa menyentuh sisi lain, sama seperti nanti di
  production keduanya jadi dua rilis terpisah (database-nya managed service).
  `migrate` ada di stack app karena API yang dirilis duluan; worker tidak pernah
  migrasi, ia menunggu sampai skema terbaru, jadi urutan start kedua stack bebas.
- Healthcheck Docker untuk kedua service memanggil binary-nya sendiri
  (`benefit-evaluator healthcheck URL`), karena image distroless tidak punya shell
  atau curl. Keduanya `restart: unless-stopped`; worker diberi waktu 2 menit saat
  dihentikan untuk menyelesaikan batch yang sedang jalan.

### 5.10 API dan worker sebagai proses terpisah

**Sebelumnya:** satu proses menjalankan API HTTP, scheduler `tokio::time::interval`
yang scan SFTP tiap 30 detik, pipeline batch, dan exporter Loki.
**Sekarang:** `benefit-evaluator api` hanya melayani HTTP; `benefit-evaluator
worker` menjalankan scheduler, permintaan scan manual, pipeline batch, dan
exporter. Kode sama, image sama, command berbeda.

**Kenapa dipisah?**

- **Isolasi beban.** Batch memakai semua core untuk evaluasi dan banyak memori
  (~1 GB untuk 1 juta nasabah). Dalam satu proses, itu berebut dengan request API;
  panggilan admin aturan atau dry-run tidak boleh jadi lambat gara-gara batch
  bulanan sedang jalan. Sekarang API bisa diberi limit CPU/memori kecil dan worker
  limit besar.
- **Isolasi kegagalan.** Kalau batch membuat worker crash (kehabisan memori, panic
  di library native), API tetap hidup dan tetap menjawab. Kalau API di-redeploy,
  batch yang sedang jalan tidak ikut mati.
- **Scaling sendiri-sendiri.** API di-scale sesuai trafik request (berapa pun
  replika di belakang load balancer). Worker di-scale sesuai jumlah file. Dulu,
  menambah instance untuk trafik API juga menambah scheduler yang polling SFTP.
- **Operasional lebih jelas.** Tiap sisi punya stack Compose sendiri:
  `make logs-worker` adalah log batch, `make down-app` mematikan API sementara
  worker tetap memproses file (dan sebaliknya); masing-masing punya health
  check, restart policy, dan timeout stop sendiri.

**Cara API meminta scan sekarang.** API tidak pernah menyentuh SFTP. `POST
/api/batches/scan` menulis baris `PENDING` di `scan_requests`; worker mengecek
tabel itu tiap detik, mengambil semua permintaan yang menunggu (`UPDATE ... SET
RUNNING WHERE id = ? AND status = 'PENDING'`, jadi dua worker tidak pernah
mengambil yang sama), menjalankan satu scan, lalu menulis laporannya kembali.
Dengan `?wait=true` API menunggu baris itu selesai dan mengembalikan laporannya,
jadi `make scan` dan e2e test tetap jalan seperti sebelumnya. Kalau sudah ada
permintaan yang menunggu, permintaan baru ikut ke situ, tidak bikin antrian baru.

**Alternatif yang dipertimbangkan.**

| Opsi | Kenapa tidak (di sini) |
|---|---|
| Tetap satu proses, tambah flag untuk mematikan scheduler | Tetap satu deployable, API tetap menjalankan scan manual, dan tidak ada yang mencegah dua instance dengan flag menyala scan bersamaan. |
| Crate / repo / image terpisah | Kerja build dan rilis bertambah tanpa manfaat: kedua peran memakai domain, store, dan config yang sama. Satu image dengan subcommand itu pola umum (Rails/Sidekiq, management command Django). |
| Message broker (RabbitMQ, Kafka, Redis) antara API dan worker | Satu cluster lagi untuk dijalankan, hanya untuk beberapa scan manual per bulan. Database sudah ada, transaksional, dan merupakan system of record. Polling satu tabel ber-index sekali per detik bebannya bisa diabaikan. |
| Kubernetes CronJob (atau crontab host) sebagai ganti worker yang selalu jalan | Cocok untuk production di Kubernetes: `worker` bisa ditambah mode `--once`. Tapi worker yang selalu jalan juga melayani permintaan manual dalam satu detik dan bisa berhenti dengan rapi; untuk Docker Compose ini yang paling sederhana. |
| API memanggil worker lewat HTTP (proxy) | API harus tahu alamat worker, dan rusak kalau worker lebih dari satu. |

**Apakah dua worker bisa memproses file yang sama?** Tidak.

1. Klaim file adalah `INSERT IGNORE` pada primary key SHA-256: hanya satu worker
   yang menang; yang lain melihat `in_progress` dan lanjut. Isi yang sama dikirim
   lagi nanti: `duplicate`.
2. Klaim itu sebuah **lease**: pemiliknya memperbarui `updated_at` tiap 30 detik
   (`BATCH_CLAIM_LEASE_SECS / 4`). Kalau worker mati (container di-kill, OOM,
   mesin hilang), klaim berhenti diperpanjang; setelah 120 detik worker lain boleh
   mengambil alih lewat satu `UPDATE` bersyarat yang mengecek ulang pemilik dan
   umur klaim, jadi hanya satu pengambilalihan yang menang. Batch milik worker
   yang mati ditutup `FAILED` ("abandoned", audit `BATCH_ABANDONED`) dan benefit
   setengah jadinya dihapus.
3. **Fencing:** sebelum upload ke Core Banking, worker mengecek bahwa klaim masih
   miliknya, dan update akhir `COMPLETED` hanya berhasil `WHERE batch_id =
   <milikku>`. Worker yang sempat "membeku" melewati lease-nya tidak bisa publish
   atau commit. Celah yang tersisa (membeku > 2 menit tepat di antara cek dan
   upload) hanya membuat file output yang sama ditulis ulang dengan nama dan isi
   yang sama, yang memang harus bisa diterima Core Banking karena pengiriman SFTP
   bisa diulang.
4. Sebelum dipisah, celah ini juga ada: proses yang di-kill meninggalkan file
   `PROCESSING` selamanya. Lease menutupnya.

**Exporter audit** juga pindah ke worker (itu kerja background), dan exporter
harus cuma satu; kalau dua, keduanya membaca cursor yang sama dan mengirim event
yang sama dua kali. Dengan beberapa replika worker, lease pada baris cursor
(`lease_owner`, `lease_until`, 30 detik, diperpanjang tiap putaran) memilih satu
exporter; kalau ia berhenti, yang lain mengambil alih dalam 30 detik. Statusnya
(target, sukses terakhir, error terakhir) disimpan di samping cursor, jadi `GET
/api/audit/export` di API tetap bisa menampilkannya.

**Biayanya.** Satu tabel baru (`scan_requests`), enam kolom di
`audit_export_cursor`, job `migrate`, tiga file Compose (bukan satu), endpoint health di worker,
dan scan manual sekarang butuh sampai satu interval polling (1 detik) untuk mulai.

## 6. Kenapa Rust (dibanding Go) untuk workload ini?

Perbandingan yang adil, dari sudut pandang orang yang bahasa utamanya Go:

| Topik | Rust | Go |
|---|---|---|
| Kebenaran saat compile | Tidak ada null, `Result` wajib ditangani, data race jadi error compile (borrow checker), `match` wajib lengkap. | `nil` panic dan error yang tidak dicek masih mungkin; race ketahuan saat runtime dengan `-race`. |
| Kerja batch berat CPU | Tanpa jeda GC, abstraksi tanpa biaya, memori bisa diprediksi: 1 juta nasabah puncak ~1 GB, throughput stabil. | Sangat bagus juga, tapi kerja GC bertambah dengan jutaan objek kecil (satu agregat per nasabah). |
| Uang | `rust_decimal` terintegrasi dengan serde, sqlx, dan Zen Engine (Zen ditulis dalam Rust dan memakai `Decimal`). | Perlu library decimal pihak ketiga; mudah tergelincir ke `float64`. |
| Zen Engine | Crate native, tanpa FFI. | Ada binding Go, tapi memanggil Rust lewat cgo. |
| Model concurrency | async (Tokio) untuk I/O + thread biasa untuk CPU; compiler memeriksa apa yang boleh pindah thread (`Send`/`Sync`). | goroutine lebih mudah ditulis; scheduler menangani I/O dan CPU sekaligus. |
| Kurva belajar / kecepatan menulis | Lebih curam: ownership, lifetime, async trait. Compile lebih lama. | Lebih cepat dipelajari dan ditulis, compile cepat. |
| Binary / image | Satu binary ~5 MB, image distroless ~50 MB. | Mirip. |

Ringkasan jujur: Go juga akan bekerja baik di sini. Kelebihan Rust yang benar-benar
terasa di project ini: compiler menangkap pertanyaan thread-safety yang nyata
(bagian 8, `Variable` milik Zen tidak `Send`), uang tetap eksak dari ujung ke
ujung, dan throughput stabil tanpa tuning GC. Biayanya: lebih banyak waktu
"berdebat" dengan compiler dan build lebih lama.

## 7. Bagaimana kalau perlu skala lebih besar?

- **Vertikal:** evaluasi naik sesuai jumlah core (`EVAL_WORKERS`).
- **Horizontal:** API dan worker di-scale terpisah
  (`docker compose -f compose.worker.yml up -d --scale worker=3`; port worker tidak di-publish, jadi
  replika tidak bentrok). Supaya beberapa worker bisa mengerjakan satu bulan,
  pecah file bulanan (per rentang customer id) jadi beberapa file; tiap worker
  mengklaim file yang berbeda. Klaim file (lease), antrian permintaan scan, lease
  ekspor, dan lock chain head audit semuanya aman untuk banyak instance.
- **Batas memori:** di atas ~10 juta nasabah per file, sort/partisi file dulu
  (external sort per customer id), lalu agregasi per nasabah dengan memori konstan.
- **Database:** OceanBase terdistribusi; `customer_benefits` bisa dipartisi per periode.

## 8. Hambatan selama development dan cara mengatasinya

| # | Hambatan | Gejalanya | Solusi |
|---|---|---|---|
| 1 | **Rate limit Docker Hub** di environment development | `429 Too Many Requests` saat pull image OceanBase dan Rust | Development dan load test memakai MySQL 8 (protokol sama), verifikasi OceanBase dipindah ke GitHub Actions yang menjalankan e2e test dan load test dengan image OceanBase asli setiap push. |
| 2 | **Nilai Zen Engine tidak thread-safe** | `zen_expression::Variable` memakai `Rc` (tidak `Send`), jadi future evaluasi tidak bisa pindah antar worker Tokio | Dicek bahwa `Decision` hasil compile sendiri `Send + Sync`, dibagi lewat `Arc`, dan evaluasi dijalankan di thread OS biasa (`std::thread::scope`) dengan `futures::executor::block_on`. Batch memanggilnya lewat `spawn_blocking`, jadi HTTP tetap responsif. |
| 3 | **sqlx 0.9 menolak SQL dinamis** | error compile "dynamic SQL strings should be audited for possible injections" | SQL ditulis literal sebisa mungkin; query yang dirangkai dari konstanta compile-time dibungkus `AssertSqlSafe` dengan komentar. Input user selalu lewat bind parameter. |
| 4 | **Rename SFTP lintas mount** | archive `inbound -> archive` gagal dengan "Failure" SFTP yang tidak jelas | inbound dan archive adalah dua mount Docker berbeda, dan `rename` tidak bisa lintas mount point (EXDEV). Solusi: satu folder induk (`./data/sftp`) di-mount. Gagal archive setelah batch sukses sekarang hanya warning, karena idempotensi sudah mencegah proses ulang. |
| 5 | **Plugin auth MySQL 8** | `RSA auth backend disabled` saat konek ke MySQL lokal | MySQL 8 default `caching_sha2_password` yang butuh TLS atau RSA. OceanBase memakai `mysql_native_password`, jadi hanya user tes lokal yang diganti. |
| 6 | **Kekhasan OceanBase** | AUTO_INCREMENT tidak urut antar node; migrator sqlx memakai `GET_LOCK()` | ID audit dari baris chain head yang dikunci; lock migrasi dimatikan (satu instance migrasi saat startup). |
| 7 | **Format ulang JSON merusak hash** | kolom JSON bisa menormalkan spasi/urutan key | JSON kanonik disimpan sebagai `LONGTEXT`. |
| 8 | **Borrow checker di loop CSV** | memakai ulang `Vec<&str>` yang meminjam dari record yang ditimpa di iterasi berikutnya | Field dipinjam ke array tetap `[&str; 6]` per baris: tanpa alokasi dan tanpa pinjaman lintas iterasi. |
| 9 | **Optimasi dari hasil pengukuran** | evaluasi adalah fase paling lambat | Objek input dibangun ulang untuk setiap aturan; sekarang dibangun sekali per nasabah lalu di-deep-copy per aturan: evaluasi -28% (2.265 -> 1.631 ms untuk 200 ribu nasabah). |
| 10 | **File hilang di image Docker** | build Docker di CI gagal: `couldn't read rules/CC_CASHBACK.json` | Decision seed di-embed dengan `include_str!` saat compile, jadi build context butuh `rules/`; ditambah `COPY rules ./rules`. Build Docker di CI yang menangkapnya. |

## 9. Bagaimana menemukan titik error?

Lapisan bukti, dari yang paling cepat sampai paling dalam:

1. **Status batch:** `GET /api/batches/{id}` menampilkan `status`, `error`
   (rantai error lengkap, misalnya `an active rule failed to compile: ...`),
   jumlah baris, dan waktu tiap fase (`download_ms`, `parse_aggregate_ms`,
   `evaluate_ms`, ...). Fase yang lambat langsung kelihatan.
2. **Baris yang ditolak:** `GET /api/batches/{id}/rejections` berisi nomor baris,
   alasan (`event_date 2026-11-30 is outside the file period 2026-12`), dan isi
   baris aslinya, supaya pengirim bisa memperbaiki ekspornya.
3. **Audit trail:** `GET /api/audit?batch_id=...` menceritakan perjalanan batch
   (mulai, selesai, atau gagal beserta alasan), dan setiap perubahan aturan
   (siapa, kapan, versi berapa, checksum). `GET /api/audit/verify` membuktikan
   jejaknya utuh.
4. **Log terstruktur:** `LOG_FORMAT=json`, satu objek JSON per baris berisi
   `batch_id`, `file`, jumlah, dan waktu; setiap request HTTP di-trace
   (`tower-http` TraceLayer). Di Grafana: `{app="benefit-evaluator"} | json`.
5. **Readiness:** `/health/ready` mengecek database; `/api/audit/export`
   menunjukkan apakah ekspor ke Grafana Cloud jalan (`last_error`, `last_success_at`).
6. **Desain error:** error bertipe (`thiserror`) di domain (tiap error baris
   menyebut persis apa yang salah), konteks `anyhow` di setiap langkah I/O
   (`open remote files/inbound/x.csv: ...`), dan respons HTTP 500 tidak pernah
   membocorkan detail internal: detail ke log, client dapat pesan umum.
7. **Test yang melokalisasi error:** unit test per aturan domain (batas
   9.999.999,99 vs 10.000.000,00, hanya Desember, batas maksimum), e2e test yang
   mencocokkan jumlah dan total cashback persis, dan load test yang gagal kalau
   output tidak sama dengan hasil yang diharapkan generator.
8. **Dry run:** `POST /api/evaluate?rule=CC_CASHBACK&version=3` mengevaluasi satu
   nasabah dengan versi tertentu tanpa menyimpan apa pun, jadi pembuat aturan
   bisa men-debug aturan sebelum diaktifkan.

## 10. Strategi testing

| Level | Apa | Di mana |
|---|---|---|
| Unit | parsing periode, validasi baris (8 jenis data rusak), agregasi desimal eksak, dua aturan seed termasuk batas dan cap, validasi kontrak, paralel == sekuensial, hash chain (valid, dimanipulasi, dihapus), penyamaran secret di config | `src/**` `#[cfg(test)]` |
| HTTP | endpoint health tanpa DB (503 saat DB mati) | `tests/health.rs` |
| End-to-end | DB + SFTP + HTTP sungguhan: batch dengan cek output persis, duplikat dilewati, versi aturan baru mengubah hasil, file rusak gagal total dan tidak mengirim apa pun, riwayat nasabah, verifikasi audit, ekspor Loki dengan auth | `tests/e2e.rs` |
| Load | batch 200 ribu dan 1 juta nasabah + API 30 detik, dengan cek kebenaran | `scripts/loadtest.sh` |
| CI | semua di atas di GitHub Actions, e2e dan load test dengan OceanBase CE | `.github/workflows/ci.yml` |

## 11. Yang akan saya kerjakan berikutnya di production

- Autentikasi (OIDC untuk API admin, actor dari token, bukan header `X-Actor`)
  dan alur maker-checker: satu orang mengusulkan versi aturan, orang lain menyetujui aktivasinya.
- SFTP dengan key, host key yang dikunci; TLS ke OceanBase.
- Grant INSERT-only untuk tabel audit; jangkar eksternal berkala untuk hash audit terakhir.
- Metrik (Prometheus / Grafana Cloud metrics): durasi batch, baris/detik, jumlah reject.
- Tanggal berlaku aturan (`valid_from`/`valid_to`) supaya program bisa dijadwalkan.

## 12. Pertanyaan yang mungkin muncul, jawaban singkat

- **"Kenapa scheduler jadi worker terpisah?"** Profil beban, kegagalan, dan skala
  berbeda dari API: batch tidak boleh memperlambat API, crash di satu sisi tidak
  boleh menjatuhkan sisi lain, dan masing-masing di-scale sendiri. Image sama,
  command beda, jadi biayanya hampir nol. (Bagian 5.10.)
- **"Bagaimana API memicu batch kalau API tidak menjalankan batch?"** API menulis
  baris di `scan_requests`; worker mengambilnya dalam satu detik dan menulis
  laporannya kembali. Database jadi antriannya; tidak perlu broker.
- **"Kalau worker mati di tengah batch?"** Klaim filenya adalah lease yang
  diperpanjang tiap 30 detik. Setelah 120 detik tanpa perpanjangan, worker lain
  mengambil alih file itu, menutup batch yang mati sebagai abandoned, lalu
  memproses file sekali.
- **"Dua worker, satu file?"** Satu menang klaim, yang lain melewatinya
  (`in_progress`). Diuji di e2e test dengan dua worker terjadwal.
- **"Kenapa tiga stack Compose?"** Supaya app dan worker benar-benar dideploy
  terpisah: mematikan, me-rebuild, atau men-scale satu sisi tidak menyentuh sisi
  lain. Bagian bersama (database, SFTP) punya stack sendiri, seperti database
  managed di production. Demo: `make down-app`, worker tetap memproses file
  berikutnya.

- **"Kenapa tidak pakai message queue?"** Batch bulanan; queue menambah cluster dan
  tidak memberi apa pun yang belum diberikan file + registry idempotensi.
- **"Kalau file yang sama dikirim dua kali?"** SHA-256 sama -> dilewati dan dicatat di audit.
- **"Kalau file baru setengah ter-upload?"** Belum ada marker `.done` -> tidak
  disentuh; checksum di marker tidak cocok -> menunggu.
- **"Kalau aturan berubah di tengah batch?"** Batch mengambil snapshot versi aktif
  di awal dan mencatatnya; perubahan berlaku untuk batch berikutnya.
- **"Bagaimana tahu hasilnya benar?"** Generator deterministik menghitung hasil yang
  diharapkan secara terpisah; e2e dan load test membandingkan persis, termasuk
  total cashback sampai ke sen.
- **"Berapa TPS-nya?"** API dry-run: ~26 ribu request/detik dengan p99 5,7 ms di
  OceanBase asli di CI (4 vCPU, app di Docker, load generator di mesin yang sama);
  ~35,7 ribu request/detik, p99 ~4 ms di container development. Batch di OceanBase:
  200 ribu nasabah / 1,1 juta baris dalam 2,8 detik (~393 ribu baris/detik,
  ~71 ribu nasabah/detik); 1 juta nasabah / 5,5 juta baris dalam 16,6 detik di
  container development. Setiap run dicek bahwa hasilnya persis benar. Kondisi
  lengkap di LOADTEST.md.
