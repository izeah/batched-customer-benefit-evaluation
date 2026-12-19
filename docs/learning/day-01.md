# Hari 1: Rust, Axum, Tokio, dan Docker untuk project ini

Catatan ini menjelaskan konsep yang dipakai di kode hari ini, dibandingkan dengan
Go/Echo yang sudah kamu kuasai. Baca sambil buka file yang disebut.

Target hari ini: kamu bisa menjelaskan ke interviewer kenapa kode di `src/`
bentuknya seperti itu, dan bisa menjalankan semuanya sendiri.

---

## 1. Cargo: `go mod` + `go build` + `go test` dalam satu alat

| Go | Rust |
|---|---|
| `go.mod` | `Cargo.toml` |
| `go.sum` | `Cargo.lock` (di-commit untuk aplikasi) |
| `go build` | `cargo build` (debug) / `cargo build --release` |
| `go run .` | `cargo run` |
| `go test ./...` | `cargo test` |
| `gofmt` | `cargo fmt` |
| `go vet` / golangci-lint | `cargo clippy` |

Di `Cargo.toml` ada `features`, misalnya `tokio = { features = ["macros", "rt-multi-thread"] }`.
Feature itu seperti build tag di Go: hanya bagian library yang kamu minta yang ikut
dikompilasi. Kita matikan default sqlx dan hanya ambil driver `mysql`, jadi driver
Postgres/SQLite tidak ikut terbawa.

**Kenapa build pertama lama (2 menit)?** Rust mengompilasi semua dependency dari
source, termasuk QuickJS (kode C) di dalam Zen Engine. Build berikutnya cepat karena
hasilnya di-cache di `target/`.

## 2. Ownership, borrowing, dan `&`

Ini konsep yang paling beda dari Go. Di Go, garbage collector membersihkan memori.
Di Rust, setiap nilai punya **satu pemilik**; saat pemiliknya keluar scope, nilainya
dibuang. Tidak ada GC.

```rust
let cfg = AppConfig::from_env()?;      // cfg memiliki AppConfig
db::connect_lazy(&cfg.database);       // & = "pinjam", cfg tetap milik kita
```

- `&T` = pinjam untuk dibaca (boleh banyak sekaligus).
- `&mut T` = pinjam untuk diubah (hanya satu, tidak boleh bersamaan dengan `&T`).
- Tanpa `&` = **pindah kepemilikan** (move). Setelah itu variabel lama tidak bisa dipakai.

Aturan ini dicek saat compile, jadi data race seperti di Go (yang baru ketahuan pakai
`go test -race`) langsung jadi error compile di Rust.

Lihat `src/infra/db.rs`: `connect_lazy(cfg: &DatabaseConfig)` hanya meminjam config,
tidak mengambil alih.

## 3. Error handling: `Result` dan `?`

Go:

```go
cfg, err := LoadConfig()
if err != nil {
    return fmt.Errorf("invalid configuration: %w", err)
}
```

Rust (`src/main.rs`):

```rust
let config = AppConfig::from_env().context("invalid configuration")?;
```

- `Result<T, E>` = "sukses berisi T, atau gagal berisi E". Mirip `(T, error)` di Go,
  tapi compiler **memaksa** kamu menangani error-nya.
- `?` = "kalau error, langsung return error itu ke pemanggil". Persis pola
  `if err != nil { return err }`, tapi satu karakter.
- `thiserror` (dipakai di `config.rs`) untuk mendefinisikan tipe error sendiri di library.
- `anyhow` (dipakai di `main.rs`) untuk error di level aplikasi, plus `.context(...)`
  yang setara `fmt.Errorf("...: %w", err)`.

Tidak ada `nil` di Rust. Nilai yang mungkin kosong pakai `Option<T>` (`Some(x)` atau
`None`). Lihat `from_lookup` di `config.rs` yang menerima `Option<String>`.

## 4. Tokio dan `async`/`.await`

Di Go, goroutine dan scheduler sudah bawaan bahasa. Di Rust, bahasa hanya menyediakan
`async`/`.await`; **runtime**-nya dipilih sendiri. Tokio adalah runtime paling umum.

```rust
#[tokio::main]              // membuat runtime Tokio, lalu menjalankan main
async fn main() -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;   // .await = tunggu tanpa memblok thread
    ...
}
```

| Go | Rust + Tokio |
|---|---|
| `go f()` | `tokio::spawn(f())` |
| `select { case <-a: case <-b: }` | `tokio::select! { _ = a => {}, _ = b => {} }` |
| `context.WithTimeout` | `tokio::time::timeout(dur, fut)` |
| `signal.Notify` | `tokio::signal::ctrl_c()` / `unix::signal(...)` |

Perbedaan penting: `async fn` di Rust itu **lazy**. Memanggil `db::ping(&pool)` hanya
membuat "future"; tidak ada yang jalan sampai di-`.await`. Di Go, `go f()` langsung jalan.

Contoh di `src/http/health.rs`:

```rust
let ping = tokio::time::timeout(Duration::from_secs(2), db::ping(&state.db)).await;
match ping {
    Ok(Ok(())) => ...  // selesai < 2 detik dan query sukses
    Ok(Err(e)) => ...  // selesai tapi query gagal
    Err(_)     => ...  // kena timeout
}
```

`match` itu seperti `switch` yang wajib menangani semua kemungkinan. Kalau satu kasus
lupa ditulis, compile error.

## 5. Axum dibandingkan Echo

| Echo (Go) | Axum (Rust) |
|---|---|
| `e := echo.New()` | `Router::new()` |
| `e.GET("/health", h)` | `.route("/health/live", get(health::live))` |
| `func h(c echo.Context) error` | `async fn live() -> Json<HealthResponse>` |
| `c.JSON(200, x)` | return `Json(x)` atau `(StatusCode::OK, Json(x))` |
| `e.Use(middleware.Logger())` | `.layer(TraceLayer::new_for_http())` |
| dependency lewat closure/struct | `.with_state(state)` + `State(state): State<AppState>` |
| `e.Start(":8080")` | `axum::serve(listener, app)` |

Yang paling beda: **extractor**. Di Echo kamu ambil data dari `c` (`c.Param`, `c.Bind`).
Di Axum kamu cukup menulis tipe di parameter handler, dan Axum yang mengisinya:

```rust
pub async fn ready(State(state): State<AppState>) -> (StatusCode, Json<HealthResponse>)
```

Besok kita pakai extractor lain: `Path(id)`, `Json(body)`, `Query(params)`.

Handler mengembalikan apa pun yang mengimplementasikan trait `IntoResponse`. Tuple
`(StatusCode, Json<...>)` sudah otomatis bisa.

`#[derive(Serialize)]` di struct = setara struct tag `json:"..."` di Go, tapi kodenya
dibuat saat compile, bukan lewat reflection.

## 6. Trait (dan kenapa `AppState` harus `Clone`)

Trait mirip interface Go, bedanya diimplementasikan secara eksplisit (`impl Trait for Type`)
atau otomatis lewat `#[derive(...)]`.

- `#[derive(Clone)]` di `AppState`: Axum meng-clone state untuk tiap request. `MySqlPool`
  di dalamnya sebenarnya `Arc` (pointer dengan reference count), jadi clone cuma menambah
  counter, bukan menyalin koneksi.
- `impl fmt::Debug for DatabaseConfig` di `config.rs`: kita tulis manual supaya password
  dicetak `***`. Coba jalankan app dan lihat log `starting benefit evaluator`: password
  tidak pernah muncul. Detail kecil seperti ini bagus disebut di interview bank.

## 7. Struktur folder dan layering

```text
http    -> menerima request, validasi, ubah ke/dari JSON
domain  -> logika bisnis murni (tanpa DB, tanpa network)
infra   -> OceanBase, SFTP, Grafana Cloud
```

Sama seperti handler/service/repository di Go. Bedanya, di Rust modul didaftarkan
eksplisit dengan `mod` / `pub mod` (lihat `src/lib.rs`, `src/http/mod.rs`). File yang
tidak didaftarkan tidak ikut dikompilasi.

`lib.rs` + `main.rs` dipisah supaya test di folder `tests/` bisa memakai
`benefit_evaluator::http::router(...)` tanpa menjalankan `main`.

## 8. Testing

- Unit test ditulis di file yang sama, di dalam `#[cfg(test)] mod tests { ... }`
  (lihat bagian bawah `config.rs`). Seperti `_test.go`, tapi satu file.
- Integration test di folder `tests/`, memakai crate seperti pengguna luar.
- `#[tokio::test]` untuk test async.
- `tests/health.rs` memanggil router langsung lewat `oneshot` (tanpa membuka port),
  mirip `httptest.NewRecorder()` di Go.
- `tests/zen_smoke.rs` membuktikan Zen Engine bisa mengevaluasi aturan cashback
  (batas 10 juta, inklusif).

## 9. Zen Engine sekilas

Zen Engine menjalankan **decision** dalam format JSON (JDM). Isinya graph node:
`inputNode` → `decisionTableNode` → `outputNode`. Decision table-nya seperti tabel Excel:

| creditCardSpend | eligible |
|---|---|
| `>= 10000000` | `true` |
| (kosong = lainnya) | `false` |

`hitPolicy: "first"` = baris pertama yang cocok yang dipakai. Karena aturan disimpan
sebagai JSON di database, bisnis bisa mengganti batas 10 juta tanpa deploy ulang. Itu
inti requirement "benefits may change anytime". Coba buka https://editor.gorules.io
dan tempel JSON dari `tests/zen_smoke.rs` untuk melihat tabelnya secara visual.

## 10. Docker: multi-stage dan distroless

`Dockerfile` punya dua tahap:

1. **build**: image `rust` lengkap, compile `--release`. Cache mount membuat build
   ulang hanya mengompilasi kode kita.
2. **runtime**: `distroless/cc`, isinya cuma glibc dan sertifikat CA. Tidak ada shell,
   tidak ada `apt`, user non-root. Hasilnya sekitar 50 MB.

Sama seperti multi-stage Go ke `scratch`, bedanya binary Rust kita butuh glibc, jadi
pakai `distroless/cc`.

`docker-compose.yml` (sejak hari 8 dipecah jadi `compose.infra.yml`, `compose.app.yml`, `compose.worker.yml`; lihat [day-08-worker.md](day-08-worker.md)):

- `oceanbase`: mode `mini` (~6 GB RAM). `healthcheck` baru lulus setelah boot selesai
  dan password tenant sudah di-set, jadi `app` (`depends_on: condition: service_healthy`)
  tidak start terlalu cepat.
- `sftp`: OpenSSH. Folder `inbound`/`outbound` di-mount ke `./data/sftp/` supaya kamu
  bisa lihat file langsung dari Finder.
- `app`: service kita. Pool database dibuat **lazy**, jadi kalau OceanBase restart,
  app tetap hidup dan `/health/ready` berubah jadi 503 sampai DB kembali.

## 11. OceanBase singkat

- Database terdistribusi dari Ant Group, kompatibel dengan protokol MySQL, jadi kita
  pakai driver MySQL biasa (`sqlx` feature `mysql`).
- Konsep **tenant**: satu cluster dibagi menjadi beberapa tenant yang terisolasi. User
  ditulis `root@test` (user `root` di tenant `test`). Tenant `sys` khusus admin cluster.
- Port default **2881** (bukan 3306).

---

## Latihan (30 sampai 60 menit)

1. **Jalankan semuanya.** `make up`, tunggu `make ps` menunjukkan oceanbase `healthy`,
   lalu `curl localhost:8080/health/ready`. Matikan OceanBase dengan
   `docker compose stop oceanbase` dan panggil lagi: harus 503. Nyalakan lagi.
2. **Endpoint baru.** Tambahkan `GET /version` yang mengembalikan
   `{"name": "...", "version": "0.1.0"}`. Petunjuk: `env!("CARGO_PKG_VERSION")`
   mengambil versi dari `Cargo.toml` saat compile. Tambahkan test-nya di `tests/health.rs`.
3. **Config baru.** Tambahkan `DB_ACQUIRE_TIMEOUT_SECS` (default 3) ke `DatabaseConfig`
   dan pakai di `db.rs` menggantikan angka 3. Tulis unit test untuk default dan override.
4. **Pahami ownership.** Di `main.rs`, tepat setelah baris `let config = ...`, tambahkan
   `let moved = config;` lalu jalankan `cargo build`. Baca error `borrow of moved value`:
   kepemilikan `config` sudah pindah ke `moved`, jadi `config` tidak bisa dipakai lagi.
   Ganti menjadi `let moved = config.clone();` (boleh karena `AppConfig` punya
   `#[derive(Clone)]`) dan build lagi. Setelah paham, hapus baris itu.
5. **Zen.** Di `tests/zen_smoke.rs`, ubah batas menjadi `>= 8000000` dan sesuaikan
   assertion-nya sampai test lulus lagi.

Jalankan `make check` setelah selesai; itu yang dijalankan CI.

## Bacaan sebelum Hari 2 (sekitar 1 jam)

- The Rust Book bab 4 (Ownership) dan bab 9 (Error handling):
  https://doc.rust-lang.org/book/ch04-00-understanding-ownership.html
- Contoh resmi Axum, cukup `todos` dan `sqlx-postgres` (polanya sama untuk MySQL):
  https://github.com/tokio-rs/axum/tree/main/examples
- `sqlx` README bagian query dan migrations: https://github.com/launchbadge/sqlx
- Besok kita desain tabel `benefit_rules`, `benefit_rule_versions`, dan `audit_events`.
  Pikirkan dulu: kalau aturan cashback diubah di tengah bulan, batch yang mana yang
  harus pakai versi lama?
