//! End-to-end test: real database (OceanBase or MySQL), real SFTP server,
//! real HTTP API, the whole batch flow.
//!
//! The API and the worker run as two separate pieces, as in production: the
//! test talks to the API only, and the worker loop (started here in-process)
//! does the batch work it is asked for through the `scan_requests` table.
//!
//! Skipped unless `E2E=1`. Uses the same `DB_*` and `SFTP_*` variables as the
//! service. Each run creates its own database and SFTP folders, so it can run
//! against a shared environment.
//!
//! ```text
//! make db               # OceanBase + SFTP in Docker
//! E2E=1 cargo test --test e2e -- --nocapture
//! ```

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{Router, extract::State, http::HeaderMap, routing::post};
use benefit_evaluator::{
    config::{AppConfig, LokiConfig},
    domain::{evaluation::sha256_hex, period::Period},
    http,
    infra::{db, loki::LokiClient, sftp::SftpClient},
    service::{
        audit_export,
        batch::BatchService,
        rules,
        worker::{self, WorkerSettings},
    },
    state::AppState,
    testdata::{self, GenSpec},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::MySqlPool;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions, MySqlSslMode};
use tokio::sync::watch;

/// Requests captured by the fake Loki: (Authorization header, JSON body).
type Captured = Arc<Mutex<Vec<(String, Value)>>>;

struct Env {
    config: AppConfig,
    pool: MySqlPool,
    base: String,
    http: reqwest::Client,
    run_id: String,
    /// Keeps the worker loops running; send `true` to stop them.
    shutdown: watch::Sender<bool>,
}

impl Env {
    async fn get(&self, path: &str) -> Value {
        let r = self
            .http
            .get(format!("{}{path}", self.base))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success(), "GET {path} -> {}", r.status());
        r.json().await.unwrap()
    }

    async fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let r = self
            .http
            .post(format!("{}{path}", self.base))
            .header("x-actor", "e2e-test")
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = r.status().as_u16();
        (status, r.json().await.unwrap_or(Value::Null))
    }

    async fn scan(&self) -> Value {
        let (status, body) = self.post("/api/batches/scan?wait=true", json!({})).await;
        assert_eq!(status, 200, "{body}");
        body
    }

    async fn sftp(&self) -> SftpClient {
        SftpClient::connect(&self.config.sftp).await.unwrap()
    }

    /// Upload a generated file + `.done` marker (with checksum) like the sender would.
    async fn deliver(&self, spec: &GenSpec) -> testdata::Expected {
        self.deliver_with_sha(spec).await.0
    }

    /// Start a worker loop, like `benefit-evaluator worker` does.
    fn start_worker(&self, name: &str, schedule_every: Option<Duration>) {
        let batches = BatchService::new(
            self.pool.clone(),
            self.config.sftp.clone(),
            self.config.batch.clone(),
        );
        let settings = WorkerSettings {
            worker_id: format!("{name}-{}", self.run_id),
            scheduler_enabled: schedule_every.is_some(),
            poll_interval: schedule_every.unwrap_or(Duration::from_secs(3600)),
            request_poll: Duration::from_millis(100),
        };
        tokio::spawn(worker::run(
            self.pool.clone(),
            batches,
            settings,
            Default::default(),
            self.shutdown.subscribe(),
        ));
    }

    async fn deliver_with_sha(&self, spec: &GenSpec) -> (testdata::Expected, String) {
        let mut bytes = Vec::new();
        let expected = testdata::generate(spec, &mut bytes).unwrap();
        let dir = std::env::temp_dir().join(format!("e2e-{}", self.run_id));
        std::fs::create_dir_all(&dir).unwrap();
        let name = testdata::file_name(spec.period);
        let local = dir.join(&name);
        std::fs::write(&local, &bytes).unwrap();

        let sftp = self.sftp().await;
        let remote = format!("{}/{name}", self.config.sftp.inbound_dir);
        sftp.upload(&local, &remote).await.unwrap();
        sftp.write_small(&format!("{remote}.done"), sha256_hex(&bytes).as_bytes())
            .await
            .unwrap();
        sftp.close().await;
        (expected, sha256_hex(&bytes))
    }
}

async fn setup() -> Option<Env> {
    if std::env::var("E2E").as_deref() != Ok("1") {
        eprintln!("skipping e2e test (set E2E=1 and start the database + SFTP server)");
        return None;
    }
    let _ = dotenvy::dotenv();
    let run_id = uuid::Uuid::now_v7().simple().to_string()[20..].to_string();
    let mut config = AppConfig::from_env().unwrap();

    // Fresh database for this run.
    let admin = MySqlPoolOptions::new()
        .max_connections(1)
        .connect_with(
            MySqlConnectOptions::new()
                .host(&config.database.host)
                .port(config.database.port)
                .username(&config.database.user)
                .password(&config.database.password)
                .ssl_mode(MySqlSslMode::Disabled),
        )
        .await
        .expect("connect to database server (is it running?)");
    config.database.name = format!("e2e_{run_id}");
    // run_id is hex we generated ourselves, so formatting it into SQL is safe.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE {}",
        config.database.name
    )))
    .execute(&admin)
    .await
    .unwrap();

    // Separate SFTP folders for this run.
    let root = format!("e2e-{run_id}");
    config.sftp.inbound_dir = format!("{root}/inbound");
    config.sftp.outbound_dir = format!("{root}/outbound");
    config.sftp.archive_dir = format!("{root}/archive");
    let sftp = SftpClient::connect(&config.sftp)
        .await
        .expect("connect to SFTP (is it running?)");
    sftp.ensure_dir(&root).await.unwrap();
    for d in [
        &config.sftp.inbound_dir,
        &config.sftp.outbound_dir,
        &config.sftp.archive_dir,
    ] {
        sftp.ensure_dir(d).await.unwrap();
    }
    sftp.close().await;

    config.batch.work_dir = std::env::temp_dir()
        .join(format!("e2e-work-{run_id}"))
        .display()
        .to_string();
    config.batch.max_reject_ratio = 0.01;

    let pool = db::connect_lazy(&config.database);
    db::migrate(&pool).await.unwrap();
    rules::seed_defaults(&pool).await.unwrap();

    // The API: request/response only, no batch machinery.
    let app = http::router(AppState::new(pool.clone(), Duration::from_secs(600)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let (shutdown, _) = watch::channel(false);
    let env = Env {
        config,
        pool,
        base: format!("http://{addr}"),
        http: reqwest::Client::new(),
        run_id,
        shutdown,
    };
    // The worker: answers manual scan requests (schedule off, so every step
    // below decides exactly when a scan happens).
    env.start_worker("worker-a", None);
    Some(env)
}

fn spec(customers: u64, period: &str, invalid: u64, seed: u64) -> GenSpec {
    GenSpec {
        customers,
        period: Period::parse(period).unwrap(),
        avg_events: 5,
        seed,
        invalid_rows: invalid,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn full_batch_flow() {
    let Some(env) = setup().await else { return };

    // ---- 1. A December file: both rules apply. ----
    let expected = env.deliver(&spec(5_000, "202612", 10, 7)).await;
    let report = env.scan().await;
    let outcome = &report["files"][0];
    assert_eq!(outcome["outcome"], "completed", "{report}");
    let batch_id = outcome["batch_id"].as_str().unwrap().to_string();

    let batch = env.get(&format!("/api/batches/{batch_id}")).await;
    assert_eq!(batch["status"], "COMPLETED");
    assert_eq!(batch["rows_read"], expected.rows);
    assert_eq!(batch["rows_rejected"], expected.invalid_rows);
    assert_eq!(batch["customers_evaluated"], expected.customers);
    assert_eq!(batch["benefits_granted"], expected.benefits_total);
    assert_eq!(batch["rule_versions"].as_array().unwrap().len(), 2);

    let rejections = env
        .get(&format!("/api/batches/{batch_id}/rejections"))
        .await;
    assert_eq!(
        rejections.as_array().unwrap().len() as u64,
        expected.invalid_rows
    );

    // Outbound file: right rows, checksum in the marker, exact cashback total.
    let sftp = env.sftp().await;
    let out = format!(
        "{}/customer_benefits_202612.csv",
        env.config.sftp.outbound_dir
    );
    let content = sftp.read_small(&out).await.unwrap();
    let marker = String::from_utf8(sftp.read_small(&format!("{out}.done")).await.unwrap()).unwrap();
    assert_eq!(marker, sha256_hex(&content));
    assert_eq!(batch["output_sha256"], marker);
    let mut reader = csv::Reader::from_reader(content.as_slice());
    let mut rows = 0u64;
    let mut mortgage = 0u64;
    let mut cashback_total = Decimal::ZERO;
    for record in reader.records() {
        let record = record.unwrap();
        rows += 1;
        let payload: Value = serde_json::from_str(&record[5]).unwrap();
        match &record[3] {
            "CC_CASHBACK" => {
                cashback_total += payload["cashbackAmount"]
                    .as_str()
                    .unwrap()
                    .parse::<Decimal>()
                    .unwrap()
            }
            "MORTGAGE_DEC_RATE" => mortgage += 1,
            other => panic!("unexpected benefit {other}"),
        }
    }
    assert_eq!(rows, expected.benefits_total);
    assert_eq!(mortgage, expected.mortgage_eligible);
    assert_eq!(
        cashback_total.normalize().to_string(),
        expected.cashback_total
    );

    // Inbound file archived.
    let archived = sftp.list(&env.config.sftp.archive_dir).await.unwrap();
    assert!(
        archived
            .iter()
            .any(|f| f.name == "customer_events_202612.csv")
    );
    sftp.close().await;

    // ---- 2. Same file again: idempotent, skipped. ----
    env.deliver(&spec(5_000, "202612", 10, 7)).await;
    let report = env.scan().await;
    assert_eq!(report["files"][0]["outcome"], "duplicate", "{report}");
    assert_eq!(report["files"][0]["original_batch_id"], batch_id);

    // ---- 3. Business changes the rule: new version with a 5M threshold. ----
    let v1 = env.get("/api/rules/CC_CASHBACK/versions/1").await;
    let v2_decision: Value = serde_json::from_str(
        &v1["decision"]
            .to_string()
            .replace(">= 10000000", ">= 5000000"),
    )
    .unwrap();
    let (status, rule) = env
        .post(
            "/api/rules/CC_CASHBACK/versions",
            json!({ "decision": v2_decision, "change_note": "Promo: threshold 5M", "activate": true }),
        )
        .await;
    assert_eq!(status, 201, "{rule}");
    assert_eq!(rule["active_version"], 2);

    // An invalid decision is refused and nothing changes.
    let (status, _) = env
        .post(
            "/api/rules/CC_CASHBACK/versions",
            json!({ "decision": { "nodes": [], "edges": [] } }),
        )
        .await;
    assert_eq!(status, 400);
    assert_eq!(env.get("/api/rules/CC_CASHBACK").await["latest_version"], 2);

    // November file: mortgage rule must not fire, cashback uses v2.
    let november = env.deliver(&spec(3_000, "202611", 0, 11)).await;
    let report = env.scan().await;
    assert_eq!(report["files"][0]["outcome"], "completed", "{report}");
    let nov_id = report["files"][0]["batch_id"].as_str().unwrap();
    let nov = env.get(&format!("/api/batches/{nov_id}")).await;
    assert!(
        nov["rule_versions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["code"] == "CC_CASHBACK" && r["version"] == 2)
    );
    let granted = nov["benefits_granted"].as_u64().unwrap();
    assert_eq!(november.mortgage_eligible, 0);
    assert!(
        granted > november.cashback_eligible,
        "lower threshold must grant more ({granted} vs {})",
        november.cashback_eligible
    );

    // ---- 4. A bad file fails as a whole; nothing goes to Core Banking. ----
    env.deliver(&spec(500, "202610", 50, 3)).await; // 10% invalid rows
    let report = env.scan().await;
    assert_eq!(report["files"][0]["outcome"], "failed", "{report}");
    let failed_id = report["files"][0]["batch_id"].as_str().unwrap();
    let failed = env.get(&format!("/api/batches/{failed_id}")).await;
    assert_eq!(failed["status"], "FAILED");
    assert!(failed["error"].as_str().unwrap().contains("above the"));
    let sftp = env.sftp().await;
    assert!(
        !sftp
            .exists(&format!(
                "{}/customer_benefits_202610.csv",
                env.config.sftp.outbound_dir
            ))
            .await
            .unwrap()
    );
    sftp.close().await;

    // ---- 4b. The API only queues scans; the worker runs them. ----
    let (status, queued) = env.post("/api/batches/scan", json!({})).await;
    assert_eq!(status, 202, "{queued}");
    let request_id = queued["request_id"].as_str().unwrap().to_string();
    let mut request = Value::Null;
    for _ in 0..100 {
        request = env
            .get(&format!("/api/batches/scan-requests/{request_id}"))
            .await;
        if request["status"] == "DONE" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(request["status"], "DONE", "{request}");
    assert_eq!(request["requested_by"], "e2e-test");
    assert!(
        request["worker_id"]
            .as_str()
            .unwrap()
            .starts_with("worker-a")
    );
    assert!(request["report"]["files"].is_array());

    // ---- 4c. A worker died mid-batch: its claim blocks others until the lease
    // runs out, then the file is taken over and processed exactly once. ----
    let (september, sept_sha) = env.deliver_with_sha(&spec(400, "202609", 0, 5)).await;
    let dead_batch = uuid::Uuid::now_v7().to_string();
    sqlx::query(
        "INSERT INTO inbound_files (file_sha256, file_name, status, batch_id, updated_at)
         VALUES (?, 'customer_events_202609.csv', 'PROCESSING', ?, NOW(6))",
    )
    .bind(&sept_sha)
    .bind(&dead_batch)
    .execute(&env.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO batches (id, file_name, file_sha256, period, status, rule_versions, started_at)
         VALUES (?, 'customer_events_202609.csv', ?, '2026-09', 'PROCESSING', '[]', NOW(6))",
    )
    .bind(&dead_batch)
    .bind(&sept_sha)
    .execute(&env.pool)
    .await
    .unwrap();
    // Fresh claim: someone else is on it, hands off.
    let report = env.scan().await;
    assert_eq!(report["files"][0]["outcome"], "in_progress", "{report}");
    assert_eq!(report["files"][0]["batch_id"], dead_batch.as_str());
    // The owner stopped renewing (it died): age the claim past the lease.
    sqlx::query("UPDATE inbound_files SET updated_at = ? WHERE file_sha256 = ?")
        .bind(chrono::Utc::now() - chrono::Duration::hours(1))
        .bind(&sept_sha)
        .execute(&env.pool)
        .await
        .unwrap();
    let report = env.scan().await;
    assert_eq!(report["files"][0]["outcome"], "completed", "{report}");
    // (Benefit counts differ from the generator now: CC_CASHBACK v2 is active.)
    let sept_id = report["files"][0]["batch_id"].as_str().unwrap();
    let sept = env.get(&format!("/api/batches/{sept_id}")).await;
    assert_eq!(sept["rows_read"], september.rows);
    let dead = env.get(&format!("/api/batches/{dead_batch}")).await;
    assert_eq!(dead["status"], "FAILED");
    assert!(
        dead["error"].as_str().unwrap().contains("abandoned"),
        "{dead}"
    );

    // ---- 4d. Two scheduled workers, one file: processed exactly once. ----
    env.start_worker("worker-b", Some(Duration::from_millis(300)));
    env.start_worker("worker-c", Some(Duration::from_millis(300)));
    let (august, aug_sha) = env.deliver_with_sha(&spec(2_000, "202608", 0, 9)).await;
    let mut done = false;
    for _ in 0..200 {
        let (status,): (String,) =
            sqlx::query_as("SELECT status FROM inbound_files WHERE file_sha256 = ?")
                .bind(&aug_sha)
                .fetch_optional(&env.pool)
                .await
                .unwrap()
                .unwrap_or(("NONE".into(),));
        if status == "COMPLETED" {
            done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(done, "scheduled workers did not process the August file");
    tokio::time::sleep(Duration::from_secs(1)).await; // a few more scheduled scans
    let (batches_for_file, rows): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), CAST(COALESCE(SUM(rows_read), 0) AS SIGNED) FROM batches WHERE file_sha256 = ?",
    )
    .bind(&aug_sha)
    .fetch_one(&env.pool)
    .await
    .unwrap();
    assert_eq!(
        batches_for_file, 1,
        "the file must produce exactly one batch"
    );
    assert_eq!(rows as u64, august.rows);
    let _ = env.shutdown.send(true);

    // ---- 5. Customer history and audit trail. ----
    let some_customer = {
        let out = env.get(&format!("/api/batches/{batch_id}")).await;
        assert_eq!(out["status"], "COMPLETED");
        // first customer in the outbound file of batch 1
        let sftp = env.sftp().await;
        let content = sftp
            .read_small(&format!(
                "{}/customer_benefits_202612.csv",
                env.config.sftp.outbound_dir
            ))
            .await
            .unwrap();
        sftp.close().await;
        let text = String::from_utf8(content).unwrap();
        text.lines()
            .nth(1)
            .unwrap()
            .split(',')
            .nth(2)
            .unwrap()
            .to_string()
    };
    let history = env
        .get(&format!("/api/customers/{some_customer}/benefits"))
        .await;
    assert!(!history.as_array().unwrap().is_empty());

    let actions: Vec<String> = env
        .get("/api/audit?limit=1000")
        .await
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["action"].as_str().unwrap().to_string())
        .collect();
    for expected_action in [
        "RULE_CREATED",
        "BATCH_STARTED",
        "BATCH_COMPLETED",
        "BATCH_DUPLICATE_SKIPPED",
        "RULE_VERSION_CREATED",
        "BATCH_FAILED",
        "SCAN_REQUESTED",
        "BATCH_ABANDONED",
    ] {
        assert!(
            actions.iter().any(|a| a == expected_action),
            "missing {expected_action} in {actions:?}"
        );
    }
    let verify = env.get("/api/audit/verify").await;
    assert_eq!(verify["valid"], true, "{verify}");

    // ---- 6. Audit export: a fake Loki receives every event with auth. ----
    let received: Captured = Arc::default();
    let fake_loki = Router::new()
        .route(
            "/loki/api/v1/push",
            post(
                |State(store): State<Captured>,
                 headers: HeaderMap,
                 body: axum::Json<Value>| async move {
                    let auth = headers
                        .get("authorization")
                        .map(|v| v.to_str().unwrap().to_string())
                        .unwrap_or_default();
                    store.lock().unwrap().push((auth, body.0));
                    axum::http::StatusCode::NO_CONTENT
                },
            ),
        )
        .with_state(received.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let loki_addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, fake_loki).await.unwrap() });

    let client = LokiClient::new(LokiConfig {
        url: format!("http://{loki_addr}"),
        user: "123456".into(),
        token: "test-token".into(),
        env_label: "e2e".into(),
    })
    .unwrap();
    let pool = db::connect_lazy(&env.config.database);
    assert_eq!(env.get("/api/audit/export").await["enabled"], false);
    audit_export::register(&pool, Some(&client)).await.unwrap();
    let export = env.get("/api/audit/export").await;
    assert_eq!(export["enabled"], true, "{export}");
    // Only one worker may export at a time: the lease.
    assert!(
        audit_export::acquire_lease(&pool, "exporter-1")
            .await
            .unwrap()
    );
    assert!(
        audit_export::acquire_lease(&pool, "exporter-1")
            .await
            .unwrap()
    ); // renew
    assert!(
        !audit_export::acquire_lease(&pool, "exporter-2")
            .await
            .unwrap()
    );
    let sent = audit_export::export_once(&pool, &client).await.unwrap();
    assert_eq!(sent, actions.len());
    // Second run sends nothing new (cursor persisted).
    assert_eq!(audit_export::export_once(&pool, &client).await.unwrap(), 0);

    let pushes = received.lock().unwrap().clone();
    assert!(pushes.iter().all(|(auth, _)| auth.starts_with("Basic ")));
    let lines: usize = pushes
        .iter()
        .flat_map(|(_, body)| body["streams"].as_array().unwrap().clone())
        .map(|s| s["values"].as_array().unwrap().len())
        .sum();
    assert_eq!(lines, actions.len());

    tokio::time::sleep(Duration::from_millis(50)).await;
    eprintln!(
        "e2e ok: {} rows, {} customers, {} benefits, {} audit events",
        expected.rows,
        expected.customers,
        expected.benefits_total,
        actions.len()
    );
}
