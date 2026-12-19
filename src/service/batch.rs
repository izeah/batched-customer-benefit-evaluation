//! The monthly batch pipeline.
//!
//! ```text
//! SFTP /inbound/customer_events_202612.csv (+ .done marker)
//!   1. download to local disk, SHA-256 on the fly, verify against the marker
//!   2. claim the file by hash (idempotency: same content is never processed twice)
//!   3. load + compile the active rule versions (snapshot recorded on the batch)
//!   4. stream-parse CSV, validate rows, aggregate per customer
//!   5. evaluate customers in parallel with Zen Engine
//!   6. store granted benefits, write the outbound CSV
//!   7. upload to SFTP /outbound atomically (.part -> rename) + .done marker
//!   8. mark batch COMPLETED + audit event in one transaction
//!   9. archive the inbound file
//! ```
//!
//! Any failure marks the batch FAILED (with the reason), removes partial
//! benefit rows and writes a BATCH_FAILED audit event. Nothing is sent to Core
//! Banking for a failed batch: it is all or nothing.
//!
//! This runs in the worker process only (`benefit-evaluator worker`). The claim
//! in step 2 is a lease that the worker renews while it works, so several
//! workers can run side by side and a worker that dies mid-batch does not
//! leave the file stuck: see [`batch_store::claim_file`].

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, anyhow};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::MySqlPool;

use crate::{
    config::{BatchConfig, SftpConfig},
    domain::{
        audit::NewAuditEvent,
        customer::{Aggregator, CustomerAggregate, CustomerEvent, INBOUND_HEADER, RowError},
        evaluation::{BenefitGrant, RuleSet, RuleSource},
        period::Period,
    },
    infra::{
        audit_store,
        batch_store::{self, Claim, Completion, Rejection},
        rule_store,
        sftp::SftpClient,
    },
};

const ACTOR: &str = "system:batch";
/// Rejected rows stored for operators to inspect (all are counted).
const MAX_STORED_REJECTIONS: usize = 1000;

#[derive(Clone)]
pub struct BatchService {
    pool: MySqlPool,
    sftp: Arc<SftpConfig>,
    cfg: Arc<BatchConfig>,
    /// One scan at a time per worker process (scheduled and requested scans
    /// share it). Across processes the file claims in the database decide.
    scan_lock: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum FileOutcome {
    Completed {
        file: String,
        batch_id: String,
        benefits_granted: u64,
    },
    Duplicate {
        file: String,
        original_batch_id: String,
    },
    InProgress {
        file: String,
        batch_id: String,
    },
    Failed {
        file: String,
        batch_id: Option<String>,
        error: String,
    },
    Waiting {
        file: String,
        reason: String,
    },
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ScanReport {
    pub files: Vec<FileOutcome>,
}

#[derive(Debug, thiserror::Error)]
pub enum ScanError {
    #[error("a scan is already running")]
    Busy,
    #[error(transparent)]
    Failed(#[from] anyhow::Error),
}

/// Phase durations in milliseconds, stored on the batch for performance review.
#[derive(Debug, Default, Clone, Serialize)]
struct Timings {
    download_ms: u128,
    parse_aggregate_ms: u128,
    evaluate_ms: u128,
    persist_benefits_ms: u128,
    write_output_ms: u128,
    upload_ms: u128,
    total_ms: u128,
}

struct Summary {
    rows_read: u64,
    rows_rejected: u64,
    customers: u64,
    benefits: u64,
    output_file: String,
    output_sha256: String,
}

/// A failure with whatever counts were known at that point.
struct Failure {
    rows_read: u64,
    rows_rejected: u64,
    error: anyhow::Error,
}

impl<E: Into<anyhow::Error>> From<E> for Failure {
    fn from(e: E) -> Self {
        Self {
            rows_read: 0,
            rows_rejected: 0,
            error: e.into(),
        }
    }
}

impl BatchService {
    pub fn new(pool: MySqlPool, sftp: SftpConfig, cfg: BatchConfig) -> Self {
        Self {
            pool,
            sftp: Arc::new(sftp),
            cfg: Arc::new(cfg),
            scan_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub fn is_scanning(&self) -> bool {
        self.scan_lock.try_lock().is_err()
    }

    /// Process every complete file in the inbound folder, oldest name first.
    pub async fn scan(&self) -> Result<ScanReport, ScanError> {
        let _guard = self.scan_lock.try_lock().map_err(|_| ScanError::Busy)?;
        let sftp = SftpClient::connect(&self.sftp).await?;
        let result = self.scan_with(&sftp).await;
        sftp.close().await;
        Ok(result?)
    }

    async fn scan_with(&self, sftp: &SftpClient) -> anyhow::Result<ScanReport> {
        for dir in [
            &self.sftp.inbound_dir,
            &self.sftp.outbound_dir,
            &self.sftp.archive_dir,
        ] {
            sftp.ensure_dir(dir).await?;
        }
        tokio::fs::create_dir_all(&self.cfg.work_dir)
            .await
            .with_context(|| format!("create work dir {}", self.cfg.work_dir))?;

        let listing = sftp.list(&self.sftp.inbound_dir).await?;
        let names: Vec<&str> = listing.iter().map(|f| f.name.as_str()).collect();
        let mut report = ScanReport::default();
        for file in listing.iter().filter(|f| f.name.ends_with(".csv")) {
            let marker = format!("{}.done", file.name);
            if !names.contains(&marker.as_str()) {
                // The sender is still uploading (or forgot the marker).
                report.files.push(FileOutcome::Waiting {
                    file: file.name.clone(),
                    reason: "no .done marker yet".into(),
                });
                continue;
            }
            let outcome = self.process_file(sftp, &file.name).await;
            tracing::info!(outcome = ?outcome, "inbound file handled");
            report.files.push(outcome);
        }
        Ok(report)
    }

    async fn process_file(&self, sftp: &SftpClient, name: &str) -> FileOutcome {
        match self.try_process_file(sftp, name).await {
            Ok(outcome) => outcome,
            Err(e) => {
                tracing::error!(file = name, error = ?e, "file could not be processed");
                FileOutcome::Failed {
                    file: name.to_string(),
                    batch_id: None,
                    error: format!("{e:#}"),
                }
            }
        }
    }

    async fn try_process_file(&self, sftp: &SftpClient, name: &str) -> anyhow::Result<FileOutcome> {
        let started = Instant::now();
        let remote = format!("{}/{name}", self.sftp.inbound_dir);
        let marker = format!("{remote}.done");
        let period = match Period::from_file_name(name) {
            Ok(p) => p,
            Err(e) => {
                self.archive(sftp, name, "rejected").await?;
                audit_store::append_now(
                    &self.pool,
                    NewAuditEvent::new(ACTOR, "INBOUND_FILE_REJECTED", "file", name)
                        .details(json!({ "reason": e.to_string() })),
                )
                .await?;
                return Ok(FileOutcome::Failed {
                    file: name.into(),
                    batch_id: None,
                    error: e.to_string(),
                });
            }
        };

        // 1. Download + hash.
        let batch_id = uuid::Uuid::now_v7().to_string();
        let local = PathBuf::from(&self.cfg.work_dir).join(format!("{batch_id}-{name}"));
        let (bytes, sha256) = sftp.download(&remote, &local).await?;
        let download_ms = started.elapsed().as_millis();

        // The sender may put the file's SHA-256 in the marker; if so, check it.
        let marker_text = String::from_utf8_lossy(&sftp.read_small(&marker).await?)
            .trim()
            .to_lowercase();
        if marker_text.len() == 64 && marker_text != sha256 {
            remove_local(&local).await;
            return Ok(FileOutcome::Waiting {
                file: name.into(),
                reason: format!(
                    "checksum in marker ({marker_text}) does not match file ({sha256}); upload may be incomplete"
                ),
            });
        }

        // 2. Claim (idempotency + one worker per file).
        match batch_store::claim_file(&self.pool, &sha256, name, &batch_id, self.lease()).await? {
            Claim::Claimed { replaced: None } => {}
            Claim::Claimed {
                replaced: Some(abandoned),
            } => self.mark_abandoned(&abandoned, name, &sha256).await?,
            Claim::AlreadyCompleted { batch_id: original } => {
                remove_local(&local).await;
                self.archive(sftp, name, "duplicate").await?;
                audit_store::append_now(
                    &self.pool,
                    NewAuditEvent::new(ACTOR, "BATCH_DUPLICATE_SKIPPED", "file", name)
                        .batch(&original)
                        .details(json!({ "file_sha256": sha256, "original_batch_id": original })),
                )
                .await?;
                return Ok(FileOutcome::Duplicate {
                    file: name.into(),
                    original_batch_id: original,
                });
            }
            Claim::InProgress { batch_id: other } => {
                remove_local(&local).await;
                return Ok(FileOutcome::InProgress {
                    file: name.into(),
                    batch_id: other,
                });
            }
        }

        batch_store::insert_batch(&self.pool, &batch_id, name, &sha256, period).await?;
        audit_store::append_now(
            &self.pool,
            NewAuditEvent::new(ACTOR, "BATCH_STARTED", "batch", &batch_id)
                .batch(&batch_id)
                .details(json!({ "file": name, "file_sha256": sha256, "bytes": bytes, "period": period.to_string() })),
        )
        .await?;

        let mut timings = Timings {
            download_ms,
            ..Default::default()
        };
        // Keep the lease alive while we work.
        let lost = Arc::new(AtomicBool::new(false));
        let heartbeat = tokio::spawn(heartbeat(
            self.pool.clone(),
            sha256.clone(),
            batch_id.clone(),
            self.lease() / 4,
            lost.clone(),
        ));
        let fence = Fence {
            pool: &self.pool,
            sha256: &sha256,
            batch_id: &batch_id,
            lost: &lost,
        };
        let result = self
            .run_pipeline(sftp, &fence, name, &local, period, &mut timings)
            .await;
        heartbeat.abort();
        timings.total_ms = started.elapsed().as_millis();
        remove_local(&local).await;

        match result {
            Ok(summary) => {
                let timings_json = serde_json::to_string(&timings)?;
                let mut tx = self.pool.begin().await?;
                batch_store::complete(
                    &mut tx,
                    &batch_id,
                    &Completion {
                        rows_read: summary.rows_read,
                        rows_rejected: summary.rows_rejected,
                        customers_evaluated: summary.customers,
                        benefits_granted: summary.benefits,
                        output_file: &summary.output_file,
                        output_sha256: &summary.output_sha256,
                        timings: &timings_json,
                    },
                )
                .await?;
                if !batch_store::finish_claim(
                    &mut tx,
                    &sha256,
                    &batch_id,
                    batch_store::STATUS_COMPLETED,
                )
                .await?
                {
                    // Lost the lease after the upload. Nothing is committed;
                    // the new owner processes the file again.
                    tx.rollback().await?;
                    tracing::error!(batch_id, file = name, "claim lost before commit");
                    return Ok(FileOutcome::Failed {
                        file: name.into(),
                        batch_id: Some(batch_id),
                        error: "claim on the file was lost to another worker before commit".into(),
                    });
                }
                audit_store::append(
                    &mut tx,
                    NewAuditEvent::new(ACTOR, "BATCH_COMPLETED", "batch", &batch_id)
                        .batch(&batch_id)
                        .details(json!({
                            "file": name,
                            "rows_read": summary.rows_read,
                            "rows_rejected": summary.rows_rejected,
                            "customers_evaluated": summary.customers,
                            "benefits_granted": summary.benefits,
                            "output_file": summary.output_file,
                            "output_sha256": summary.output_sha256,
                            "timings_ms": serde_json::to_value(&timings)?,
                        })),
                )
                .await?;
                tx.commit().await?;
                // The batch is done and recorded; failing to archive only means
                // the file is seen again next scan and skipped as a duplicate.
                if let Err(e) = self.archive(sftp, name, "").await {
                    tracing::warn!(file = name, error = %format!("{e:#}"), "could not archive inbound file");
                }
                tracing::info!(
                    batch_id,
                    file = name,
                    rows = summary.rows_read,
                    customers = summary.customers,
                    benefits = summary.benefits,
                    ?timings,
                    "batch completed"
                );
                Ok(FileOutcome::Completed {
                    file: name.into(),
                    batch_id,
                    benefits_granted: summary.benefits,
                })
            }
            Err(failure) => {
                let error = format!("{:#}", failure.error);
                tracing::error!(batch_id, file = name, %error, "batch failed");
                batch_store::delete_benefits(&self.pool, &batch_id).await?;
                let mut tx = self.pool.begin().await?;
                batch_store::fail(
                    &mut tx,
                    &batch_id,
                    failure.rows_read,
                    failure.rows_rejected,
                    &error,
                )
                .await?;
                let still_owner = batch_store::finish_claim(
                    &mut tx,
                    &sha256,
                    &batch_id,
                    batch_store::STATUS_FAILED,
                )
                .await?;
                audit_store::append(
                    &mut tx,
                    NewAuditEvent::new(ACTOR, "BATCH_FAILED", "batch", &batch_id)
                        .batch(&batch_id)
                        .details(json!({
                            "file": name,
                            "error": error,
                            "rows_read": failure.rows_read,
                            "rows_rejected": failure.rows_rejected,
                        })),
                )
                .await?;
                tx.commit().await?;
                if !still_owner {
                    // Another worker owns the file now; leave it where it is.
                    return Ok(FileOutcome::Failed {
                        file: name.into(),
                        batch_id: Some(batch_id),
                        error,
                    });
                }
                // Move it out of the way so it is not retried every poll;
                // re-uploading the file retries it.
                if let Err(e) = self
                    .archive(sftp, name, &format!("{batch_id}.failed"))
                    .await
                {
                    tracing::warn!(file = name, error = %format!("{e:#}"), "could not archive failed file");
                }
                Ok(FileOutcome::Failed {
                    file: name.into(),
                    batch_id: Some(batch_id),
                    error,
                })
            }
        }
    }

    async fn run_pipeline(
        &self,
        sftp: &SftpClient,
        fence: &Fence<'_>,
        name: &str,
        local: &Path,
        period: Period,
        timings: &mut Timings,
    ) -> Result<Summary, Failure> {
        let batch_id = fence.batch_id;
        // 3. Rules snapshot.
        let active = rule_store::active(&self.pool).await?;
        let rules = RuleSet::compile(active.iter().map(|r| RuleSource {
            rule_id: r.rule_id,
            code: &r.code,
            version: r.version,
            decision_json: &r.decision_json,
        }))
        .context("an active rule failed to compile")?;
        let versions: Vec<Value> = rules
            .versions()
            .into_iter()
            .map(|(id, code, version)| json!({ "rule_id": id, "code": code, "version": version }))
            .collect();
        batch_store::set_rule_versions(&self.pool, batch_id, &Value::Array(versions).to_string())
            .await?;
        if rules.is_empty() {
            tracing::warn!(batch_id, "no active rules: batch will grant no benefits");
        }

        // 4. Parse + aggregate (CPU + local disk, off the async runtime).
        let t = Instant::now();
        let path = local.to_path_buf();
        let parsed = tokio::task::spawn_blocking(move || parse_and_aggregate(&path, period))
            .await
            .map_err(|e| anyhow!("parser task panicked: {e}"))??;
        timings.parse_aggregate_ms = t.elapsed().as_millis();
        let (rows_read, rows_rejected) = (parsed.rows_read, parsed.rows_rejected);
        let fail = |error: anyhow::Error| Failure {
            rows_read,
            rows_rejected,
            error,
        };

        if !parsed.rejections.is_empty() {
            batch_store::insert_rejections(&self.pool, batch_id, &parsed.rejections)
                .await
                .map_err(|e| fail(e.into()))?;
        }
        if rows_read == 0 {
            return Err(fail(anyhow!("file has no data rows")));
        }
        let ratio = rows_rejected as f64 / rows_read as f64;
        if ratio > self.cfg.max_reject_ratio {
            return Err(fail(anyhow!(
                "{rows_rejected} of {rows_read} rows invalid ({:.2}%), above the {:.2}% limit; see /api/batches/{batch_id}/rejections",
                ratio * 100.0,
                self.cfg.max_reject_ratio * 100.0
            )));
        }

        // 5. Evaluate in parallel.
        let t = Instant::now();
        let customers = parsed.aggregates.len() as u64;
        let workers = self.cfg.eval_workers;
        let aggregates = parsed.aggregates;
        let grants =
            tokio::task::spawn_blocking(move || rules.evaluate_all(&aggregates, period, workers))
                .await
                .map_err(|e| fail(anyhow!("evaluation task panicked: {e}")))?
                .map_err(|e| fail(e.into()))?;
        timings.evaluate_ms = t.elapsed().as_millis();

        // 6a. Persist benefits.
        let benefits = grants.len() as u64;
        let t = Instant::now();
        batch_store::insert_benefits(
            &self.pool,
            batch_id,
            period,
            &grants,
            self.cfg.insert_chunk_size,
        )
        .await
        .map_err(|e| fail(e.into()))?;
        timings.persist_benefits_ms = t.elapsed().as_millis();

        // 6b. Write the outbound CSV locally.
        let t = Instant::now();
        let output_name = output_file_name(name, period);
        let output_local =
            PathBuf::from(&self.cfg.work_dir).join(format!("{batch_id}-{output_name}"));
        let out_path = output_local.clone();
        let batch = batch_id.to_string();
        let output_sha256 =
            tokio::task::spawn_blocking(move || write_output(&out_path, &batch, period, &grants))
                .await
                .map_err(|e| fail(anyhow!("writer task panicked: {e}")))?
                .map_err(fail)?;
        timings.write_output_ms = t.elapsed().as_millis();

        // 7. Upload atomically, then the marker (with checksum) last. First make
        // sure the file is still ours: a worker whose lease ran out must not
        // send anything to Core Banking.
        if let Err(e) = fence.check().await {
            remove_local(&output_local).await;
            return Err(fail(e));
        }
        let t = Instant::now();
        let remote_out = format!("{}/{output_name}", self.sftp.outbound_dir);
        let upload = async {
            sftp.upload(&output_local, &remote_out).await?;
            sftp.write_small(&format!("{remote_out}.done"), output_sha256.as_bytes())
                .await
        }
        .await;
        remove_local(&output_local).await;
        upload.map_err(fail)?;
        timings.upload_ms = t.elapsed().as_millis();

        Ok(Summary {
            rows_read,
            rows_rejected,
            customers,
            benefits,
            output_file: output_name,
            output_sha256,
        })
    }

    fn lease(&self) -> Duration {
        Duration::from_secs(self.cfg.claim_lease_secs.max(4))
    }

    /// A worker stopped while processing this file (its lease expired and we
    /// took the file over). Close its batch as FAILED and remove its partial
    /// benefits, so only our run can complete.
    async fn mark_abandoned(&self, batch_id: &str, name: &str, sha256: &str) -> anyhow::Result<()> {
        tracing::warn!(
            batch_id,
            file = name,
            "taking over a file from a stopped worker"
        );
        batch_store::delete_benefits(&self.pool, batch_id).await?;
        let mut tx = self.pool.begin().await?;
        let reason = format!(
            "abandoned: the worker stopped mid-run and its claim expired after {}s; file taken over by another run",
            self.lease().as_secs()
        );
        batch_store::abandon(&mut tx, batch_id, &reason).await?;
        audit_store::append(
            &mut tx,
            NewAuditEvent::new(ACTOR, "BATCH_ABANDONED", "batch", batch_id)
                .batch(batch_id)
                .details(json!({ "file": name, "file_sha256": sha256, "reason": reason })),
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Move a processed inbound file and its marker to the archive folder.
    async fn archive(&self, sftp: &SftpClient, name: &str, suffix: &str) -> anyhow::Result<()> {
        let from = format!("{}/{name}", self.sftp.inbound_dir);
        let target_name = if suffix.is_empty() {
            name.to_string()
        } else {
            format!("{name}.{suffix}")
        };
        let to = format!("{}/{target_name}", self.sftp.archive_dir);
        sftp.rename_replace(&from, &to).await?;
        let marker = format!("{from}.done");
        if sftp.exists(&marker).await? {
            sftp.rename_replace(&marker, &format!("{to}.done")).await?;
        }
        Ok(())
    }
}

/// Proof that this run still owns the file claim.
struct Fence<'a> {
    pool: &'a MySqlPool,
    sha256: &'a str,
    batch_id: &'a str,
    lost: &'a AtomicBool,
}

impl Fence<'_> {
    async fn check(&self) -> anyhow::Result<()> {
        if self.lost.load(Ordering::SeqCst)
            || !batch_store::renew_claim(self.pool, self.sha256, self.batch_id).await?
        {
            return Err(anyhow!(
                "claim on the file was lost to another worker (lease expired); nothing was sent"
            ));
        }
        Ok(())
    }
}

/// Renew the claim every `every` until aborted. A database hiccup is retried
/// on the next beat; losing the claim is remembered in `lost`.
async fn heartbeat(
    pool: MySqlPool,
    sha256: String,
    batch_id: String,
    every: Duration,
    lost: Arc<AtomicBool>,
) {
    let mut ticker = tokio::time::interval(every);
    ticker.tick().await; // the claim was just written
    loop {
        ticker.tick().await;
        match batch_store::renew_claim(&pool, &sha256, &batch_id).await {
            Ok(true) => tracing::debug!(batch_id, "claim renewed"),
            Ok(false) => {
                tracing::error!(batch_id, "claim lost to another worker");
                lost.store(true, Ordering::SeqCst);
                return;
            }
            Err(e) => tracing::warn!(batch_id, error = %e, "could not renew claim, will retry"),
        }
    }
}

struct Parsed {
    aggregates: Vec<CustomerAggregate>,
    rows_read: u64,
    rows_rejected: u64,
    rejections: Vec<Rejection>,
}

/// Single streaming pass over the CSV: validate each row, fold valid rows into
/// per-customer aggregates, keep a sample of rejected rows.
fn parse_and_aggregate(path: &Path, period: Period) -> anyhow::Result<Parsed> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true) // we report wrong column counts per row ourselves
        .buffer_capacity(1 << 20)
        .from_path(path)
        .with_context(|| format!("open {}", path.display()))?;

    let header: Vec<String> = reader
        .headers()?
        .iter()
        .map(|h| h.trim().to_lowercase())
        .collect();
    if header != INBOUND_HEADER {
        anyhow::bail!("unexpected header {header:?}, expected {INBOUND_HEADER:?}");
    }

    let mut aggregator = Aggregator::default();
    let mut record = csv::StringRecord::new();
    let mut rows_read = 0u64;
    let mut rows_rejected = 0u64;
    let mut rejections = Vec::new();

    loop {
        match reader.read_record(&mut record) {
            Ok(true) => {}
            Ok(false) => break,
            Err(e) => {
                // Malformed CSV (e.g. invalid UTF-8): count the row, keep going.
                rows_read += 1;
                rows_rejected += 1;
                if rejections.len() < MAX_STORED_REJECTIONS {
                    let line_no = e.position().map(|p| p.line()).unwrap_or(rows_read + 1);
                    rejections.push(Rejection {
                        line_no,
                        reason: e.to_string(),
                        raw_line: String::new(),
                    });
                }
                continue;
            }
        }
        rows_read += 1;
        // Fixed-size array of borrowed fields: no allocation per row.
        let parsed = if record.len() == INBOUND_HEADER.len() {
            let fields: [&str; 6] = std::array::from_fn(|i| &record[i]);
            CustomerEvent::parse(&fields, period)
        } else {
            Err(RowError::ColumnCount(record.len()))
        };
        match parsed {
            Ok(event) => aggregator.add(&event),
            Err(reason) => {
                rows_rejected += 1;
                if rejections.len() < MAX_STORED_REJECTIONS {
                    let line_no = record.position().map(|p| p.line()).unwrap_or(rows_read + 1);
                    let raw_line = record.iter().collect::<Vec<_>>().join(",");
                    rejections.push(Rejection {
                        line_no,
                        reason: reason.to_string(),
                        raw_line,
                    });
                }
            }
        }
    }

    Ok(Parsed {
        aggregates: aggregator.finish(),
        rows_read,
        rows_rejected,
        rejections,
    })
}

/// Outbound columns, in order.
pub const OUTBOUND_HEADER: [&str; 6] = [
    "batch_id",
    "period",
    "customer_id",
    "benefit_code",
    "rule_version",
    "payload",
];

/// Write the benefits file and return its SHA-256.
fn write_output(
    path: &Path,
    batch_id: &str,
    period: Period,
    grants: &[BenefitGrant],
) -> anyhow::Result<String> {
    let file = std::fs::File::create(path).with_context(|| format!("create {}", path.display()))?;
    let mut writer = csv::WriterBuilder::new()
        .buffer_capacity(1 << 20)
        .from_writer(HashingWriter::new(file));
    writer.write_record(OUTBOUND_HEADER)?;
    let period = period.to_string();
    for g in grants {
        writer.write_record([
            batch_id,
            &period,
            &g.customer_id,
            &g.rule_code,
            &g.rule_version.to_string(),
            &g.payload.to_string(),
        ])?;
    }
    let hashing = writer
        .into_inner()
        .map_err(|e| anyhow!("flush output: {e}"))?;
    Ok(hashing.finish())
}

/// `customer_events_202612.csv` -> `customer_benefits_202612.csv`.
pub fn output_file_name(input: &str, period: Period) -> String {
    if input.contains("customer_events") {
        input.replacen("customer_events", "customer_benefits", 1)
    } else {
        format!("customer_benefits_{}.csv", period.compact())
    }
}

async fn remove_local(path: &Path) {
    if let Err(e) = tokio::fs::remove_file(path).await {
        tracing::debug!(path = %path.display(), error = %e, "could not remove temp file");
    }
}

/// `io::Write` adapter that hashes everything written through it.
struct HashingWriter<W> {
    inner: W,
    hasher: sha2::Sha256,
}

impl<W: std::io::Write> HashingWriter<W> {
    fn new(inner: W) -> Self {
        use sha2::Digest;
        Self {
            inner,
            hasher: sha2::Sha256::new(),
        }
    }

    fn finish(mut self) -> String {
        use sha2::Digest;
        let _ = self.inner.flush();
        hex::encode(self.hasher.finalize())
    }
}

impl<W: std::io::Write> std::io::Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        use sha2::Digest;
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::evaluation::sha256_hex;
    use std::io::Write;

    #[test]
    fn output_name_follows_input() {
        let p = Period::parse("202612").unwrap();
        assert_eq!(
            output_file_name("customer_events_202612.csv", p),
            "customer_benefits_202612.csv"
        );
        assert_eq!(
            output_file_name("dump_202612.csv", p),
            "customer_benefits_202612.csv"
        );
    }

    #[test]
    fn parses_aggregates_and_counts_rejections() {
        let dir = std::env::temp_dir().join(format!("be-test-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("customer_events_202612.csv");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(
            f,
            "customer_id,event_id,event_date,product,event_type,amount"
        )
        .unwrap();
        writeln!(f, "C1,E1,2026-12-01,CREDIT_CARD,PURCHASE,6000000").unwrap();
        writeln!(f, "C1,E2,2026-12-02,CREDIT_CARD,PURCHASE,4000000").unwrap();
        writeln!(f, "C2,E3,2026-11-30,CREDIT_CARD,PURCHASE,1").unwrap(); // outside period
        writeln!(f, "C3,E4,2026-12-05,MORTGAGE,APPLICATION").unwrap(); // 5 columns
        drop(f);

        let parsed = parse_and_aggregate(&path, Period::parse("202612").unwrap()).unwrap();
        assert_eq!(parsed.rows_read, 4);
        assert_eq!(parsed.rows_rejected, 2);
        assert_eq!(parsed.aggregates.len(), 1);
        assert_eq!(parsed.rejections[0].line_no, 4);
        assert!(parsed.rejections[1].reason.contains("6 columns"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejects_wrong_header() {
        let dir = std::env::temp_dir().join(format!("be-test-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("x_202612.csv");
        std::fs::write(&path, "id,amount\n1,2\n").unwrap();
        let err = parse_and_aggregate(&path, Period::parse("202612").unwrap())
            .err()
            .unwrap();
        assert!(err.to_string().contains("unexpected header"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn output_hash_matches_file_bytes() {
        let dir = std::env::temp_dir().join(format!("be-test-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("out.csv");
        let grants = vec![BenefitGrant {
            customer_id: "C1".into(),
            rule_id: 1,
            rule_code: "CC_CASHBACK".into(),
            rule_version: 2,
            payload: json!({"cashbackAmount": "100000"}),
        }];
        let sha = write_output(&path, "b1", Period::parse("202612").unwrap(), &grants).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(sha, sha256_hex(&bytes));
        let text = String::from_utf8(bytes).unwrap();
        assert!(
            text.starts_with("batch_id,period,customer_id,benefit_code,rule_version,payload\n")
        );
        assert!(
            text.contains(
                "b1,2026-12,C1,CC_CASHBACK,2,\"{\"\"cashbackAmount\"\":\"\"100000\"\"}\""
            )
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}
