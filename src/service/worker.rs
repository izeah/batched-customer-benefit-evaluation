//! The worker loop: everything that runs on its own, without a request.
//!
//! ```text
//!            every POLL_INTERVAL_SECS        every SCAN_REQUEST_POLL_MS
//!              (the monthly "cron")           (manual scans via the API)
//!                       \                         /
//!                        v                       v
//!                     one scan of the SFTP inbound folder
//!                     (BatchService::scan, one at a time)
//! ```
//!
//! Requests that are waiting when a scheduled scan starts are answered by that
//! same scan. On shutdown the worker stops taking new work and lets the scan
//! in progress finish (the container gets a grace period for that).

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::MySqlPool;
use tokio::{
    sync::{Mutex, watch},
    time::{Instant, MissedTickBehavior},
};

use super::batch::{BatchService, FileOutcome, ScanError, ScanReport};
use crate::infra::scan_request_store;

#[derive(Debug, Clone)]
pub struct WorkerSettings {
    /// Name stored on the scan requests this worker answers (container hostname).
    pub worker_id: String,
    pub scheduler_enabled: bool,
    pub poll_interval: Duration,
    pub request_poll: Duration,
}

/// What `/status` on the worker shows.
#[derive(Debug, Clone, Default, Serialize)]
pub struct WorkerStatus {
    pub worker_id: String,
    pub started_at: Option<DateTime<Utc>>,
    pub scheduler_enabled: bool,
    pub poll_interval_secs: u64,
    pub scanning: bool,
    pub scans: u64,
    pub last_scan_at: Option<DateTime<Utc>>,
    pub last_trigger: Option<Trigger>,
    pub last_files: usize,
    pub last_error: Option<String>,
}

pub type SharedWorkerStatus = Arc<Mutex<WorkerStatus>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Trigger {
    /// The fixed interval came round.
    Schedule,
    /// Someone asked through `POST /api/batches/scan`.
    Request,
}

/// Run until `shutdown` turns true. Returns after the current scan finishes.
pub async fn run(
    pool: MySqlPool,
    batches: BatchService,
    settings: WorkerSettings,
    status: SharedWorkerStatus,
    mut shutdown: watch::Receiver<bool>,
) {
    {
        let mut s = status.lock().await;
        s.worker_id = settings.worker_id.clone();
        s.started_at = Some(Utc::now());
        s.scheduler_enabled = settings.scheduler_enabled;
        s.poll_interval_secs = settings.poll_interval.as_secs();
    }
    // A previous run of this worker may have been killed mid-scan.
    match scan_request_store::fail_orphaned(
        &pool,
        &settings.worker_id,
        Utc::now() - chrono::Duration::hours(6),
    )
    .await
    {
        Ok(0) => {}
        Ok(n) => tracing::warn!(
            requests = n,
            "closed scan requests left by a stopped worker"
        ),
        Err(e) => tracing::warn!(error = %e, "could not check for orphaned scan requests"),
    }

    tracing::info!(
        worker_id = %settings.worker_id,
        scheduler_enabled = settings.scheduler_enabled,
        poll_interval = ?settings.poll_interval,
        request_poll = ?settings.request_poll,
        "worker started"
    );

    // First scheduled scan right away: files that arrived while no worker was
    // running are picked up on start.
    let mut schedule = tokio::time::interval(settings.poll_interval);
    schedule.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut requests = tokio::time::interval(settings.request_poll);
    requests.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        let trigger = tokio::select! {
            _ = shutdown.changed() => break,
            _ = schedule.tick(), if settings.scheduler_enabled => Trigger::Schedule,
            _ = requests.tick() => Trigger::Request,
        };

        // Every waiting request rides along with this scan.
        let claimed = match scan_request_store::claim_pending(&pool, &settings.worker_id).await {
            Ok(ids) => ids,
            Err(e) => {
                tracing::warn!(error = %e, "could not read scan requests");
                Vec::new()
            }
        };
        if trigger == Trigger::Request && claimed.is_empty() {
            continue;
        }

        run_scan(&pool, &batches, trigger, &claimed, &status).await;
        if *shutdown.borrow() {
            break;
        }
    }
    tracing::info!("worker stopped");
}

async fn run_scan(
    pool: &MySqlPool,
    batches: &BatchService,
    trigger: Trigger,
    requests: &[String],
    status: &SharedWorkerStatus,
) {
    status.lock().await.scanning = true;
    let started = Instant::now();
    let result = batches.scan().await;
    let took_ms = started.elapsed().as_millis() as u64;

    let (files, error) = match &result {
        Ok(report) => {
            log_report(trigger, requests.len(), report, took_ms);
            (report.files.len(), None)
        }
        Err(e) => {
            tracing::warn!(?trigger, error = %format!("{e:#}"), "scan failed");
            (0, Some(format!("{e:#}")))
        }
    };

    if !requests.is_empty() {
        let outcome = match &result {
            Ok(report) => Ok(serde_json::to_value(report).unwrap_or(Value::Null)),
            Err(ScanError::Busy) => Err("a scan was already running in this worker".to_string()),
            Err(ScanError::Failed(e)) => Err(format!("{e:#}")),
        };
        let outcome = match &outcome {
            Ok(v) => Ok(v),
            Err(e) => Err(e.as_str()),
        };
        if let Err(e) = scan_request_store::finish(pool, requests, outcome).await {
            tracing::warn!(error = %e, "could not record scan request result");
        }
    }

    let mut s = status.lock().await;
    s.scanning = false;
    s.scans += 1;
    s.last_scan_at = Some(Utc::now());
    s.last_trigger = Some(trigger);
    s.last_files = files;
    s.last_error = error;
}

fn log_report(trigger: Trigger, requests: usize, report: &ScanReport, took_ms: u64) {
    let count = |f: fn(&FileOutcome) -> bool| report.files.iter().filter(|o| f(o)).count();
    let completed = count(|o| matches!(o, FileOutcome::Completed { .. }));
    let duplicate = count(|o| matches!(o, FileOutcome::Duplicate { .. }));
    let failed = count(|o| matches!(o, FileOutcome::Failed { .. }));
    let other = report.files.len() - completed - duplicate - failed;
    // One line per scan, also when there is nothing to do, so the logs show
    // the schedule is alive.
    tracing::info!(
        ?trigger,
        requests,
        files = report.files.len(),
        completed,
        duplicate,
        failed,
        waiting_or_in_progress = other,
        took_ms,
        "scan finished"
    );
}
