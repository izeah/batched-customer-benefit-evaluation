//! Manual scan requests: the hand-off between the API and the worker.
//!
//! The API never runs a batch itself. `POST /api/batches/scan` writes a
//! PENDING row; the worker picks it up within about a second, runs one scan
//! and writes the report back. The database is the queue, so the API does not
//! need to know where (or how many) workers run.

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{FromRow, MySqlPool};

pub const PENDING: &str = "PENDING";
pub const RUNNING: &str = "RUNNING";
pub const DONE: &str = "DONE";
pub const FAILED: &str = "FAILED";

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct ScanRequestRow {
    pub id: String,
    pub requested_by: String,
    pub status: String,
    pub worker_id: Option<String>,
    #[serde(skip)]
    pub report: Option<String>,
    pub error: Option<String>,
    pub requested_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

impl ScanRequestRow {
    pub fn is_finished(&self) -> bool {
        self.status == DONE || self.status == FAILED
    }
}

/// Ask for a scan. If one is already waiting, join it instead of queueing a
/// second one: one scan answers both. Returns the request id and whether an
/// existing request was reused.
pub async fn request(pool: &MySqlPool, requested_by: &str) -> Result<(String, bool), sqlx::Error> {
    let waiting: Option<(String,)> = sqlx::query_as(
        "SELECT id FROM scan_requests WHERE status = ? ORDER BY requested_at LIMIT 1",
    )
    .bind(PENDING)
    .fetch_optional(pool)
    .await?;
    if let Some((id,)) = waiting {
        return Ok((id, true));
    }
    let id = uuid::Uuid::now_v7().to_string();
    sqlx::query(
        "INSERT INTO scan_requests (id, requested_by, status, requested_at) VALUES (?, ?, ?, ?)",
    )
    .bind(&id)
    .bind(requested_by)
    .bind(PENDING)
    .bind(Utc::now())
    .execute(pool)
    .await?;
    Ok((id, false))
}

pub async fn find(pool: &MySqlPool, id: &str) -> Result<Option<ScanRequestRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, requested_by, status, worker_id, report, error, requested_at, started_at, finished_at
         FROM scan_requests WHERE id = ?",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
}

/// Worker side: take every PENDING request. A conditional UPDATE per row means
/// two workers never take the same request.
pub async fn claim_pending(pool: &MySqlPool, worker_id: &str) -> Result<Vec<String>, sqlx::Error> {
    let pending: Vec<(String,)> = sqlx::query_as(
        "SELECT id FROM scan_requests WHERE status = ? ORDER BY requested_at LIMIT 100",
    )
    .bind(PENDING)
    .fetch_all(pool)
    .await?;
    let mut claimed = Vec::with_capacity(pending.len());
    for (id,) in pending {
        let rows = sqlx::query(
            "UPDATE scan_requests SET status = ?, worker_id = ?, started_at = ?
             WHERE id = ? AND status = ?",
        )
        .bind(RUNNING)
        .bind(worker_id)
        .bind(Utc::now())
        .bind(&id)
        .bind(PENDING)
        .execute(pool)
        .await?
        .rows_affected();
        if rows == 1 {
            claimed.push(id);
        }
    }
    Ok(claimed)
}

/// Worker side: store the outcome of the scan on every request it answered.
pub async fn finish(
    pool: &MySqlPool,
    ids: &[String],
    outcome: Result<&serde_json::Value, &str>,
) -> Result<(), sqlx::Error> {
    let (status, report, error) = match outcome {
        Ok(report) => (DONE, Some(report.to_string()), None),
        Err(e) => (FAILED, None, Some(e.chars().take(2000).collect::<String>())),
    };
    for id in ids {
        sqlx::query(
            "UPDATE scan_requests SET status = ?, report = ?, error = ?, finished_at = ?
             WHERE id = ? AND status = ?",
        )
        .bind(status)
        .bind(&report)
        .bind(&error)
        .bind(Utc::now())
        .bind(id)
        .bind(RUNNING)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// Worker side, at startup: requests that a previous run of this worker took
/// but never finished (it was killed), or that have been RUNNING for longer
/// than any scan takes, are closed as FAILED so nobody waits on them forever.
/// The files themselves are safe: their claims expire and get picked up again.
pub async fn fail_orphaned(
    pool: &MySqlPool,
    worker_id: &str,
    started_before: DateTime<Utc>,
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "UPDATE scan_requests SET status = ?, error = ?, finished_at = ?
         WHERE status = ? AND (worker_id = ? OR started_at < ?)",
    )
    .bind(FAILED)
    .bind(
        "the worker stopped before this scan finished; files are picked up again by the next scan",
    )
    .bind(Utc::now())
    .bind(RUNNING)
    .bind(worker_id)
    .bind(started_before)
    .execute(pool)
    .await?
    .rows_affected())
}
