//! Batches, the inbound-file idempotency registry, rejected rows and the
//! granted benefits.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{AssertSqlSafe, FromRow, MySql, MySqlPool, QueryBuilder, Transaction};

use crate::domain::{evaluation::BenefitGrant, period::Period};

pub const STATUS_PROCESSING: &str = "PROCESSING";
pub const STATUS_COMPLETED: &str = "COMPLETED";
pub const STATUS_FAILED: &str = "FAILED";

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct BatchRow {
    pub id: String,
    pub file_name: String,
    pub file_sha256: String,
    pub period: String,
    pub status: String,
    pub rows_read: i64,
    pub rows_rejected: i64,
    pub customers_evaluated: i64,
    pub benefits_granted: i64,
    #[serde(skip)]
    pub rule_versions: String,
    pub output_file: Option<String>,
    pub output_sha256: Option<String>,
    #[serde(skip)]
    pub timings: Option<String>,
    pub error: Option<String>,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

/// Outcome of trying to claim a file for processing.
#[derive(Debug, PartialEq, Eq)]
pub enum Claim {
    /// We own it now; process it under this batch id. `replaced` is the batch
    /// of a worker that stopped mid-run (its lease expired) and must be marked
    /// as abandoned.
    Claimed { replaced: Option<String> },
    /// Already processed successfully by this batch.
    AlreadyCompleted { batch_id: String },
    /// Another worker is processing it right now (its lease is still fresh).
    InProgress { batch_id: String },
}

/// Claim a file by content hash. Works across many worker processes with
/// plain SQL: the primary key on `file_sha256` makes the INSERT the lock.
///
/// A claim is a lease: the owner renews `updated_at` while it works (see
/// [`renew_claim`]). If a worker dies mid-batch (container killed, machine
/// lost), its lease runs out and the next worker takes the file over, so the
/// file is never stuck and never processed by two workers at the same time.
/// A FAILED file can be re-claimed straight away.
pub async fn claim_file(
    pool: &MySqlPool,
    sha256: &str,
    file_name: &str,
    batch_id: &str,
    lease: Duration,
) -> Result<Claim, sqlx::Error> {
    let now = Utc::now();
    let inserted = sqlx::query(
        "INSERT IGNORE INTO inbound_files (file_sha256, file_name, status, batch_id, updated_at)
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind(sha256)
    .bind(file_name)
    .bind(STATUS_PROCESSING)
    .bind(batch_id)
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    if inserted == 1 {
        return Ok(Claim::Claimed { replaced: None });
    }

    // Retry of a previously failed file.
    let retried = sqlx::query(
        "UPDATE inbound_files SET status = ?, batch_id = ?, file_name = ?, updated_at = ?
         WHERE file_sha256 = ? AND status = ?",
    )
    .bind(STATUS_PROCESSING)
    .bind(batch_id)
    .bind(file_name)
    .bind(now)
    .bind(sha256)
    .bind(STATUS_FAILED)
    .execute(pool)
    .await?
    .rows_affected();
    if retried == 1 {
        return Ok(Claim::Claimed { replaced: None });
    }

    let (status, owner): (String, String) =
        sqlx::query_as("SELECT status, batch_id FROM inbound_files WHERE file_sha256 = ?")
            .bind(sha256)
            .fetch_one(pool)
            .await?;
    if status == STATUS_COMPLETED {
        return Ok(Claim::AlreadyCompleted { batch_id: owner });
    }

    // Take over an expired lease. The WHERE clause re-checks owner and age in
    // the same statement, so two workers can never both win.
    let cutoff = now - chrono::Duration::from_std(lease).unwrap_or(chrono::Duration::MAX);
    let taken_over = sqlx::query(
        "UPDATE inbound_files SET batch_id = ?, file_name = ?, updated_at = ?
         WHERE file_sha256 = ? AND status = ? AND batch_id = ? AND updated_at < ?",
    )
    .bind(batch_id)
    .bind(file_name)
    .bind(now)
    .bind(sha256)
    .bind(STATUS_PROCESSING)
    .bind(&owner)
    .bind(cutoff)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(if taken_over == 1 {
        Claim::Claimed {
            replaced: Some(owner),
        }
    } else {
        Claim::InProgress { batch_id: owner }
    })
}

/// Heartbeat: extend our lease. Returns `false` if the claim is no longer
/// ours (another worker took it over), which tells the caller to stop.
pub async fn renew_claim(
    pool: &MySqlPool,
    sha256: &str,
    batch_id: &str,
) -> Result<bool, sqlx::Error> {
    let rows = sqlx::query(
        "UPDATE inbound_files SET updated_at = ? WHERE file_sha256 = ? AND batch_id = ? AND status = ?",
    )
    .bind(Utc::now())
    .bind(sha256)
    .bind(batch_id)
    .bind(STATUS_PROCESSING)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(rows == 1)
}

/// Close our claim with a final status. Only succeeds while we still own it,
/// so a worker that lost its lease can never overwrite the new owner's state.
pub async fn finish_claim(
    tx: &mut Transaction<'_, MySql>,
    sha256: &str,
    batch_id: &str,
    status: &str,
) -> Result<bool, sqlx::Error> {
    let rows = sqlx::query(
        "UPDATE inbound_files SET status = ?, updated_at = ?
         WHERE file_sha256 = ? AND batch_id = ? AND status = ?",
    )
    .bind(status)
    .bind(Utc::now())
    .bind(sha256)
    .bind(batch_id)
    .bind(STATUS_PROCESSING)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows == 1)
}

pub async fn insert_batch(
    pool: &MySqlPool,
    id: &str,
    file_name: &str,
    sha256: &str,
    period: Period,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO batches (id, file_name, file_sha256, period, status, rule_versions, started_at)
         VALUES (?, ?, ?, ?, ?, '[]', ?)",
    )
    .bind(id)
    .bind(file_name)
    .bind(sha256)
    .bind(period.to_string())
    .bind(STATUS_PROCESSING)
    .bind(Utc::now())
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn set_rule_versions(
    pool: &MySqlPool,
    id: &str,
    rule_versions: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE batches SET rule_versions = ? WHERE id = ?")
        .bind(rule_versions)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

pub struct Completion<'a> {
    pub rows_read: u64,
    pub rows_rejected: u64,
    pub customers_evaluated: u64,
    pub benefits_granted: u64,
    pub output_file: &'a str,
    pub output_sha256: &'a str,
    pub timings: &'a str,
}

pub async fn complete(
    tx: &mut Transaction<'_, MySql>,
    id: &str,
    c: &Completion<'_>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE batches SET status = ?, rows_read = ?, rows_rejected = ?, customers_evaluated = ?,
            benefits_granted = ?, output_file = ?, output_sha256 = ?, timings = ?, finished_at = ?
         WHERE id = ?",
    )
    .bind(STATUS_COMPLETED)
    .bind(c.rows_read as i64)
    .bind(c.rows_rejected as i64)
    .bind(c.customers_evaluated as i64)
    .bind(c.benefits_granted as i64)
    .bind(c.output_file)
    .bind(c.output_sha256)
    .bind(c.timings)
    .bind(Utc::now())
    .bind(id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn fail(
    tx: &mut Transaction<'_, MySql>,
    id: &str,
    rows_read: u64,
    rows_rejected: u64,
    error: &str,
) -> Result<(), sqlx::Error> {
    let error: String = error.chars().take(2000).collect();
    sqlx::query(
        "UPDATE batches SET status = ?, rows_read = ?, rows_rejected = ?, error = ?, finished_at = ?
         WHERE id = ?",
    )
    .bind(STATUS_FAILED)
    .bind(rows_read as i64)
    .bind(rows_rejected as i64)
    .bind(error)
    .bind(Utc::now())
    .bind(id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Mark the batch of a worker that stopped mid-run as FAILED. Only touches a
/// batch that is still PROCESSING.
pub async fn abandon(
    tx: &mut Transaction<'_, MySql>,
    id: &str,
    reason: &str,
) -> Result<bool, sqlx::Error> {
    let rows = sqlx::query(
        "UPDATE batches SET status = ?, error = ?, finished_at = ? WHERE id = ? AND status = ?",
    )
    .bind(STATUS_FAILED)
    .bind(truncate(reason, 2000))
    .bind(Utc::now())
    .bind(id)
    .bind(STATUS_PROCESSING)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows == 1)
}

pub struct Rejection {
    pub line_no: u64,
    pub reason: String,
    pub raw_line: String,
}

pub async fn insert_rejections(
    pool: &MySqlPool,
    batch_id: &str,
    rows: &[Rejection],
) -> Result<(), sqlx::Error> {
    for chunk in rows.chunks(500) {
        let mut qb = QueryBuilder::<MySql>::new(
            "INSERT INTO batch_rejections (batch_id, line_no, reason, raw_line) ",
        );
        qb.push_values(chunk, |mut b, r| {
            b.push_bind(batch_id)
                .push_bind(r.line_no as i64)
                .push_bind(truncate(&r.reason, 500))
                .push_bind(truncate(&r.raw_line, 1000));
        });
        qb.build().execute(pool).await?;
    }
    Ok(())
}

fn truncate(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

/// Persist granted benefits with multi-row INSERTs (one round trip per chunk).
pub async fn insert_benefits(
    pool: &MySqlPool,
    batch_id: &str,
    period: Period,
    grants: &[BenefitGrant],
    chunk_size: usize,
) -> Result<(), sqlx::Error> {
    let period = period.to_string();
    for chunk in grants.chunks(chunk_size.max(1)) {
        let mut qb = QueryBuilder::<MySql>::new(
            "INSERT INTO customer_benefits
                (batch_id, customer_id, rule_id, rule_version, benefit_code, period, payload) ",
        );
        qb.push_values(chunk, |mut b, g| {
            b.push_bind(batch_id)
                .push_bind(&g.customer_id)
                .push_bind(g.rule_id)
                .push_bind(g.rule_version)
                .push_bind(&g.rule_code)
                .push_bind(&period)
                .push_bind(g.payload.to_string());
        });
        qb.build().execute(pool).await?;
    }
    Ok(())
}

/// Remove benefits written by a failed attempt (so a retry starts clean).
pub async fn delete_benefits(pool: &MySqlPool, batch_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM customer_benefits WHERE batch_id = ?")
        .bind(batch_id)
        .execute(pool)
        .await?;
    Ok(())
}

const BATCH_COLUMNS: &str = "id, file_name, file_sha256, period, status, rows_read, rows_rejected,
    customers_evaluated, benefits_granted, rule_versions, output_file, output_sha256, timings, error,
    started_at, finished_at";

pub async fn find(pool: &MySqlPool, id: &str) -> Result<Option<BatchRow>, sqlx::Error> {
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT {BATCH_COLUMNS} FROM batches WHERE id = ?"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await
}

pub async fn list(pool: &MySqlPool, limit: i64) -> Result<Vec<BatchRow>, sqlx::Error> {
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT {BATCH_COLUMNS} FROM batches ORDER BY started_at DESC LIMIT ?"
    )))
    .bind(limit)
    .fetch_all(pool)
    .await
}

#[derive(Debug, Serialize, FromRow)]
pub struct RejectionRow {
    pub line_no: i64,
    pub reason: String,
    pub raw_line: String,
}

pub async fn rejections(
    pool: &MySqlPool,
    batch_id: &str,
    limit: i64,
) -> Result<Vec<RejectionRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT line_no, reason, raw_line FROM batch_rejections WHERE batch_id = ? ORDER BY line_no LIMIT ?",
    )
    .bind(batch_id)
    .bind(limit)
    .fetch_all(pool)
    .await
}

#[derive(Debug, Serialize, FromRow)]
pub struct BenefitRow {
    pub batch_id: String,
    pub customer_id: String,
    pub benefit_code: String,
    pub rule_version: i32,
    pub period: String,
    pub payload: serde_json::Value,
}

pub async fn benefits_for_customer(
    pool: &MySqlPool,
    customer_id: &str,
) -> Result<Vec<BenefitRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT cb.batch_id, cb.customer_id, cb.benefit_code, cb.rule_version, cb.period, cb.payload
         FROM customer_benefits cb
         JOIN batches b ON b.id = cb.batch_id AND b.status = 'COMPLETED'
         WHERE cb.customer_id = ? ORDER BY cb.period DESC, cb.benefit_code",
    )
    .bind(customer_id)
    .fetch_all(pool)
    .await
}
