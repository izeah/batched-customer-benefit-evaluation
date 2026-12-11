//! Append-only audit log in OceanBase with a hash chain.

use chrono::{DateTime, Utc};
use sqlx::{MySql, MySqlPool, Row, Transaction};

use crate::domain::{
    audit::{AuditRecord, ChainVerification, ChainVerifier, NewAuditEvent, chain_hash, now_micros},
    evaluation::canonical_json,
};

/// Append one event inside the caller's transaction, so the business change
/// and its audit record commit or roll back together.
///
/// `SELECT ... FOR UPDATE` on the single chain-head row serialises appends
/// across all service instances; that is what keeps the chain linear.
pub async fn append(
    tx: &mut Transaction<'_, MySql>,
    event: NewAuditEvent,
) -> Result<AuditRecord, sqlx::Error> {
    let head =
        sqlx::query("SELECT last_id, last_hash FROM audit_chain_head WHERE id = 1 FOR UPDATE")
            .fetch_one(&mut **tx)
            .await?;
    let last_id: i64 = head.try_get("last_id")?;
    let prev_hash: String = head.try_get("last_hash")?;

    let occurred_at = now_micros();
    let details = canonical_json(&event.details);
    let hash = chain_hash(
        &prev_hash,
        &occurred_at,
        &event.actor,
        event.action,
        event.entity_type,
        &event.entity_id,
        event.batch_id.as_deref(),
        &details,
    );
    let record = AuditRecord {
        id: last_id + 1,
        occurred_at,
        actor: event.actor,
        action: event.action.to_string(),
        entity_type: event.entity_type.to_string(),
        entity_id: event.entity_id,
        batch_id: event.batch_id,
        details,
        prev_hash,
        hash,
    };

    sqlx::query(
        "INSERT INTO audit_events
            (id, occurred_at, actor, action, entity_type, entity_id, batch_id, details, prev_hash, hash)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(record.id)
    .bind(record.occurred_at)
    .bind(&record.actor)
    .bind(&record.action)
    .bind(&record.entity_type)
    .bind(&record.entity_id)
    .bind(&record.batch_id)
    .bind(&record.details)
    .bind(&record.prev_hash)
    .bind(&record.hash)
    .execute(&mut **tx)
    .await?;

    sqlx::query("UPDATE audit_chain_head SET last_id = ?, last_hash = ? WHERE id = 1")
        .bind(record.id)
        .bind(&record.hash)
        .execute(&mut **tx)
        .await?;

    Ok(record)
}

/// Append in its own transaction (for events that stand alone).
pub async fn append_now(
    pool: &MySqlPool,
    event: NewAuditEvent,
) -> Result<AuditRecord, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let record = append(&mut tx, event).await?;
    tx.commit().await?;
    Ok(record)
}

#[derive(Debug, Default, Clone)]
pub struct AuditFilter {
    pub batch_id: Option<String>,
    pub entity_type: Option<String>,
    pub entity_id: Option<String>,
    pub after_id: Option<i64>,
    pub limit: i64,
}

pub async fn list(pool: &MySqlPool, filter: &AuditFilter) -> Result<Vec<AuditRecord>, sqlx::Error> {
    let mut qb = sqlx::QueryBuilder::<MySql>::new(
        "SELECT id, occurred_at, actor, action, entity_type, entity_id, batch_id, details, prev_hash, hash
         FROM audit_events WHERE 1 = 1",
    );
    if let Some(b) = &filter.batch_id {
        qb.push(" AND batch_id = ").push_bind(b);
    }
    if let Some(t) = &filter.entity_type {
        qb.push(" AND entity_type = ").push_bind(t);
    }
    if let Some(e) = &filter.entity_id {
        qb.push(" AND entity_id = ").push_bind(e);
    }
    if let Some(after) = filter.after_id {
        qb.push(" AND id > ").push_bind(after);
    }
    qb.push(" ORDER BY id ASC LIMIT ").push_bind(filter.limit);
    let rows = qb.build().fetch_all(pool).await?;
    rows.iter().map(row_to_record).collect()
}

fn row_to_record(row: &sqlx::mysql::MySqlRow) -> Result<AuditRecord, sqlx::Error> {
    Ok(AuditRecord {
        id: row.try_get("id")?,
        occurred_at: row.try_get::<DateTime<Utc>, _>("occurred_at")?,
        actor: row.try_get("actor")?,
        action: row.try_get("action")?,
        entity_type: row.try_get("entity_type")?,
        entity_id: row.try_get("entity_id")?,
        batch_id: row.try_get("batch_id")?,
        details: row.try_get("details")?,
        prev_hash: row.try_get("prev_hash")?,
        hash: row.try_get("hash")?,
    })
}

/// Walk the whole chain in pages and recompute every hash.
pub async fn verify_chain(pool: &MySqlPool) -> Result<ChainVerification, sqlx::Error> {
    let mut verifier = ChainVerifier::default();
    let mut after = 0;
    loop {
        let page = list(
            pool,
            &AuditFilter {
                after_id: Some(after),
                limit: 1000,
                ..Default::default()
            },
        )
        .await?;
        let Some(last) = page.last() else { break };
        after = last.id;
        for record in &page {
            if let Err(report) = verifier.check(record) {
                return Ok(report);
            }
        }
    }
    Ok(verifier.finish())
}

/// Outbox cursor for an external sink (e.g. "loki").
pub async fn export_cursor(pool: &MySqlPool, sink: &str) -> Result<i64, sqlx::Error> {
    let row = sqlx::query("SELECT last_id FROM audit_export_cursor WHERE sink = ?")
        .bind(sink)
        .fetch_optional(pool)
        .await?;
    Ok(match row {
        Some(r) => r.try_get("last_id")?,
        None => 0,
    })
}

pub async fn set_export_cursor(
    pool: &MySqlPool,
    sink: &str,
    last_id: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO audit_export_cursor (sink, last_id, updated_at) VALUES (?, ?, ?)
         ON DUPLICATE KEY UPDATE last_id = VALUES(last_id), updated_at = VALUES(updated_at)",
    )
    .bind(sink)
    .bind(last_id)
    .bind(Utc::now())
    .execute(pool)
    .await?;
    Ok(())
}
