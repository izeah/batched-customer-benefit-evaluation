//! Ships audit events to Grafana Cloud (Loki) using the transactional outbox
//! pattern: the database table is the outbox, a cursor row remembers how far
//! the export got. If Grafana Cloud is down, nothing is lost; the exporter
//! catches up when it comes back. The database stays the system of record.
//!
//! The loop runs in the worker process. Its status (target, last success,
//! last error) is stored next to the cursor so the API can report it.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::MySqlPool;

use crate::infra::{
    audit_store::{self, AuditFilter},
    loki::LokiClient,
};

const SINK: &str = "loki";
const PAGE: i64 = 500;

#[derive(Debug, Clone, Default, Serialize)]
pub struct ExportStatus {
    pub enabled: bool,
    pub target: Option<String>,
    pub last_exported_id: i64,
    pub last_success_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub last_error_at: Option<DateTime<Utc>>,
}

/// Read the status the worker recorded. `enabled` is false until a worker
/// with `LOKI_URL` set has started.
pub async fn status(pool: &MySqlPool) -> Result<ExportStatus, sqlx::Error> {
    let row = audit_store::export_status(pool, SINK)
        .await?
        .unwrap_or_default();
    Ok(ExportStatus {
        enabled: row.target.is_some(),
        target: row.target,
        last_exported_id: row.last_id,
        last_success_at: row.last_success_at,
        last_error: row.last_error,
        last_error_at: row.last_error_at,
    })
}

/// Worker start-up: record whether (and where) the export runs.
pub async fn register(pool: &MySqlPool, client: Option<&LokiClient>) -> Result<(), sqlx::Error> {
    let target = client.map(LokiClient::push_url);
    audit_store::set_export_target(pool, SINK, target.as_deref()).await
}

/// Push everything after the cursor once. Returns the number of events sent.
pub async fn export_once(pool: &MySqlPool, client: &LokiClient) -> anyhow::Result<usize> {
    let mut sent = 0;
    loop {
        let cursor = audit_store::export_cursor(pool, SINK).await?;
        let events = audit_store::list(
            pool,
            &AuditFilter {
                after_id: Some(cursor),
                limit: PAGE,
                ..Default::default()
            },
        )
        .await?;
        let Some(last) = events.last() else {
            return Ok(sent);
        };
        client.push(&events).await?;
        audit_store::set_export_cursor(pool, SINK, last.id).await?;
        sent += events.len();
        if (events.len() as i64) < PAGE {
            return Ok(sent);
        }
    }
}

/// How long the exporting worker owns the export before another worker may
/// take over. Renewed on every round (every few seconds).
const LEASE: Duration = Duration::from_secs(30);

/// Try to become (or stay) the one worker that exports. Public for tests.
pub async fn acquire_lease(pool: &MySqlPool, owner: &str) -> Result<bool, sqlx::Error> {
    audit_store::acquire_export_lease(pool, SINK, owner, LEASE).await
}

/// Background loop: export every few seconds, back off on errors. With
/// several worker replicas only the lease holder exports; the others wait
/// and take over if it stops.
pub async fn run(pool: MySqlPool, client: LokiClient, owner: String) {
    let mut backoff = Duration::from_secs(2);
    let mut leader = false;
    loop {
        match acquire_lease(&pool, &owner).await {
            Ok(true) => {
                if !leader {
                    tracing::info!(owner, "this worker now runs the audit export");
                }
                leader = true;
            }
            Ok(false) => {
                if leader {
                    tracing::warn!(owner, "audit export lease lost to another worker");
                }
                leader = false;
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
            Err(e) => {
                tracing::warn!(error = %e, "could not take the audit export lease");
                tokio::time::sleep(backoff).await;
                continue;
            }
        }
        match export_once(&pool, &client).await {
            Ok(sent) => {
                // Write the status only when something happened (events sent,
                // or recovered from an error), not on every idle poll.
                let recovered = backoff > Duration::from_secs(2);
                if sent > 0 {
                    let cursor = audit_store::export_cursor(&pool, SINK)
                        .await
                        .unwrap_or_default();
                    tracing::info!(sent, cursor, "audit events exported to Loki");
                }
                if (sent > 0 || recovered)
                    && let Err(e) = audit_store::record_export_result(&pool, SINK, None).await
                {
                    tracing::debug!(error = %e, "could not record export status");
                }
                backoff = Duration::from_secs(2);
            }
            Err(e) => {
                let error = format!("{e:#}");
                tracing::warn!(%error, retry_in = ?backoff, "audit export to Loki failed");
                if let Err(e) = audit_store::record_export_result(&pool, SINK, Some(&error)).await {
                    tracing::debug!(error = %e, "could not record export status");
                }
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
        }
        tokio::time::sleep(backoff).await;
    }
}
