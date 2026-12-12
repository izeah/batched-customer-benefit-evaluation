//! Ships audit events to Grafana Cloud (Loki) using the transactional outbox
//! pattern: the database table is the outbox, a cursor row remembers how far
//! the export got. If Grafana Cloud is down, nothing is lost; the exporter
//! catches up when it comes back. The database stays the system of record.

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::MySqlPool;
use tokio::sync::Mutex;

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

pub type SharedExportStatus = Arc<Mutex<ExportStatus>>;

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

/// Background loop: export every few seconds, back off on errors.
pub async fn run(pool: MySqlPool, client: LokiClient, status: SharedExportStatus) {
    let mut backoff = Duration::from_secs(2);
    loop {
        match export_once(&pool, &client).await {
            Ok(sent) => {
                let cursor = audit_store::export_cursor(&pool, SINK)
                    .await
                    .unwrap_or_default();
                let mut s = status.lock().await;
                s.last_exported_id = cursor;
                s.last_success_at = Some(Utc::now());
                if sent > 0 {
                    tracing::info!(sent, cursor, "audit events exported to Loki");
                }
                backoff = Duration::from_secs(2);
            }
            Err(e) => {
                tracing::warn!(error = %format!("{e:#}"), retry_in = ?backoff, "audit export to Loki failed");
                let mut s = status.lock().await;
                s.last_error = Some(format!("{e:#}"));
                s.last_error_at = Some(Utc::now());
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
        }
        tokio::time::sleep(backoff).await;
    }
}
