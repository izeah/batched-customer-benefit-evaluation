//! Polls the SFTP inbound folder on a fixed interval.

use std::time::Duration;

use super::batch::{BatchService, ScanError};

pub async fn run(batches: BatchService, interval: Duration) {
    tracing::info!(?interval, "batch scheduler started");
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        match batches.scan().await {
            Ok(report) if report.files.is_empty() => tracing::debug!("scan: no files"),
            Ok(report) => tracing::info!(files = report.files.len(), "scan finished"),
            Err(ScanError::Busy) => tracing::debug!("scan skipped: previous scan still running"),
            Err(ScanError::Failed(e)) => tracing::warn!(error = %format!("{e:#}"), "scan failed"),
        }
    }
}
