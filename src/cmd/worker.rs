//! `benefit-evaluator worker`: everything that runs without a request.
//!
//! - the batch scheduler ("cron"): scan the SFTP inbound folder every
//!   `POLL_INTERVAL_SECS`
//! - manual scan requests queued by the API
//! - the audit export to Grafana Cloud (Loki)
//! - a small health/status server on `WORKER_HTTP_ADDR` for Docker
//!
//! On SIGTERM it stops taking new work and lets a running batch finish.

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use benefit_evaluator::{
    http::{WorkerState, worker_router},
    infra::loki::LokiClient,
    service::{
        audit_export,
        batch::BatchService,
        worker::{self, WorkerSettings, WorkerStatus},
    },
};
use tokio::{
    net::TcpListener,
    sync::{Mutex, watch},
};

pub async fn run() -> anyhow::Result<()> {
    let config = super::init("worker")?;
    let pool = super::connect_and_wait_for_schema(&config, "worker").await?;

    let worker_id = worker_id();

    // Audit export to Grafana Cloud (optional). With several worker replicas
    // only one exports at a time (a lease in the database decides).
    let loki = config.loki.clone().map(LokiClient::new).transpose()?;
    audit_export::register(&pool, loki.as_ref()).await?;
    match loki {
        Some(client) => {
            tracing::info!(target = %client.push_url(), "audit export to Loki enabled");
            tokio::spawn(audit_export::run(pool.clone(), client, worker_id.clone()));
        }
        None => tracing::info!("LOKI_URL not set: audit events stay in the database only"),
    }

    // Health/status server (internal; used by the Docker healthcheck).
    let status = Arc::new(Mutex::new(WorkerStatus::default()));
    let listener = TcpListener::bind(config.worker_http_addr)
        .await
        .with_context(|| format!("failed to bind {}", config.worker_http_addr))?;
    tracing::info!(addr = %config.worker_http_addr, "worker health server listening");
    let health = worker_router(WorkerState {
        db: pool.clone(),
        status: status.clone(),
    });
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, health).await {
            tracing::error!(error = %e, "worker health server stopped");
        }
    });

    // The scheduler + request loop. SIGTERM flips `shutdown`; the loop exits
    // once the scan in progress (if any) is done.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        super::shutdown_signal().await;
        let _ = shutdown_tx.send(true);
        // Keep the sender alive so the loop sees `true`, not a closed channel.
        std::future::pending::<()>().await;
    });

    let settings = WorkerSettings {
        worker_id,
        scheduler_enabled: config.batch.scheduler_enabled,
        poll_interval: Duration::from_secs(config.batch.poll_interval_secs.max(1)),
        request_poll: Duration::from_millis(config.batch.scan_request_poll_ms.max(100)),
    };
    let batches = BatchService::new(pool.clone(), config.sftp.clone(), config.batch.clone());
    worker::run(pool.clone(), batches, settings, status, shutdown_rx).await;

    pool.close().await;
    tracing::info!("worker shutdown complete");
    Ok(())
}

/// Docker sets HOSTNAME to the container id, so each replica has its own name.
fn worker_id() -> String {
    std::env::var("WORKER_ID")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| format!("worker-{}", std::process::id()))
}
