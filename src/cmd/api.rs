//! `benefit-evaluator api`: the HTTP API. Request/response only: no timers,
//! no SFTP, no batch processing. Manual scans are handed to the worker.

use std::time::Duration;

use anyhow::Context;
use benefit_evaluator::{http, state::AppState};
use tokio::net::TcpListener;

pub async fn run() -> anyhow::Result<()> {
    let config = super::init("api")?;
    let pool = super::connect_and_wait_for_schema(&config, "api").await?;

    let app = http::router(AppState::new(
        pool,
        Duration::from_secs(config.batch.scan_wait_timeout_secs),
    ));
    let listener = TcpListener::bind(config.http_addr)
        .await
        .with_context(|| format!("failed to bind {}", config.http_addr))?;
    tracing::info!(addr = %config.http_addr, "api listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(super::shutdown_signal())
        .await
        .context("http server error")?;

    tracing::info!("api shutdown complete");
    Ok(())
}
