//! Start-up code shared by the commands.

pub mod api;
pub mod healthcheck;
pub mod migrate;
pub mod worker;

use std::time::Duration;

use anyhow::Context;
use benefit_evaluator::{
    config::AppConfig,
    domain::audit::NewAuditEvent,
    infra::{audit_store, db},
};
use serde_json::json;
use sqlx::MySqlPool;
use tracing_subscriber::{EnvFilter, fmt, prelude::*};

/// Logging + config. Loads `.env` when running locally with `cargo run`; in
/// Docker the variables come from compose and a missing file is fine.
pub fn init(component: &str) -> anyhow::Result<AppConfig> {
    dotenvy::dotenv().ok();
    init_tracing();
    let config = AppConfig::from_env().context("invalid configuration")?;
    tracing::info!(component, ?config, "starting benefit evaluator");
    Ok(config)
}

/// Pool + wait for the database (OceanBase can take minutes on first boot).
pub async fn connect(config: &AppConfig) -> anyhow::Result<MySqlPool> {
    let pool = db::connect_lazy(&config.database);
    db::wait_until_ready(&pool, Duration::from_secs(600))
        .await
        .context("database not reachable")?;
    Ok(pool)
}

/// For the long-running roles: wait for `migrate`, then note the start in the
/// audit trail.
pub async fn connect_and_wait_for_schema(
    config: &AppConfig,
    component: &str,
) -> anyhow::Result<MySqlPool> {
    let pool = connect(config).await?;
    db::wait_for_schema(&pool, Duration::from_secs(600)).await?;
    audit_store::append_now(
        &pool,
        NewAuditEvent::new("system", "SERVICE_STARTED", "service", component)
            .details(json!({ "version": env!("CARGO_PKG_VERSION") })),
    )
    .await?;
    Ok(pool)
}

/// `LOG_FORMAT=json` gives one JSON object per line (what Grafana/Loki want);
/// anything else gives human-friendly output for local development.
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,tower_http=info,sqlx=warn"));

    let json = std::env::var("LOG_FORMAT").is_ok_and(|v| v.eq_ignore_ascii_case("json"));
    let registry = tracing_subscriber::registry().with(filter);
    if json {
        registry.with(fmt::layer().json()).init();
    } else {
        registry.with(fmt::layer()).init();
    }
}

/// Resolve on Ctrl+C (local) or SIGTERM (`docker stop`).
pub async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received");
}
