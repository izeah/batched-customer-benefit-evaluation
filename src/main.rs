use std::{sync::Arc, time::Duration};

use anyhow::Context;
use benefit_evaluator::{
    config::AppConfig,
    domain::audit::NewAuditEvent,
    http,
    infra::{audit_store, db, loki::LokiClient},
    service::{audit_export, batch::BatchService, rules, scheduler},
    state::AppState,
};
use serde_json::json;
use tokio::{net::TcpListener, sync::Mutex};
use tracing_subscriber::{EnvFilter, fmt, prelude::*};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Load `.env` when running locally with `cargo run`. In Docker the
    // variables come from compose, and a missing file is fine.
    dotenvy::dotenv().ok();
    init_tracing();

    let config = AppConfig::from_env().context("invalid configuration")?;
    tracing::info!(?config, "starting benefit evaluator");

    // Database: wait for it, migrate, seed the default rules.
    let pool = db::connect_lazy(&config.database);
    db::wait_until_ready(&pool, Duration::from_secs(600))
        .await
        .context("database not reachable")?;
    db::migrate(&pool)
        .await
        .context("database migration failed")?;
    if config.seed_default_rules {
        let created = rules::seed_defaults(&pool).await?;
        if created > 0 {
            tracing::info!(created, "seeded default benefit rules");
        }
    }
    audit_store::append_now(
        &pool,
        NewAuditEvent::new("system", "SERVICE_STARTED", "service", "benefit-evaluator")
            .details(json!({ "version": env!("CARGO_PKG_VERSION") })),
    )
    .await?;

    // Audit export to Grafana Cloud (optional).
    let export_status = Arc::new(Mutex::new(audit_export::ExportStatus::default()));
    if let Some(loki) = config.loki.clone() {
        let client = LokiClient::new(loki)?;
        {
            let mut s = export_status.lock().await;
            s.enabled = true;
            s.target = Some(client.push_url());
        }
        tracing::info!(target = %client.push_url(), "audit export to Loki enabled");
        tokio::spawn(audit_export::run(
            pool.clone(),
            client,
            export_status.clone(),
        ));
    } else {
        tracing::info!("LOKI_URL not set: audit events stay in the database only");
    }

    // Batch scheduler.
    let batches = BatchService::new(pool.clone(), config.sftp.clone(), config.batch.clone());
    if config.batch.scheduler_enabled {
        tokio::spawn(scheduler::run(
            batches.clone(),
            Duration::from_secs(config.batch.poll_interval_secs),
        ));
    }

    let app = http::router(AppState::new(pool, batches, export_status));
    let listener = TcpListener::bind(config.http_addr)
        .await
        .with_context(|| format!("failed to bind {}", config.http_addr))?;
    tracing::info!(addr = %config.http_addr, "http server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("http server error")?;

    tracing::info!("shutdown complete");
    Ok(())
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

/// Resolve on Ctrl+C (local) or SIGTERM (`docker stop`), so in-flight requests
/// can finish before the process exits.
async fn shutdown_signal() {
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
