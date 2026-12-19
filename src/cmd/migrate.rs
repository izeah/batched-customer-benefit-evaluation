//! `benefit-evaluator migrate`: the one-shot schema job.
//!
//! Runs before the API and the worker (docker-compose `migrate` service,
//! a Kubernetes Job or init container in production). Keeping it separate
//! means only one process ever changes the schema, and the long-running
//! services never race each other on start-up.

use anyhow::Context;
use benefit_evaluator::{infra::db, service::rules};

pub async fn run() -> anyhow::Result<()> {
    let config = super::init("migrate")?;
    let pool = super::connect(&config).await?;

    db::migrate(&pool)
        .await
        .context("database migration failed")?;
    tracing::info!("database schema is up to date");

    if config.seed_default_rules {
        let created = rules::seed_defaults(&pool).await?;
        if created > 0 {
            tracing::info!(created, "seeded default benefit rules");
        }
    }
    pool.close().await;
    Ok(())
}
