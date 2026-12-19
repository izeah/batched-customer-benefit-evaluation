//! Shared state handed to every HTTP handler of the API process.
//!
//! The API holds no batch machinery: no SFTP client, no scheduler. It reads
//! batches from the database and asks the worker for scans through the
//! `scan_requests` table.

use std::{sync::Arc, time::Duration};

use sqlx::MySqlPool;
use tokio::sync::RwLock;

use crate::{
    domain::evaluation::{RuleSet, RuleSource},
    infra::rule_store,
};

/// Cloned once per request by Axum, so every field must be cheap to clone
/// (pools, `Arc`s and handles only).
#[derive(Clone)]
pub struct AppState {
    pub db: MySqlPool,
    pub active_rules: ActiveRulesCache,
    /// How long `POST /api/batches/scan?wait=true` waits for the worker.
    pub scan_wait_timeout: Duration,
}

impl AppState {
    pub fn new(db: MySqlPool, scan_wait_timeout: Duration) -> Self {
        Self {
            active_rules: ActiveRulesCache::new(db.clone()),
            db,
            scan_wait_timeout,
        }
    }
}

/// Compiled active rules for the preview API. Rebuilt when a rule changes on
/// this instance, and at most `TTL` old for changes made by other instances.
/// (Batches always load a fresh snapshot from the database.)
#[derive(Clone)]
pub struct ActiveRulesCache {
    db: MySqlPool,
    inner: Arc<RwLock<Option<(tokio::time::Instant, RuleSet)>>>,
}

const TTL: Duration = Duration::from_secs(5);

impl ActiveRulesCache {
    fn new(db: MySqlPool) -> Self {
        Self {
            db,
            inner: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn invalidate(&self) {
        *self.inner.write().await = None;
    }

    pub async fn get(&self) -> anyhow::Result<RuleSet> {
        if let Some((at, rules)) = self.inner.read().await.as_ref()
            && at.elapsed() < TTL
        {
            return Ok(rules.clone());
        }
        let active = rule_store::active(&self.db).await?;
        let rules = RuleSet::compile(active.iter().map(|r| RuleSource {
            rule_id: r.rule_id,
            code: &r.code,
            version: r.version,
            decision_json: &r.decision_json,
        }))?;
        *self.inner.write().await = Some((tokio::time::Instant::now(), rules.clone()));
        Ok(rules)
    }
}
