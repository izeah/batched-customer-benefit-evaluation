//! Minimal client for the Loki push API (Grafana Cloud Logs).
//!
//! `POST {url}/loki/api/v1/push` with HTTP basic auth (Grafana Cloud user id +
//! access policy token). One stream per audit action, one log line per event.

use std::{collections::BTreeMap, time::Duration};

use anyhow::{Context, bail};
use serde_json::{Value, json};

use crate::{config::LokiConfig, domain::audit::AuditRecord};

#[derive(Clone)]
pub struct LokiClient {
    http: reqwest::Client,
    cfg: LokiConfig,
}

impl LokiClient {
    pub fn new(cfg: LokiConfig) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .context("build HTTP client")?;
        Ok(Self { http, cfg })
    }

    pub fn push_url(&self) -> String {
        format!("{}/loki/api/v1/push", self.cfg.url)
    }

    pub async fn push(&self, events: &[AuditRecord]) -> anyhow::Result<()> {
        let body = push_body(events, &self.cfg.env_label);
        let mut request = self.http.post(self.push_url()).json(&body);
        if !self.cfg.user.is_empty() || !self.cfg.token.is_empty() {
            request = request.basic_auth(&self.cfg.user, Some(&self.cfg.token));
        }
        let response = request.send().await.context("Loki push request failed")?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            bail!(
                "Loki push rejected with HTTP {status}: {}",
                text.chars().take(300).collect::<String>()
            );
        }
        Ok(())
    }
}

/// Build the push payload. Labels stay low-cardinality (app, env, kind,
/// action); ids and details go in the log line, where LogQL can filter them
/// with `| json`.
pub fn push_body(events: &[AuditRecord], env: &str) -> Value {
    let mut streams: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
    for e in events {
        let ts_ns = e
            .occurred_at
            .timestamp_nanos_opt()
            .unwrap_or_default()
            .to_string();
        let details: Value =
            serde_json::from_str(&e.details).unwrap_or(Value::String(e.details.clone()));
        let line = json!({
            "audit_id": e.id,
            "occurred_at": crate::domain::audit::timestamp_text(&e.occurred_at),
            "actor": e.actor,
            "action": e.action,
            "entity_type": e.entity_type,
            "entity_id": e.entity_id,
            "batch_id": e.batch_id,
            "details": details,
            "hash": e.hash,
            "prev_hash": e.prev_hash,
        });
        streams
            .entry(e.action.as_str())
            .or_default()
            .push(json!([ts_ns, line.to_string()]));
    }
    json!({
        "streams": streams.into_iter().map(|(action, values)| json!({
            "stream": { "app": "benefit-evaluator", "env": env, "kind": "audit", "action": action },
            "values": values,
        })).collect::<Vec<_>>()
    })
}
