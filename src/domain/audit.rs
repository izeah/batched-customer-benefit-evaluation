//! Audit events and the tamper-evident hash chain.
//!
//! Every audit event stores `prev_hash` (the hash of the event before it) and
//! its own `hash = SHA-256(prev_hash + event fields)`. Changing or deleting any
//! past row breaks every hash after it, which `GET /api/audit/verify` detects.
//! This is the same idea as a blockchain ledger or Git history, without the
//! distributed part, and it is cheap because audit events are per action
//! (rule change, batch run), not per customer.

use chrono::{DateTime, SubsecRound, Utc};
use serde::Serialize;
use serde_json::{Value, json};

use super::evaluation::{canonical_json, sha256_hex};

/// Hash used as `prev_hash` of the very first event.
pub const GENESIS_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// What happened, before it is written. `details` is free-form JSON.
#[derive(Debug, Clone, Serialize)]
pub struct NewAuditEvent {
    pub actor: String,
    pub action: &'static str,
    pub entity_type: &'static str,
    pub entity_id: String,
    pub batch_id: Option<String>,
    pub details: Value,
}

impl NewAuditEvent {
    pub fn new(
        actor: impl Into<String>,
        action: &'static str,
        entity_type: &'static str,
        entity_id: impl Into<String>,
    ) -> Self {
        Self {
            actor: actor.into(),
            action,
            entity_type,
            entity_id: entity_id.into(),
            batch_id: None,
            details: json!({}),
        }
    }

    pub fn batch(mut self, batch_id: impl Into<String>) -> Self {
        self.batch_id = Some(batch_id.into());
        self
    }

    pub fn details(mut self, details: Value) -> Self {
        self.details = details;
        self
    }
}

/// A stored audit event, exactly as hashed.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AuditRecord {
    pub id: i64,
    /// Microsecond precision, matching the `DATETIME(6)` column.
    pub occurred_at: DateTime<Utc>,
    pub actor: String,
    pub action: String,
    pub entity_type: String,
    pub entity_id: String,
    pub batch_id: Option<String>,
    /// Canonical JSON text (stored as text so the bytes never change).
    pub details: String,
    pub prev_hash: String,
    pub hash: String,
}

/// Truncate to what the database stores, so the hash can be recomputed later.
pub fn now_micros() -> DateTime<Utc> {
    Utc::now().trunc_subsecs(6)
}

pub fn timestamp_text(t: &DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

#[allow(clippy::too_many_arguments)]
pub fn chain_hash(
    prev_hash: &str,
    occurred_at: &DateTime<Utc>,
    actor: &str,
    action: &str,
    entity_type: &str,
    entity_id: &str,
    batch_id: Option<&str>,
    details: &str,
) -> String {
    let material = json!({
        "prev_hash": prev_hash,
        "occurred_at": timestamp_text(occurred_at),
        "actor": actor,
        "action": action,
        "entity_type": entity_type,
        "entity_id": entity_id,
        "batch_id": batch_id,
        "details": details,
    });
    sha256_hex(canonical_json(&material))
}

impl AuditRecord {
    pub fn expected_hash(&self) -> String {
        chain_hash(
            &self.prev_hash,
            &self.occurred_at,
            &self.actor,
            &self.action,
            &self.entity_type,
            &self.entity_id,
            self.batch_id.as_deref(),
            &self.details,
        )
    }
}

/// Result of walking the chain.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ChainVerification {
    pub valid: bool,
    pub events_checked: u64,
    /// First event whose hash or link does not match, if any.
    pub first_broken_id: Option<i64>,
    pub reason: Option<String>,
}

/// Incremental verifier, so the chain can be checked page by page.
pub struct ChainVerifier {
    expected_prev: String,
    checked: u64,
}

impl Default for ChainVerifier {
    fn default() -> Self {
        Self {
            expected_prev: GENESIS_HASH.to_string(),
            checked: 0,
        }
    }
}

impl ChainVerifier {
    /// Feed the next record (in id order). Returns an error report on the
    /// first mismatch.
    pub fn check(&mut self, record: &AuditRecord) -> Result<(), ChainVerification> {
        let fail = |reason: String| ChainVerification {
            valid: false,
            events_checked: self.checked,
            first_broken_id: Some(record.id),
            reason: Some(reason),
        };
        if record.prev_hash != self.expected_prev {
            return Err(fail("prev_hash does not match the previous event".into()));
        }
        if record.expected_hash() != record.hash {
            return Err(fail("hash does not match the event contents".into()));
        }
        self.expected_prev = record.hash.clone();
        self.checked += 1;
        Ok(())
    }

    pub fn finish(self) -> ChainVerification {
        ChainVerification {
            valid: true,
            events_checked: self.checked,
            first_broken_id: None,
            reason: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: i64, prev: &str, details: &str) -> AuditRecord {
        let occurred_at = now_micros();
        let hash = chain_hash(
            prev,
            &occurred_at,
            "alice",
            "RULE_CREATED",
            "rule",
            "CC",
            None,
            details,
        );
        AuditRecord {
            id,
            occurred_at,
            actor: "alice".into(),
            action: "RULE_CREATED".into(),
            entity_type: "rule".into(),
            entity_id: "CC".into(),
            batch_id: None,
            details: details.into(),
            prev_hash: prev.into(),
            hash,
        }
    }

    #[test]
    fn valid_chain_verifies() {
        let a = record(1, GENESIS_HASH, "{}");
        let b = record(2, &a.hash, r#"{"v":2}"#);
        let mut v = ChainVerifier::default();
        v.check(&a).unwrap();
        v.check(&b).unwrap();
        assert_eq!(v.finish().events_checked, 2);
    }

    #[test]
    fn tampered_details_are_detected() {
        let a = record(1, GENESIS_HASH, "{}");
        let mut b = record(2, &a.hash, r#"{"threshold":10000000}"#);
        b.details = r#"{"threshold":1}"#.into();
        let mut v = ChainVerifier::default();
        v.check(&a).unwrap();
        let report = v.check(&b).unwrap_err();
        assert_eq!(report.first_broken_id, Some(2));
    }

    #[test]
    fn deleted_event_is_detected() {
        let a = record(1, GENESIS_HASH, "{}");
        let b = record(2, &a.hash, "{}");
        let c = record(3, &b.hash, "{}");
        let mut v = ChainVerifier::default();
        v.check(&a).unwrap();
        // b deleted
        assert_eq!(v.check(&c).unwrap_err().first_broken_id, Some(3));
    }
}
