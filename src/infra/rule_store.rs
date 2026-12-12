//! Benefit rules and their immutable versions.

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{AssertSqlSafe, FromRow, MySql, MySqlPool, Transaction};

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct RuleRow {
    pub id: i64,
    pub code: String,
    pub name: String,
    pub description: String,
    pub active_version: Option<i32>,
    pub latest_version: Option<i32>,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct VersionSummary {
    pub version: i32,
    pub checksum: String,
    pub change_note: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct VersionRow {
    pub rule_id: i64,
    pub version: i32,
    pub decision_json: String,
    pub checksum: String,
    pub change_note: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
}

/// An active rule version, ready to compile for a batch.
#[derive(Debug, Clone, FromRow)]
pub struct ActiveRule {
    pub rule_id: i64,
    pub code: String,
    pub version: i32,
    pub decision_json: String,
}

// Composed only from compile-time constants (no user input), hence AssertSqlSafe.
const RULE_SELECT: &str = "SELECT r.id, r.code, r.name, r.description, r.active_version,
        (SELECT MAX(v.version) FROM benefit_rule_versions v WHERE v.rule_id = r.id) AS latest_version,
        r.created_by, r.created_at, r.updated_at
    FROM benefit_rules r";

pub async fn list(pool: &MySqlPool) -> Result<Vec<RuleRow>, sqlx::Error> {
    sqlx::query_as(AssertSqlSafe(format!("{RULE_SELECT} ORDER BY r.code")))
        .fetch_all(pool)
        .await
}

pub async fn find(pool: &MySqlPool, code: &str) -> Result<Option<RuleRow>, sqlx::Error> {
    sqlx::query_as(AssertSqlSafe(format!("{RULE_SELECT} WHERE r.code = ?")))
        .bind(code)
        .fetch_optional(pool)
        .await
}

/// Lock the rule row for the rest of the transaction (serialises version
/// numbering and activation for one rule).
pub async fn lock(
    tx: &mut Transaction<'_, MySql>,
    code: &str,
) -> Result<Option<RuleRow>, sqlx::Error> {
    sqlx::query_as(AssertSqlSafe(format!(
        "{RULE_SELECT} WHERE r.code = ? FOR UPDATE"
    )))
    .bind(code)
    .fetch_optional(&mut **tx)
    .await
}

pub async fn versions(pool: &MySqlPool, rule_id: i64) -> Result<Vec<VersionSummary>, sqlx::Error> {
    sqlx::query_as(
        "SELECT version, checksum, change_note, created_by, created_at
         FROM benefit_rule_versions WHERE rule_id = ? ORDER BY version",
    )
    .bind(rule_id)
    .fetch_all(pool)
    .await
}

pub async fn version(
    pool: &MySqlPool,
    rule_id: i64,
    version: i32,
) -> Result<Option<VersionRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT rule_id, version, decision_json, checksum, change_note, created_by, created_at
         FROM benefit_rule_versions WHERE rule_id = ? AND version = ?",
    )
    .bind(rule_id)
    .bind(version)
    .fetch_optional(pool)
    .await
}

pub async fn insert_rule(
    tx: &mut Transaction<'_, MySql>,
    code: &str,
    name: &str,
    description: &str,
    actor: &str,
) -> Result<i64, sqlx::Error> {
    let now = Utc::now();
    let result = sqlx::query(
        "INSERT INTO benefit_rules (code, name, description, active_version, created_by, created_at, updated_at)
         VALUES (?, ?, ?, NULL, ?, ?, ?)",
    )
    .bind(code)
    .bind(name)
    .bind(description)
    .bind(actor)
    .bind(now)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(result.last_insert_id() as i64)
}

/// Insert the next version (caller holds the rule lock). Versions are never
/// updated or deleted afterwards.
pub async fn insert_version(
    tx: &mut Transaction<'_, MySql>,
    rule_id: i64,
    next_version: i32,
    decision_json: &str,
    checksum: &str,
    change_note: &str,
    actor: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO benefit_rule_versions
            (rule_id, version, decision_json, checksum, change_note, created_by, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(rule_id)
    .bind(next_version)
    .bind(decision_json)
    .bind(checksum)
    .bind(change_note)
    .bind(actor)
    .bind(Utc::now())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn set_active_version(
    tx: &mut Transaction<'_, MySql>,
    rule_id: i64,
    version: Option<i32>,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE benefit_rules SET active_version = ?, updated_at = ? WHERE id = ?")
        .bind(version)
        .bind(Utc::now())
        .bind(rule_id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub async fn active(pool: &MySqlPool) -> Result<Vec<ActiveRule>, sqlx::Error> {
    sqlx::query_as(
        "SELECT r.id AS rule_id, r.code, v.version, v.decision_json
         FROM benefit_rules r
         JOIN benefit_rule_versions v ON v.rule_id = r.id AND v.version = r.active_version
         ORDER BY r.code",
    )
    .fetch_all(pool)
    .await
}

pub async fn count(pool: &MySqlPool) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT COUNT(*) FROM benefit_rules")
        .fetch_one(pool)
        .await
}
