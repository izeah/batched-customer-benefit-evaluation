//! Rule management use cases. Every change is validated, versioned and
//! audited in the same database transaction.

use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::MySqlPool;

use crate::{
    domain::{
        audit::NewAuditEvent,
        evaluation::{canonical_json, sha256_hex, validate_decision},
    },
    error::{AppError, AppResult},
    infra::{audit_store, rule_store},
};

#[derive(Debug, Deserialize)]
pub struct NewRule {
    pub code: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// Zen decision (JDM) document.
    pub decision: Value,
    #[serde(default)]
    pub change_note: String,
    /// Make version 1 active straight away.
    #[serde(default)]
    pub activate: bool,
}

#[derive(Debug, Deserialize)]
pub struct NewVersion {
    pub decision: Value,
    #[serde(default)]
    pub change_note: String,
    #[serde(default)]
    pub activate: bool,
}

pub fn validate_code(code: &str) -> AppResult<()> {
    let ok = (2..=64).contains(&code.len())
        && code.starts_with(|c: char| c.is_ascii_uppercase())
        && code
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    if ok {
        Ok(())
    } else {
        Err(AppError::BadRequest(format!(
            "rule code {code:?} must be 2-64 characters of A-Z, 0-9 and _ starting with a letter"
        )))
    }
}

/// Validate a decision and return its canonical text and checksum.
fn prepare_decision(decision: &Value) -> AppResult<(String, String)> {
    let text = canonical_json(decision);
    validate_decision(&text).map_err(|e| AppError::BadRequest(e.to_string()))?;
    let checksum = sha256_hex(&text);
    Ok((text, checksum))
}

fn is_unique_violation(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .is_some_and(|d| d.is_unique_violation())
}

pub async fn create_rule(
    pool: &MySqlPool,
    actor: &str,
    input: NewRule,
) -> AppResult<rule_store::RuleRow> {
    validate_code(&input.code)?;
    if input.name.trim().is_empty() {
        return Err(AppError::BadRequest("name must not be empty".into()));
    }
    let (decision, checksum) = prepare_decision(&input.decision)?;

    let mut tx = pool.begin().await?;
    let rule_id =
        match rule_store::insert_rule(&mut tx, &input.code, &input.name, &input.description, actor)
            .await
        {
            Ok(id) => id,
            Err(e) if is_unique_violation(&e) => {
                return Err(AppError::Conflict(format!(
                    "rule {} already exists",
                    input.code
                )));
            }
            Err(e) => return Err(e.into()),
        };
    rule_store::insert_version(
        &mut tx,
        rule_id,
        1,
        &decision,
        &checksum,
        &input.change_note,
        actor,
    )
    .await?;
    if input.activate {
        rule_store::set_active_version(&mut tx, rule_id, Some(1)).await?;
    }
    audit_store::append(
        &mut tx,
        NewAuditEvent::new(actor, "RULE_CREATED", "rule", &input.code).details(json!({
            "name": input.name,
            "version": 1,
            "checksum": checksum,
            "change_note": input.change_note,
            "activated": input.activate,
        })),
    )
    .await?;
    tx.commit().await?;

    rule_store::find(pool, &input.code)
        .await?
        .ok_or_else(|| AppError::Internal(anyhow::anyhow!("rule vanished after insert")))
}

pub async fn add_version(
    pool: &MySqlPool,
    actor: &str,
    code: &str,
    input: NewVersion,
) -> AppResult<rule_store::RuleRow> {
    let (decision, checksum) = prepare_decision(&input.decision)?;

    let mut tx = pool.begin().await?;
    let rule = rule_store::lock(&mut tx, code)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("rule {code} not found")))?;
    let next = rule.latest_version.unwrap_or(0) + 1;
    rule_store::insert_version(
        &mut tx,
        rule.id,
        next,
        &decision,
        &checksum,
        &input.change_note,
        actor,
    )
    .await?;
    if input.activate {
        rule_store::set_active_version(&mut tx, rule.id, Some(next)).await?;
    }
    audit_store::append(
        &mut tx,
        NewAuditEvent::new(actor, "RULE_VERSION_CREATED", "rule", code).details(json!({
            "version": next,
            "previous_active_version": rule.active_version,
            "checksum": checksum,
            "change_note": input.change_note,
            "activated": input.activate,
        })),
    )
    .await?;
    tx.commit().await?;

    Ok(rule_store::find(pool, code).await?.expect("rule exists"))
}

/// `version = None` deactivates the rule (it stops granting benefits).
pub async fn set_active(
    pool: &MySqlPool,
    actor: &str,
    code: &str,
    version: Option<i32>,
) -> AppResult<rule_store::RuleRow> {
    let mut tx = pool.begin().await?;
    let rule = rule_store::lock(&mut tx, code)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("rule {code} not found")))?;
    if let Some(v) = version
        && (v < 1 || v > rule.latest_version.unwrap_or(0))
    {
        return Err(AppError::BadRequest(format!(
            "rule {code} has no version {v}"
        )));
    }
    rule_store::set_active_version(&mut tx, rule.id, version).await?;
    let action = if version.is_some() {
        "RULE_ACTIVATED"
    } else {
        "RULE_DEACTIVATED"
    };
    audit_store::append(
        &mut tx,
        NewAuditEvent::new(actor, action, "rule", code).details(json!({
            "from_version": rule.active_version,
            "to_version": version,
        })),
    )
    .await?;
    tx.commit().await?;
    Ok(rule_store::find(pool, code).await?.expect("rule exists"))
}

/// The two programmes from the brief, created on first start.
pub const DEFAULT_RULES: [(&str, &str, &str, &str); 2] = [
    (
        "CC_CASHBACK",
        "Credit card cashback",
        "1% cashback (capped at IDR 500,000) for customers whose credit card purchases total at least IDR 10,000,000 in the month.",
        include_str!("../../rules/CC_CASHBACK.json"),
    ),
    (
        "MORTGAGE_DEC_RATE",
        "December mortgage rate discount",
        "0.50 percentage point lower rate for customers who apply for a mortgage in December.",
        include_str!("../../rules/MORTGAGE_DEC_RATE.json"),
    ),
];

/// Seed the default rules if the rule table is empty. Safe to call on every start.
pub async fn seed_defaults(pool: &MySqlPool) -> AppResult<usize> {
    if rule_store::count(pool).await? > 0 {
        return Ok(0);
    }
    let mut created = 0;
    for (code, name, description, decision) in DEFAULT_RULES {
        let decision: Value = serde_json::from_str(decision).expect("bundled rule is valid JSON");
        let result = create_rule(
            pool,
            "system:seed",
            NewRule {
                code: code.into(),
                name: name.into(),
                description: description.into(),
                decision,
                change_note: "Initial version from the project brief".into(),
                activate: true,
            },
        )
        .await;
        match result {
            Ok(_) => created += 1,
            // Another instance seeded concurrently: fine.
            Err(AppError::Conflict(_)) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(created)
}
