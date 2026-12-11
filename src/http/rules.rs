use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    error::{AppError, AppResult},
    infra::rule_store::{self, RuleRow, VersionSummary},
    service::rules::{self, NewRule, NewVersion},
    state::AppState,
};

use super::actor;

#[derive(Serialize)]
pub struct RuleDetail {
    #[serde(flatten)]
    rule: RuleRow,
    versions: Vec<VersionSummary>,
}

pub async fn list(State(state): State<AppState>) -> AppResult<Json<Vec<RuleRow>>> {
    Ok(Json(rule_store::list(&state.db).await?))
}

pub async fn get(
    State(state): State<AppState>,
    Path(code): Path<String>,
) -> AppResult<Json<RuleDetail>> {
    let rule = rule_store::find(&state.db, &code)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("rule {code} not found")))?;
    let versions = rule_store::versions(&state.db, rule.id).await?;
    Ok(Json(RuleDetail { rule, versions }))
}

#[derive(Serialize)]
pub struct VersionDetail {
    code: String,
    version: i32,
    checksum: String,
    change_note: String,
    created_by: String,
    created_at: chrono::DateTime<chrono::Utc>,
    decision: Value,
}

pub async fn get_version(
    State(state): State<AppState>,
    Path((code, version)): Path<(String, i32)>,
) -> AppResult<Json<VersionDetail>> {
    let rule = rule_store::find(&state.db, &code)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("rule {code} not found")))?;
    let v = rule_store::version(&state.db, rule.id, version)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("rule {code} has no version {version}")))?;
    Ok(Json(VersionDetail {
        code,
        version: v.version,
        checksum: v.checksum,
        change_note: v.change_note,
        created_by: v.created_by,
        created_at: v.created_at,
        decision: serde_json::from_str(&v.decision_json).map_err(anyhow::Error::from)?,
    }))
}

pub async fn create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<NewRule>,
) -> AppResult<(StatusCode, Json<RuleRow>)> {
    let actor = actor(&headers)?;
    let rule = rules::create_rule(&state.db, &actor, input).await?;
    state.active_rules.invalidate().await;
    Ok((StatusCode::CREATED, Json(rule)))
}

pub async fn add_version(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(code): Path<String>,
    Json(input): Json<NewVersion>,
) -> AppResult<(StatusCode, Json<RuleRow>)> {
    let actor = actor(&headers)?;
    let rule = rules::add_version(&state.db, &actor, &code, input).await?;
    state.active_rules.invalidate().await;
    Ok((StatusCode::CREATED, Json(rule)))
}

#[derive(Deserialize)]
pub struct ActivateBody {
    version: i32,
}

pub async fn activate(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(code): Path<String>,
    Json(body): Json<ActivateBody>,
) -> AppResult<Json<RuleRow>> {
    let actor = actor(&headers)?;
    let rule = rules::set_active(&state.db, &actor, &code, Some(body.version)).await?;
    state.active_rules.invalidate().await;
    Ok(Json(rule))
}

pub async fn deactivate(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(code): Path<String>,
) -> AppResult<Json<RuleRow>> {
    let actor = actor(&headers)?;
    let rule = rules::set_active(&state.db, &actor, &code, None).await?;
    state.active_rules.invalidate().await;
    Ok(Json(rule))
}
