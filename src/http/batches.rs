use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    error::{AppError, AppResult},
    infra::batch_store::{self, BatchRow, BenefitRow, RejectionRow},
    service::batch::ScanError,
    state::AppState,
};

#[derive(Deserialize)]
pub struct ScanQuery {
    /// `true`: run the scan in the request and return the report.
    #[serde(default)]
    wait: bool,
}

/// Trigger an SFTP scan now instead of waiting for the scheduler.
pub async fn scan(
    State(state): State<AppState>,
    Query(q): Query<ScanQuery>,
) -> AppResult<(StatusCode, Json<Value>)> {
    if q.wait {
        return match state.batches.scan().await {
            Ok(report) => Ok((
                StatusCode::OK,
                Json(serde_json::to_value(report).map_err(anyhow::Error::from)?),
            )),
            Err(ScanError::Busy) => Err(AppError::Conflict("a scan is already running".into())),
            Err(ScanError::Failed(e)) => Err(AppError::Internal(e)),
        };
    }
    if state.batches.is_scanning() {
        return Err(AppError::Conflict("a scan is already running".into()));
    }
    let batches = state.batches.clone();
    tokio::spawn(async move {
        if let Err(e) = batches.scan().await {
            tracing::warn!(error = %e, "manual scan failed");
        }
    });
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "status": "scan started" })),
    ))
}

#[derive(Deserialize)]
pub struct ListQuery {
    limit: Option<i64>,
}

#[derive(Serialize)]
pub struct BatchView {
    #[serde(flatten)]
    batch: BatchRow,
    /// `rule_versions` and `timings` as JSON objects rather than strings.
    rule_versions: Value,
    timings: Value,
    /// Derived: customers evaluated per second over the whole batch.
    customers_per_second: Option<f64>,
}

impl From<BatchRow> for BatchView {
    fn from(mut batch: BatchRow) -> Self {
        let customers_per_second = batch.finished_at.map(|end| {
            let secs = (end - batch.started_at).num_milliseconds().max(1) as f64 / 1000.0;
            (batch.customers_evaluated as f64 / secs * 10.0).round() / 10.0
        });
        let parse = |s: &str| serde_json::from_str(s).unwrap_or(Value::Null);
        let rule_versions = parse(&batch.rule_versions);
        let timings = batch
            .timings
            .take()
            .map(|t| parse(&t))
            .unwrap_or(Value::Null);
        Self {
            batch,
            rule_versions,
            timings,
            customers_per_second,
        }
    }
}

pub async fn list(
    State(state): State<AppState>,
    Query(q): Query<ListQuery>,
) -> AppResult<Json<Vec<BatchView>>> {
    let limit = q.limit.unwrap_or(20).clamp(1, 200);
    Ok(Json(
        batch_store::list(&state.db, limit)
            .await?
            .into_iter()
            .map(Into::into)
            .collect(),
    ))
}

pub async fn get(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> AppResult<Json<BatchView>> {
    batch_store::find(&state.db, &id)
        .await?
        .map(|b| Json(b.into()))
        .ok_or_else(|| AppError::NotFound(format!("batch {id} not found")))
}

pub async fn rejections(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> AppResult<Json<Vec<RejectionRow>>> {
    Ok(Json(batch_store::rejections(&state.db, &id, 1000).await?))
}

pub async fn customer_benefits(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> AppResult<Json<Vec<BenefitRow>>> {
    Ok(Json(
        batch_store::benefits_for_customer(&state.db, &id).await?,
    ))
}
