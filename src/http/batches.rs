use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    domain::audit::NewAuditEvent,
    error::{AppError, AppResult},
    infra::{
        audit_store,
        batch_store::{self, BatchRow, BenefitRow, RejectionRow},
        scan_request_store::{self, ScanRequestRow},
    },
    state::AppState,
};

#[derive(Deserialize)]
pub struct ScanQuery {
    /// `true`: wait until the worker has run the scan and return its report.
    #[serde(default)]
    wait: bool,
}

/// Ask the worker to scan the SFTP inbound folder now, instead of waiting for
/// its schedule. The API does not run the batch itself: it queues a request in
/// the database and the worker picks it up within about a second.
///
/// - `202` + the request: queued (`?wait=true` also returns 202 if the worker
///   has not finished within `SCAN_WAIT_TIMEOUT_SECS`; poll the status URL).
/// - `200` + the scan report: finished (`?wait=true`).
pub async fn scan(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ScanQuery>,
) -> AppResult<(StatusCode, Json<Value>)> {
    // The header is optional here: a scan changes no business data, but we
    // still record who asked when we know it.
    let requested_by = super::actor(&headers).unwrap_or_else(|_| "anonymous".into());
    let (id, joined) = scan_request_store::request(&state.db, &requested_by).await?;
    if !joined {
        audit_store::append_now(
            &state.db,
            NewAuditEvent::new(&requested_by, "SCAN_REQUESTED", "scan_request", &id),
        )
        .await?;
    }

    if q.wait {
        let deadline = tokio::time::Instant::now() + state.scan_wait_timeout;
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let Some(row) = scan_request_store::find(&state.db, &id).await? else {
                break;
            };
            if row.status == scan_request_store::DONE {
                let mut report = parse_report(row.report.as_deref());
                report["request_id"] = json!(id);
                return Ok((StatusCode::OK, Json(report)));
            }
            if row.status == scan_request_store::FAILED {
                return Err(AppError::Internal(anyhow::anyhow!(
                    "scan request {id} failed: {}",
                    row.error.unwrap_or_default()
                )));
            }
        }
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "request_id": id,
            "status": scan_request_store::PENDING,
            "joined_existing_request": joined,
            "status_url": format!("/api/batches/scan-requests/{id}"),
        })),
    ))
}

#[derive(Serialize)]
pub struct ScanRequestView {
    #[serde(flatten)]
    request: ScanRequestRow,
    report: Value,
}

/// Where a manual scan request stands, with the report once it is done.
pub async fn scan_request(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> AppResult<Json<ScanRequestView>> {
    let request = scan_request_store::find(&state.db, &id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("scan request {id} not found")))?;
    let report = if request.is_finished() {
        parse_report(request.report.as_deref())
    } else {
        Value::Null
    };
    Ok(Json(ScanRequestView { request, report }))
}

fn parse_report(report: Option<&str>) -> Value {
    report
        .and_then(|r| serde_json::from_str(r).ok())
        .unwrap_or_else(|| json!({ "files": [] }))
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
