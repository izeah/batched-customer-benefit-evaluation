use axum::{
    Json,
    extract::{Query, State},
};
use serde::Deserialize;

use crate::{
    domain::audit::{AuditRecord, ChainVerification},
    error::AppResult,
    infra::audit_store::{self, AuditFilter},
    service::audit_export::ExportStatus,
    state::AppState,
};

#[derive(Deserialize)]
pub struct AuditQuery {
    batch_id: Option<String>,
    entity_type: Option<String>,
    entity_id: Option<String>,
    after_id: Option<i64>,
    limit: Option<i64>,
}

pub async fn list(
    State(state): State<AppState>,
    Query(q): Query<AuditQuery>,
) -> AppResult<Json<Vec<AuditRecord>>> {
    let filter = AuditFilter {
        batch_id: q.batch_id,
        entity_type: q.entity_type,
        entity_id: q.entity_id,
        after_id: q.after_id,
        limit: q.limit.unwrap_or(100).clamp(1, 1000),
    };
    Ok(Json(audit_store::list(&state.db, &filter).await?))
}

/// Recompute the whole hash chain and report the first broken link, if any.
pub async fn verify(State(state): State<AppState>) -> AppResult<Json<ChainVerification>> {
    Ok(Json(audit_store::verify_chain(&state.db).await?))
}

pub async fn export_status(State(state): State<AppState>) -> Json<ExportStatus> {
    Json(state.export_status.lock().await.clone())
}
