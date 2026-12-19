//! HTTP layer: routing and request/response mapping only.

mod audit;
mod batches;
mod evaluate;
mod health;
mod rules;
mod worker;

pub use worker::{WorkerState, worker_router};

use axum::{
    Router,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use tower_http::trace::TraceLayer;

use crate::{error::AppError, state::AppState};

/// Build the API's Axum router. Shared by `main` and the integration tests.
pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route("/rules", get(rules::list).post(rules::create))
        .route("/rules/{code}", get(rules::get))
        .route("/rules/{code}/versions", post(rules::add_version))
        .route("/rules/{code}/versions/{version}", get(rules::get_version))
        .route("/rules/{code}/activate", post(rules::activate))
        .route("/rules/{code}/deactivate", post(rules::deactivate))
        .route("/evaluate", post(evaluate::preview))
        .route("/batches", get(batches::list))
        .route("/batches/scan", post(batches::scan))
        .route("/batches/scan-requests/{id}", get(batches::scan_request))
        .route("/batches/{id}", get(batches::get))
        .route("/batches/{id}/rejections", get(batches::rejections))
        .route("/customers/{id}/benefits", get(batches::customer_benefits))
        .route("/audit", get(audit::list))
        .route("/audit/verify", get(audit::verify))
        .route("/audit/export", get(audit::export_status));

    Router::new()
        .route("/health/live", get(health::live))
        .route("/health/ready", get(health::ready))
        .nest("/api", api)
        .fallback(|| async { (StatusCode::NOT_FOUND, "not found") })
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

/// Who is making a change. A real deployment takes this from the
/// authenticated identity (OIDC token / mTLS); the prototype uses a header so
/// every audit event still names a person.
pub(crate) fn actor(headers: &HeaderMap) -> Result<String, AppError> {
    let actor = headers
        .get("x-actor")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or_default();
    if actor.is_empty() || actor.len() > 100 {
        return Err(AppError::BadRequest(
            "header X-Actor (who is making this change, 1-100 characters) is required".into(),
        ));
    }
    Ok(actor.to_string())
}
