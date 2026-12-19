//! The worker's own small HTTP server: health probes for Docker/Kubernetes and
//! a status page. It is not the business API and is not published outside the
//! container network.

use axum::{Json, Router, extract::State, http::StatusCode, routing::get};
use sqlx::MySqlPool;

use super::health;
use crate::service::worker::{SharedWorkerStatus, WorkerStatus};

#[derive(Clone)]
pub struct WorkerState {
    pub db: MySqlPool,
    pub status: SharedWorkerStatus,
}

pub fn worker_router(state: WorkerState) -> Router {
    Router::new()
        .route("/health/live", get(health::live))
        .route("/health/ready", get(ready))
        .route("/status", get(status))
        .fallback(|| async { (StatusCode::NOT_FOUND, "not found") })
        .with_state(state)
}

async fn ready(State(state): State<WorkerState>) -> (StatusCode, Json<health::HealthResponse>) {
    health::readiness(&state.db).await
}

async fn status(State(state): State<WorkerState>) -> Json<WorkerStatus> {
    Json(state.status.lock().await.clone())
}
