//! Liveness and readiness probes.
//!
//! - `GET /health/live`: the process is up. Never touches dependencies.
//! - `GET /health/ready`: the service can do real work (database reachable).

use std::time::Duration;

use axum::{Json, extract::State, http::StatusCode};
use serde::Serialize;
use sqlx::MySqlPool;

use crate::{infra::db, state::AppState};

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    database: Option<&'static str>,
}

pub async fn live() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        database: None,
    })
}

pub async fn ready(State(state): State<AppState>) -> (StatusCode, Json<HealthResponse>) {
    readiness(&state.db).await
}

/// Shared by the API and the worker: ready when the database answers.
pub async fn readiness(pool: &MySqlPool) -> (StatusCode, Json<HealthResponse>) {
    let ping = tokio::time::timeout(Duration::from_secs(2), db::ping(pool)).await;

    match ping {
        Ok(Ok(())) => (
            StatusCode::OK,
            Json(HealthResponse {
                status: "ready",
                database: Some("up"),
            }),
        ),
        Ok(Err(err)) => {
            tracing::warn!(error = %err, "readiness check: database unavailable");
            not_ready()
        }
        Err(_) => {
            tracing::warn!("readiness check: database ping timed out");
            not_ready()
        }
    }
}

fn not_ready() -> (StatusCode, Json<HealthResponse>) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(HealthResponse {
            status: "not_ready",
            database: Some("down"),
        }),
    )
}
