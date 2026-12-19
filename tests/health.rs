//! HTTP-level tests for the health endpoints. They run without a database:
//! the pool points at a closed port, so readiness must report 503.

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use std::time::Duration;

use benefit_evaluator::{
    config::AppConfig,
    http::{self, WorkerState},
    infra::db,
    state::AppState,
};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

fn app_without_database() -> axum::Router {
    let config = AppConfig::from_lookup(|key| match key {
        "DB_HOST" => Some("127.0.0.1".into()),
        "DB_PORT" => Some("1".into()), // nothing listens here
        _ => None,
    })
    .unwrap();
    let pool = db::connect_lazy(&config.database);
    http::router(AppState::new(pool, Duration::from_secs(1)))
}

fn worker_without_database() -> axum::Router {
    let config = AppConfig::from_lookup(|key| match key {
        "DB_HOST" => Some("127.0.0.1".into()),
        "DB_PORT" => Some("1".into()),
        _ => None,
    })
    .unwrap();
    http::worker_router(WorkerState {
        db: db::connect_lazy(&config.database),
        status: Default::default(),
    })
}

async fn get(app: axum::Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn live_is_ok_without_database() {
    let (status, body) = get(app_without_database(), "/health/live").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");
}

#[tokio::test]
async fn ready_is_503_when_database_is_down() {
    let (status, body) = get(app_without_database(), "/health/ready").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["database"], "down");
}

#[tokio::test]
async fn unknown_route_is_404() {
    let response = app_without_database()
        .oneshot(Request::get("/nope").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn worker_health_and_status_endpoints() {
    let (status, body) = get(worker_without_database(), "/health/live").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");

    let (status, _) = get(worker_without_database(), "/health/ready").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    let (status, body) = get(worker_without_database(), "/status").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["scanning"], false);
    assert_eq!(body["scans"], 0);
}

#[tokio::test]
async fn api_has_no_worker_routes() {
    // The worker status page lives on the worker only.
    let response = app_without_database()
        .oneshot(Request::get("/status").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
