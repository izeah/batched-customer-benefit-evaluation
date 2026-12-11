//! Shared application state handed to every HTTP handler.

use sqlx::MySqlPool;

/// Cloned once per request by Axum, so every field must be cheap to clone.
/// `MySqlPool` is an `Arc` internally, so cloning it only bumps a counter.
#[derive(Clone)]
pub struct AppState {
    pub db: MySqlPool,
}
