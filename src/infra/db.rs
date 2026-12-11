//! OceanBase connection pool.
//!
//! OceanBase (MySQL mode) speaks the MySQL wire protocol, so we use sqlx's
//! MySQL driver unchanged.

use std::time::Duration;

use sqlx::{
    MySqlPool,
    mysql::{MySqlConnectOptions, MySqlPoolOptions, MySqlSslMode},
};

use crate::config::DatabaseConfig;

/// Create a pool that connects lazily.
///
/// The service starts even while OceanBase is still bootstrapping (that takes
/// a few minutes on first boot). `/health/ready` reports 503 until the
/// database answers, so Docker and load balancers know when to send traffic.
pub fn connect_lazy(cfg: &DatabaseConfig) -> MySqlPool {
    let options = MySqlConnectOptions::new()
        .host(&cfg.host)
        .port(cfg.port)
        .username(&cfg.user)
        .password(&cfg.password)
        .database(&cfg.name)
        // Local docker network only. A production deployment would enable a
        // TLS feature on sqlx and use `MySqlSslMode::VerifyIdentity`.
        .ssl_mode(MySqlSslMode::Disabled);

    MySqlPoolOptions::new()
        .max_connections(cfg.max_connections)
        .acquire_timeout(Duration::from_secs(3))
        .connect_lazy_with(options)
}

/// Cheap round trip used by the readiness probe.
pub async fn ping(pool: &MySqlPool) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT 1").execute(pool).await.map(|_| ())
}
