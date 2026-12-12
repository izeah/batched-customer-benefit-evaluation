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

/// Apply pending migrations from `migrations/` (embedded at compile time).
///
/// Locking is off: sqlx's MySQL migrator takes `GET_LOCK()`, which is not
/// something to rely on across MySQL-compatible engines. One instance runs
/// migrations at startup, which is enough for this deployment.
pub async fn migrate(pool: &MySqlPool) -> Result<(), sqlx::migrate::MigrateError> {
    let mut migrator = sqlx::migrate!("./migrations");
    migrator.set_locking(false);
    migrator.run(pool).await
}

/// Wait until the database answers (OceanBase can take minutes on first boot).
pub async fn wait_until_ready(pool: &MySqlPool, timeout: Duration) -> Result<(), sqlx::Error> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match ping(pool).await {
            Ok(()) => return Ok(()),
            Err(e) if tokio::time::Instant::now() >= deadline => return Err(e),
            Err(e) => {
                tracing::info!(error = %e, "waiting for database");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
}
