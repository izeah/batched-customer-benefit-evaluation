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
/// something to rely on across MySQL-compatible engines. So exactly one
/// process migrates: the one-shot `benefit-evaluator migrate` (the `migrate`
/// service in docker-compose). The API and the worker only wait for it, see
/// [`wait_for_schema`].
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

/// Wait until every migration embedded in this binary has been applied, so
/// the API and the worker never start against an old schema. They do not
/// migrate themselves: that is the `migrate` command's job.
pub async fn wait_for_schema(pool: &MySqlPool, timeout: Duration) -> anyhow::Result<()> {
    let expected: Vec<i64> = sqlx::migrate!("./migrations")
        .iter()
        .filter(|m| m.migration_type.is_up_migration())
        .map(|m| m.version)
        .collect();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let applied: Result<Vec<(i64,)>, _> =
            sqlx::query_as("SELECT version FROM _sqlx_migrations WHERE success = 1")
                .fetch_all(pool)
                .await;
        let missing: Vec<i64> = match &applied {
            Ok(rows) => expected
                .iter()
                .copied()
                .filter(|v| !rows.iter().any(|(a,)| a == v))
                .collect(),
            Err(_) => expected.clone(),
        };
        if missing.is_empty() {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!(
                "database schema is not up to date (missing migrations {missing:?}); run `benefit-evaluator migrate` first"
            );
        }
        tracing::info!(
            ?missing,
            "waiting for database migrations (`benefit-evaluator migrate`)"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}
