//! Application configuration, read once from environment variables at startup.
//!
//! Every setting has a sensible local default so `cargo run` works out of the
//! box against `docker compose up oceanbase`. In containers the values come from
//! `docker-compose.yml` / `.env`. Secrets (passwords, tokens) are never logged:
//! see the manual `Debug` impl on [`DatabaseConfig`].

use std::{env, fmt, net::SocketAddr, str::FromStr};

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("environment variable {name} has invalid value {value:?}: {reason}")]
    Invalid {
        name: &'static str,
        value: String,
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub struct AppConfig {
    /// Address the API's HTTP server binds to, e.g. `0.0.0.0:8080`.
    pub http_addr: SocketAddr,
    /// Address of the worker's small health/status server, e.g. `0.0.0.0:8081`.
    pub worker_http_addr: SocketAddr,
    pub database: DatabaseConfig,
    pub sftp: SftpConfig,
    pub batch: BatchConfig,
    pub loki: Option<LokiConfig>,
    /// Create the two programmes from the brief when the rule table is empty.
    pub seed_default_rules: bool,
}

#[derive(Clone)]
pub struct SftpConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    /// Pinned host key, `SHA256:...` (from `ssh-keygen -lf`). Empty = accept any.
    pub host_key_fingerprint: Option<String>,
    pub inbound_dir: String,
    pub outbound_dir: String,
    pub archive_dir: String,
}

impl fmt::Debug for SftpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SftpConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"***")
            .field("host_key_fingerprint", &self.host_key_fingerprint)
            .field("inbound_dir", &self.inbound_dir)
            .field("outbound_dir", &self.outbound_dir)
            .field("archive_dir", &self.archive_dir)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct BatchConfig {
    /// Worker: poll the inbound folder automatically on a schedule.
    pub scheduler_enabled: bool,
    /// Worker: seconds between scheduled scans.
    pub poll_interval_secs: u64,
    /// Worker: how often it looks for manual scan requests from the API.
    pub scan_request_poll_ms: u64,
    /// API: how long `POST /api/batches/scan?wait=true` waits for the worker.
    pub scan_wait_timeout_secs: u64,
    /// A file claim not renewed for this long belongs to a stopped worker and
    /// can be taken over. The owner renews it every quarter of this.
    pub claim_lease_secs: u64,
    /// Fail the whole batch if more than this share of rows is invalid.
    pub max_reject_ratio: f64,
    /// Threads used to evaluate customers.
    pub eval_workers: usize,
    /// Rows per multi-row INSERT into customer_benefits.
    pub insert_chunk_size: usize,
    /// Local scratch directory for downloads and output files.
    pub work_dir: String,
}

/// Grafana Cloud Logs (Loki) push endpoint. Absent = export disabled.
#[derive(Clone)]
pub struct LokiConfig {
    /// e.g. `https://logs-prod-020.grafana.net` (the `/loki/api/v1/push` path is added).
    pub url: String,
    /// Grafana Cloud Loki user id (a number). Empty for a local Loki without auth.
    pub user: String,
    /// Grafana Cloud access policy token with the `logs:write` scope.
    pub token: String,
    /// Value of the `env` label, e.g. `local`, `staging`.
    pub env_label: String,
}

impl fmt::Debug for LokiConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LokiConfig")
            .field("url", &self.url)
            .field("user", &self.user)
            .field("token", &"***")
            .field("env_label", &self.env_label)
            .finish()
    }
}

#[derive(Clone)]
pub struct DatabaseConfig {
    pub host: String,
    pub port: u16,
    /// OceanBase users are tenant-qualified, e.g. `root@test`.
    pub user: String,
    pub password: String,
    pub name: String,
    pub max_connections: u32,
}

// Hand-written so the password can never leak into logs via `{:?}`.
impl fmt::Debug for DatabaseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"***")
            .field("name", &self.name)
            .field("max_connections", &self.max_connections)
            .finish()
    }
}

impl AppConfig {
    /// Build the config from the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|key| env::var(key).ok())
    }

    /// Build the config from any key/value lookup. Tests pass a closure over a
    /// `HashMap` instead of mutating the real process environment.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let get = |name: &'static str, default: &str| -> String {
            lookup(name).unwrap_or_else(|| default.to_string())
        };

        let default_workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .to_string();
        let loki_url = get("LOKI_URL", "");

        Ok(Self {
            http_addr: parse("APP_HTTP_ADDR", get("APP_HTTP_ADDR", "0.0.0.0:8080"))?,
            worker_http_addr: parse("WORKER_HTTP_ADDR", get("WORKER_HTTP_ADDR", "0.0.0.0:8081"))?,
            database: DatabaseConfig {
                host: get("DB_HOST", "127.0.0.1"),
                port: parse("DB_PORT", get("DB_PORT", "2881"))?,
                user: get("DB_USER", "root@test"),
                password: get("DB_PASSWORD", ""),
                name: get("DB_NAME", "benefit_evaluator"),
                max_connections: parse("DB_MAX_CONNECTIONS", get("DB_MAX_CONNECTIONS", "10"))?,
            },
            sftp: SftpConfig {
                host: get("SFTP_HOST", "127.0.0.1"),
                port: parse("SFTP_PORT", get("SFTP_PORT", "2222"))?,
                user: get("SFTP_USER", "benefit"),
                password: get("SFTP_PASSWORD", ""),
                host_key_fingerprint: Some(get("SFTP_HOST_KEY_FINGERPRINT", ""))
                    .filter(|s| !s.is_empty()),
                inbound_dir: get("SFTP_INBOUND_DIR", "files/inbound"),
                outbound_dir: get("SFTP_OUTBOUND_DIR", "files/outbound"),
                archive_dir: get("SFTP_ARCHIVE_DIR", "files/archive"),
            },
            batch: BatchConfig {
                scheduler_enabled: parse("SCHEDULER_ENABLED", get("SCHEDULER_ENABLED", "true"))?,
                poll_interval_secs: parse("POLL_INTERVAL_SECS", get("POLL_INTERVAL_SECS", "30"))?,
                scan_request_poll_ms: parse(
                    "SCAN_REQUEST_POLL_MS",
                    get("SCAN_REQUEST_POLL_MS", "1000"),
                )?,
                scan_wait_timeout_secs: parse(
                    "SCAN_WAIT_TIMEOUT_SECS",
                    get("SCAN_WAIT_TIMEOUT_SECS", "900"),
                )?,
                claim_lease_secs: parse(
                    "BATCH_CLAIM_LEASE_SECS",
                    get("BATCH_CLAIM_LEASE_SECS", "120"),
                )?,
                max_reject_ratio: parse(
                    "BATCH_MAX_REJECT_RATIO",
                    get("BATCH_MAX_REJECT_RATIO", "0.01"),
                )?,
                eval_workers: parse("EVAL_WORKERS", get("EVAL_WORKERS", &default_workers))?,
                insert_chunk_size: parse("INSERT_CHUNK_SIZE", get("INSERT_CHUNK_SIZE", "1000"))?,
                work_dir: get(
                    "WORK_DIR",
                    &std::env::temp_dir()
                        .join("benefit-evaluator")
                        .to_string_lossy(),
                ),
            },
            loki: (!loki_url.is_empty()).then(|| LokiConfig {
                url: loki_url.trim_end_matches('/').to_string(),
                user: get("LOKI_USER", ""),
                token: get("LOKI_TOKEN", ""),
                env_label: get("LOKI_ENV_LABEL", "local"),
            }),
            seed_default_rules: parse("SEED_DEFAULT_RULES", get("SEED_DEFAULT_RULES", "true"))?,
        })
    }
}

fn parse<T>(name: &'static str, value: String) -> Result<T, ConfigError>
where
    T: FromStr,
    T::Err: fmt::Display,
{
    value.parse().map_err(|e: T::Err| ConfigError::Invalid {
        name,
        reason: e.to_string(),
        value,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |key| map.get(key).cloned()
    }

    #[test]
    fn uses_defaults_when_env_is_empty() {
        let cfg = AppConfig::from_lookup(lookup(&[])).unwrap();
        assert_eq!(cfg.http_addr.port(), 8080);
        assert_eq!(cfg.database.port, 2881);
        assert_eq!(cfg.database.user, "root@test");
        assert_eq!(cfg.worker_http_addr.port(), 8081);
        assert_eq!(cfg.batch.claim_lease_secs, 120);
        assert_eq!(cfg.batch.scan_request_poll_ms, 1000);
    }

    #[test]
    fn reads_overrides() {
        let cfg = AppConfig::from_lookup(lookup(&[
            ("APP_HTTP_ADDR", "127.0.0.1:9000"),
            ("DB_HOST", "oceanbase"),
            ("DB_MAX_CONNECTIONS", "32"),
        ]))
        .unwrap();
        assert_eq!(cfg.http_addr.to_string(), "127.0.0.1:9000");
        assert_eq!(cfg.database.host, "oceanbase");
        assert_eq!(cfg.database.max_connections, 32);
    }

    #[test]
    fn rejects_invalid_port() {
        let err = AppConfig::from_lookup(lookup(&[("DB_PORT", "not-a-number")])).unwrap_err();
        assert!(err.to_string().contains("DB_PORT"));
    }

    #[test]
    fn debug_output_hides_secrets() {
        let cfg = AppConfig::from_lookup(lookup(&[
            ("DB_PASSWORD", "s3cret-db"),
            ("SFTP_PASSWORD", "s3cret-sftp"),
            ("LOKI_URL", "https://logs.example.net"),
            ("LOKI_TOKEN", "glc_s3cret"),
        ]))
        .unwrap();
        let printed = format!("{cfg:?}");
        assert!(!printed.contains("s3cret"));
    }

    #[test]
    fn loki_is_disabled_without_url() {
        let cfg = AppConfig::from_lookup(lookup(&[])).unwrap();
        assert!(cfg.loki.is_none());
        let cfg =
            AppConfig::from_lookup(lookup(&[("LOKI_URL", "https://x.grafana.net/")])).unwrap();
        assert_eq!(cfg.loki.unwrap().url, "https://x.grafana.net");
    }
}
