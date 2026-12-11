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
    /// Address the HTTP server binds to, e.g. `0.0.0.0:8080`.
    pub http_addr: SocketAddr,
    pub database: DatabaseConfig,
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

        Ok(Self {
            http_addr: parse("APP_HTTP_ADDR", get("APP_HTTP_ADDR", "0.0.0.0:8080"))?,
            database: DatabaseConfig {
                host: get("DB_HOST", "127.0.0.1"),
                port: parse("DB_PORT", get("DB_PORT", "2881"))?,
                user: get("DB_USER", "root@test"),
                password: get("DB_PASSWORD", ""),
                name: get("DB_NAME", "benefit_evaluator"),
                max_connections: parse("DB_MAX_CONNECTIONS", get("DB_MAX_CONNECTIONS", "10"))?,
            },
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
    fn debug_output_hides_password() {
        let cfg = AppConfig::from_lookup(lookup(&[("DB_PASSWORD", "s3cret")])).unwrap();
        let printed = format!("{cfg:?}");
        assert!(!printed.contains("s3cret"));
    }
}
