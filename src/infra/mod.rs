//! Infrastructure adapters: the code that talks to the outside world
//! (database, SFTP server, Grafana Cloud). Business logic lives in `domain`
//! and never imports from here directly.

pub mod audit_store;
pub mod batch_store;
pub mod db;
pub mod loki;
pub mod rule_store;
pub mod scan_request_store;
pub mod sftp;
