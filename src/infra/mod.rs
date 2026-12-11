//! Infrastructure adapters: the code that talks to the outside world
//! (database, SFTP server, Grafana Cloud). Business logic lives in `domain`
//! and never imports from here directly.

pub mod db;
