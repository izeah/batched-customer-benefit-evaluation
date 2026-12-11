//! Batched Customer Benefit Evaluator.
//!
//! Layering (dependencies only point downwards):
//!
//! ```text
//! http      -> routing, JSON in/out
//! domain    -> business logic (rules, evaluation), no I/O
//! infra     -> OceanBase, SFTP, Grafana Cloud adapters
//! ```

pub mod config;
pub mod domain;
pub mod http;
pub mod infra;
pub mod state;
