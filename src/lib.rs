//! Batched Customer Benefit Evaluator.
//!
//! Layering (dependencies only point downwards):
//!
//! ```text
//! http      -> routing, JSON in/out
//! service   -> use cases (rule management, batch pipeline, audit export)
//! domain    -> business logic (rules, evaluation, aggregation, audit chain), no I/O
//! infra     -> OceanBase, SFTP, Grafana Cloud adapters
//! ```

pub mod config;
pub mod domain;
pub mod error;
pub mod http;
pub mod infra;
pub mod service;
pub mod state;
pub mod testdata;
