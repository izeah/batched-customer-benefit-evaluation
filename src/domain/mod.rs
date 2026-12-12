//! Domain layer: pure business logic with no I/O.
//!
//! - [`period`]: the month a batch covers
//! - [`customer`]: inbound event rows, validation, per-customer monthly aggregation
//! - [`evaluation`]: compiled rule sets (Zen Engine) and the benefit contract
//! - [`audit`]: audit event model and the tamper-evident hash chain
//!
//! Nothing here talks to the database, SFTP or the network, so it is fast to
//! unit test and easy to reason about.

pub mod audit;
pub mod customer;
pub mod evaluation;
pub mod period;
