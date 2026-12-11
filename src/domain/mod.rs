//! Domain layer: pure business logic with no I/O.
//!
//! Planned modules (see README "Timeline"):
//! - `rules`: benefit rule definitions and their immutable versions (Day 2)
//! - `evaluation`: turning a customer's monthly aggregate into benefits via
//!   Zen Engine decisions (Day 3)
//! - `customer`: the monthly customer aggregate built from the inbound file (Day 4)
//!
//! Keeping this layer free of database and network code makes it fast to unit
//! test and easy to explain in review.
