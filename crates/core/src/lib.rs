//! Pure pricing core for arbscope.
//!
//! Nothing here performs I/O, reads a clock or spawns a task. Given order books, market terms
//! and match evidence, it decides whether two listings may be compared and how much profit a
//! taker could have locked in. See `docs/DESIGN.md`.
//!
//! Every profit this crate reports is conditional on simultaneous fills, coupled settlement and
//! collateral trading at par. It is never "risk-free".

pub mod fees;
pub mod model;
pub mod rules;
pub mod settlement;
pub mod sizing;
pub mod terms;
