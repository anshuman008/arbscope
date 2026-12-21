//! Matching, pricing and the scan pipeline.
//!
//! Convention throughout: listing `a` is the Polymarket side of a pair and `b` the other venue.

pub mod engine;
pub mod evaluate;
pub mod latency;
pub mod log;
pub mod matcher;
mod pool;
pub mod registry;
pub mod scan;
pub mod store;
pub mod watch;
