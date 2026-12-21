//! Fixed storage, no sampling or sorting on the event loop.
use serde::{Serialize, Serializer};

#[derive(Clone, Debug, Default)]
pub struct Latency {
    bins: [u64; 32],
    max_us: u64,
    clock_errors: u64,
}

impl Latency {
    pub(crate) fn record(&mut self, nanos: i128) {
        let Ok(ns) = u64::try_from(nanos) else {
            self.clock_errors += 1;
            return;
        };
        let us = ns.div_ceil(1_000);
        self.max_us = self.max_us.max(us);
        let bin = us.max(1).ilog2() + u32::from(!us.max(1).is_power_of_two());
        self.bins[bin.min(31) as usize] += 1;
    }
}

#[derive(Serialize)]
struct Report {
    samples: u64,
    clock_errors: u64,
    p50_us: Option<u64>,
    p95_us: Option<u64>,
    p99_us: Option<u64>,
    max_us: Option<u64>,
}

impl Serialize for Latency {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let samples = self.bins.iter().sum::<u64>();
        let upper = |pct: u64| {
            let mut rank = (samples * pct).div_ceil(100);
            for (i, count) in self.bins.iter().enumerate() {
                if rank > 0 && rank <= *count {
                    return Some(if i == 31 { self.max_us } else { 1 << i });
                }
                rank -= count;
            }
            None
        };
        Report {
            samples,
            clock_errors: self.clock_errors,
            p50_us: upper(50),
            p95_us: upper(95),
            p99_us: upper(99),
            max_us: (samples > 0).then_some(self.max_us),
        }
        .serialize(serializer)
    }
}

#[test]
fn bounds_and_clock_errors() {
    let mut h = Latency::default();
    h.record(-1);
    let empty = serde_json::to_value(&h).unwrap();
    assert!(empty["p99_us"].is_null());
    assert_eq!(empty["clock_errors"], 1);
    for _ in 0..95 {
        h.record(2_000);
    }
    for _ in 0..4 {
        h.record(2_001);
    }
    h.record(5_000_000_000_000);
    let j = serde_json::to_value(&h).unwrap();
    assert_eq!(j["samples"], 100);
    assert_eq!(j["p95_us"], 2);
    assert_eq!(j["p99_us"], 4);
    assert_eq!(j["max_us"], 5_000_000_000_u64);
}
