//! The event log: one JSON object per line, written as things happen.
//!
//! Every reported result can be traced to the listings, terms and book levels it came from.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;

use jiff::Timestamp;
use serde::Serialize;

pub struct EventLog(Option<BufWriter<File>>);

impl EventLog {
    /// A log that discards everything.
    pub fn disabled() -> Self {
        Self(None)
    }

    /// Appends to `path`, creating it if needed.
    pub fn append(path: &Path) -> std::io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self(Some(BufWriter::new(file))))
    }

    /// Writes one event. A failed write is reported once and turns the log off: a scan is not
    /// worth aborting over it, but it must not fail silently either.
    pub fn write(&mut self, kind: &str, data: &impl Serialize) {
        let Some(out) = self.0.as_mut() else { return };
        let line = serde_json::json!({ "at": Timestamp::now(), "event": kind, "data": data });
        let result = serde_json::to_writer(&mut *out, &line)
            .map_err(std::io::Error::from)
            .and_then(|()| out.write_all(b"\n"));
        if let Err(e) = result {
            tracing::error!("event log write failed, logging stopped: {e}");
            self.0 = None;
        }
    }

    pub fn flush(&mut self) {
        if let Some(out) = self.0.as_mut()
            && let Err(e) = out.flush()
        {
            tracing::error!("event log flush failed: {e}");
        }
    }
}

impl Drop for EventLog {
    fn drop(&mut self) {
        self.flush();
    }
}
