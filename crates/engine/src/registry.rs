//! The registry: pairs a person reviewed, for venues that do not say what they mirror.
//!
//! Each entry records what the reviewer compared (both rules hashes) and concluded (outcome
//! mapping, coupling). An entry is only honoured while both listings' rules still hash to
//! what was reviewed. Files are strict: an unknown field is an error, not a silent no-op.

use std::collections::HashSet;
use std::path::Path;

use arbscope_core::rules::CANONICALIZATION_VERSION;
use arbscope_core::settlement::{Coupling, OutcomeMapping};
use arbscope_venues::VenueId;
use jiff::civil::Date;
use serde::{Deserialize, Serialize};

use crate::matcher::Review;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    /// The venue paired with Polymarket.
    pub venue: VenueId,
    /// That venue's market id.
    pub market: String,
    /// The event the market is an outcome of, where the venue keeps the rules on the event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    /// Polymarket condition id.
    pub polymarket: String,
    /// How the venue's outcomes line up with Polymarket's.
    pub mapping: OutcomeMapping,
    pub coupling: Coupling,
    pub rules_hash_polymarket: String,
    pub rules_hash_venue: String,
    /// Each market's title as reviewed. An event's outcome markets can share one rules text;
    /// the titles say which outcome was compared with which.
    pub title_polymarket: String,
    pub title_venue: String,
    /// Version of the rules canonicalisation the hashes were made with.
    pub canonicalization: u32,
    pub reviewer: String,
    /// Date of the review, `YYYY-MM-DD`.
    pub reviewed: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
}

impl Entry {
    pub fn review(&self) -> Review {
        Review {
            mapping: self.mapping,
            coupling: self.coupling,
            rules_hash_a: self.rules_hash_polymarket.clone(),
            rules_hash_b: self.rules_hash_venue.clone(),
            titles: Some([self.title_polymarket.clone(), self.title_venue.clone()]),
        }
    }

    fn validate(&self) -> Result<(), String> {
        let hash = |h: &str| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit());
        if self.venue == VenueId::Polymarket {
            return Err("venue must be the one paired with Polymarket".into());
        }
        if self.market.trim().is_empty() || self.polymarket.trim().is_empty() {
            return Err("market and polymarket ids must not be empty".into());
        }
        if !hash(&self.rules_hash_polymarket) || !hash(&self.rules_hash_venue) {
            return Err("rules hashes must be 64 hex characters".into());
        }
        if self.canonicalization != CANONICALIZATION_VERSION {
            return Err(format!(
                "hashes were made with canonicalisation {}, this build uses {CANONICALIZATION_VERSION}: review again",
                self.canonicalization
            ));
        }
        if self.title_polymarket.trim().is_empty() || self.title_venue.trim().is_empty() {
            return Err("both titles must be recorded".into());
        }
        if self.reviewer.trim().is_empty() {
            return Err("reviewer must be named".into());
        }
        if Date::strptime("%Y-%m-%d", &self.reviewed).is_err() {
            return Err(format!(
                "reviewed date {:?} is not YYYY-MM-DD",
                self.reviewed
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistryFile {
    #[serde(default)]
    pub pair: Vec<Entry>,
}

#[derive(Debug)]
pub enum RegistryError {
    Read {
        path: String,
        source: std::io::Error,
    },
    Invalid {
        path: String,
        reason: String,
    },
}

impl std::fmt::Display for RegistryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read { path, source } => write!(f, "{path}: {source}"),
            Self::Invalid { path, reason } => write!(f, "{path}: {reason}"),
        }
    }
}

impl std::error::Error for RegistryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Read { source, .. } => Some(source),
            Self::Invalid { .. } => None,
        }
    }
}

/// Parses one registry file's text.
pub fn parse(text: &str) -> Result<Vec<Entry>, String> {
    let file: RegistryFile = toml::from_str(text).map_err(|e| e.to_string())?;
    for (index, entry) in file.pair.iter().enumerate() {
        entry.validate().map_err(|why| {
            format!(
                "pair {} ({} {}): {why}",
                index + 1,
                entry.venue.slug(),
                entry.market
            )
        })?;
    }
    Ok(file.pair)
}

/// Loads every `*.toml` in `dir`, in name order. A missing directory is an empty registry.
pub fn load_dir(dir: &Path) -> Result<Vec<Entry>, RegistryError> {
    let read = |path: &Path, source| RegistryError::Read {
        path: path.display().to_string(),
        source,
    };
    let listing = match std::fs::read_dir(dir) {
        Ok(listing) => listing,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(read(dir, e)),
    };
    let mut paths = Vec::new();
    for item in listing {
        let path = item.map_err(|e| read(dir, e))?.path();
        if path.extension().is_some_and(|ext| ext == "toml") {
            paths.push(path);
        }
    }
    paths.sort();
    let mut entries = Vec::new();
    let mut seen = HashSet::new();
    for path in paths {
        let text = std::fs::read_to_string(&path).map_err(|e| read(&path, e))?;
        let invalid = |reason| RegistryError::Invalid {
            path: path.display().to_string(),
            reason,
        };
        for entry in parse(&text).map_err(invalid)? {
            let key = (
                entry.venue,
                entry.market.clone(),
                entry.polymarket.to_lowercase(),
            );
            if !seen.insert(key) {
                return Err(invalid(format!(
                    "{} {} is paired with {} more than once",
                    entry.venue.slug(),
                    entry.market,
                    entry.polymarket
                )));
            }
            entries.push(entry);
        }
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "b28f4addff8da3913742448b9ebc7dd5d88c5d3967e8da52dad6c1d3cf579937";

    fn entry(extra: &str) -> String {
        format!(
            r#"[[pair]]
venue = "opinion"
market = "6814"
event = "380"
polymarket = "0xabc"
mapping = "same"
coupling = "equivalent_rules"
rules_hash_polymarket = "{HASH}"
rules_hash_venue = "{HASH}"
title_polymarket = "Will A win?"
title_venue = "Winner: A"
canonicalization = {CANONICALIZATION_VERSION}
reviewer = "someone"
reviewed = "2026-12-15"
{extra}"#
        )
    }

    #[test]
    fn parses_and_round_trips() {
        let entries = parse(&entry("evidence = [\"https://example.com\"]\nnote = \"n\"")).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].venue, VenueId::Opinion);
        assert_eq!(entries[0].review().mapping, OutcomeMapping::Same);
        let text = toml::to_string(&RegistryFile {
            pair: entries.clone(),
        })
        .unwrap();
        assert_eq!(parse(&text).unwrap(), entries);
    }

    #[test]
    fn rejects_what_it_does_not_understand() {
        assert!(
            parse(&entry("surprise = 1"))
                .unwrap_err()
                .contains("surprise")
        );
        let bad = |from: &str, to: &str| parse(&entry("").replace(from, to)).unwrap_err();
        assert!(bad("venue = \"opinion\"", "venue = \"polymarket\"").contains("venue"));
        assert!(
            bad(
                &format!("canonicalization = {CANONICALIZATION_VERSION}"),
                "canonicalization = 0"
            )
            .contains("review again")
        );
        assert!(bad("reviewed = \"2026-12-15\"", "reviewed = \"yesterday\"").contains("YYYY"));
        assert!(bad("reviewer = \"someone\"", "reviewer = \" \"").contains("reviewer"));
        assert!(
            bad(
                &format!("rules_hash_venue = \"{HASH}\""),
                "rules_hash_venue = \"abc\""
            )
            .contains("64 hex")
        );
        assert!(bad("mapping = \"same\"", "mapping = \"sideways\"").contains("sideways"));
    }
}
