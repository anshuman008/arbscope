//! Read-only market data adapters.
//!
//! Each adapter turns a venue's public data into the same three things: a [`Listing`] (what the
//! market is, how it settles, what an order costs), a [`BookSnapshot`] (the asks of both
//! outcomes) and nothing else. No adapter can sign, place or cancel anything.

pub mod de;
pub mod http;
pub mod limitless;
pub mod limitless_stream;
pub mod opinion;
pub mod polymarket;
pub mod polymarket_stream;
pub mod predict;
pub mod predict_stream;
pub mod stream;
pub mod world;

use arbscope_core::model::Ladder;
use arbscope_core::settlement::SettlementSpec;
use arbscope_core::terms::MarketTerms;
use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub use http::VenueError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VenueId {
    Polymarket,
    Predict,
    Opinion,
    Limitless,
    World,
}

impl VenueId {
    pub fn short(self) -> &'static str {
        match self {
            VenueId::Polymarket => "PM",
            VenueId::Predict => "PF",
            VenueId::Opinion => "OP",
            VenueId::Limitless => "LM",
            VenueId::World => "WD",
        }
    }

    /// The name used in registry files and on the command line.
    pub fn slug(self) -> &'static str {
        match self {
            VenueId::Polymarket => "polymarket",
            VenueId::Predict => "predict",
            VenueId::Opinion => "opinion",
            VenueId::Limitless => "limitless",
            VenueId::World => "world",
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            VenueId::Polymarket => "Polymarket",
            VenueId::Predict => "Predict.fun",
            VenueId::Opinion => "Opinion",
            VenueId::Limitless => "Limitless",
            VenueId::World => "World",
        }
    }

    /// Whether the venue's published book is a firm offer. World shows one indicative quote
    /// per outcome; the price an order gets is set when it is requested.
    pub fn firm_quotes(self) -> bool {
        self != VenueId::World
    }

    /// The step order sizes move in, where the venue trades only whole contracts.
    pub fn size_increment(self) -> Option<Decimal> {
        (self == VenueId::World).then_some(Decimal::ONE)
    }
}

/// What an order on this market costs, or why that is not known.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Terms {
    Known(MarketTerms),
    /// A listing with unknown terms is never priced.
    Unknown {
        reason: String,
    },
}

/// One market on one venue.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listing {
    pub venue: VenueId,
    /// The venue's own identifier: a condition id on Polymarket, a market id on Predict.fun.
    pub id: String,
    pub title: String,
    pub url: Option<String>,
    /// Outcome labels. `BookSnapshot::asks` uses the same order.
    pub outcomes: [String; 2],
    /// Other names the venue itself gives each outcome (a team's name beside its
    /// abbreviation). Used only to line outcomes up across venues.
    pub aliases: [Vec<String>; 2],
    /// The venue says it is accepting orders.
    pub tradable: bool,
    pub settlement: SettlementSpec,
    /// Canonical rules text, kept so a reviewer can read what was hashed.
    pub rules: String,
    pub terms: Terms,
    pub volume_24h: Option<Decimal>,
    /// What to ask the venue's book endpoint for, one entry per outcome or a single market id.
    pub book_keys: Vec<String>,
    /// Set when the venue's own structured data shows the market is a price window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<PriceWindow>,
    /// What the venue calls this market within its event, where it lists an event's outcomes
    /// under one heading ("2027 Champion" → "New York Knicks") instead of as questions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_name: Option<String>,
}

/// A market asking whether a price feed reads at least as high at `closes` as it did at
/// `opens`. Two venues' markets with the same window ask the same question, however each
/// words it. An adapter fills this in only from structured fields (feed, times) and only
/// after checking the venue's rules say "at least", never from a title.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PriceWindow {
    /// The feed both readings come from, e.g. `chainlink:btc-usd:twap60`.
    pub feed: String,
    /// Unix seconds.
    pub opens: i64,
    pub closes: i64,
}

impl PriceWindow {
    /// `None` unless the window is a positive length.
    pub fn new(feed: String, opens: i64, closes: i64) -> Option<Self> {
        (opens > 0 && closes > opens).then_some(Self {
            feed,
            opens,
            closes,
        })
    }
}

/// The feed name for a Chainlink 60-second TWAP stream page
/// (`https://data.chain.link/streams/btc-usd-twap-60s-streams`).
pub fn chainlink_twap_feed(stream_url: &str) -> Option<String> {
    let pair = stream_url
        .trim()
        .trim_end_matches('/')
        .strip_prefix("https://data.chain.link/streams/")?
        .strip_suffix("-twap-60s-streams")?;
    let simple = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric());
    let (base, quote) = pair.split_once('-')?;
    (simple(base) && simple(quote)).then(|| format!("chainlink:{}:twap60", pair.to_lowercase()))
}

/// The asks of both outcomes of one listing, observed together.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookSnapshot {
    /// Indexed like [`Listing::outcomes`].
    pub asks: [Ladder; 2],
    /// The venue's timestamp for the book, when it sends one.
    pub venue_time: Option<Timestamp>,
    /// When the response carrying it arrived here.
    pub received: Timestamp,
}

/// Venue-supplied text made safe to show and store: control characters (which include
/// terminal escape sequences) and text-direction overrides are dropped, and any whitespace
/// becomes a plain space.
pub fn safe_text(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_whitespace() { ' ' } else { c })
        .filter(|c| {
            !c.is_control()
                && !matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        })
        .collect()
}

impl Listing {
    /// The listing with every piece of venue text passed through [`safe_text`]. Adapters
    /// call this once, where a listing is built, so nothing downstream handles raw text.
    /// The rules hash is made from the raw canonical text and is not affected.
    pub fn made_safe(mut self) -> Self {
        self.id = safe_text(&self.id);
        for key in &mut self.book_keys {
            *key = safe_text(key);
        }
        if let Terms::Known(terms) = &mut self.terms {
            terms.collateral = safe_text(&terms.collateral);
        }
        self.title = safe_text(&self.title);
        self.outcome_name = self.outcome_name.map(|name| safe_text(&name));
        self.url = self.url.map(|url| safe_text(&url));
        self.rules = safe_text(&self.rules);
        if let Some(window) = &mut self.window {
            window.feed = safe_text(&window.feed);
        }
        for outcome in &mut self.outcomes {
            *outcome = safe_text(outcome);
        }
        for alias in self.aliases.iter_mut().flatten() {
            *alias = safe_text(alias);
        }
        self
    }

    /// Whether outcome `index` goes by `name`, as its label or an alias.
    pub fn outcome_is(&self, index: usize, name: &str) -> bool {
        same_label(&self.outcomes[index], name)
            || self.aliases[index].iter().any(|a| same_label(a, name))
    }

    /// Every name of outcome `index`: the label first, then aliases.
    pub fn names(&self, index: usize) -> impl Iterator<Item = &str> {
        std::iter::once(self.outcomes[index].as_str())
            .chain(self.aliases[index].iter().map(String::as_str))
    }
}

/// Whether `text` begins with `parts[0]` and goes on with each later part in turn, with only
/// a short run holding no full stop (a date, a name) between one part and the next. Used to
/// recognise a rule a venue writes from a fixed template, so that the outcome, the comparison
/// and the two readings are known to belong to one sentence.
pub(crate) fn follows_template(text: &str, parts: &[&str]) -> bool {
    const LONGEST_GAP: usize = 60;
    let Some((first, later)) = parts.split_first() else {
        return false;
    };
    let Some(mut rest) = text.strip_prefix(first) else {
        return false;
    };
    for part in later {
        let Some(at) = rest.find(part) else {
            return false;
        };
        let gap = &rest[..at];
        if gap.len() > LONGEST_GAP || gap.contains('.') {
            return false;
        }
        rest = &rest[at + part.len()..];
    }
    true
}

/// Outcome labels compare without case or surrounding space.
pub fn same_label(a: &str, b: &str) -> bool {
    a.trim().eq_ignore_ascii_case(b.trim())
}
