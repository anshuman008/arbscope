//! World (world.xyz): a request-for-quote market on Solana settling in CASH.
//!
//! Only the official API is used, and it needs a key (`x-api-key`); without one the venue is
//! left out. World has no resting order book. Its "orderbook" is one indicative bid and ask
//! per outcome from whichever maker answered last, and the price an order really gets is
//! fixed only when the order is requested. Every World price here is therefore marked as
//! indicative, and nothing this crate does asks World for an order.
//!
//! World does not say which markets copy another venue's. Its recurring price markets carry
//! structured rules (feed, open time, close time), which is enough to recognise the same
//! window elsewhere; anything else needs a reviewed registry entry.

use arbscope_core::fees::{FeeModel, FeeProvenance};
use arbscope_core::model::{Ladder, Level};
use arbscope_core::rules;
use arbscope_core::settlement::{SettlementSpec, Structure};
use arbscope_core::terms::MarketTerms;
use jiff::Timestamp;
use reqwest::header::{HeaderMap, HeaderValue};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::de::decimal_opt;
use crate::http::{self, Budget, VenueError};
use crate::{BookSnapshot, Listing, PriceWindow, Terms, VenueId};

pub const BASE: &str = "https://api.world.xyz";
/// Markets per page of the list (the venue accepts up to about 255).
const PAGE: &str = "200";
/// Most pages read of the list. Bounds the work a misbehaving server can ask for.
const MAX_PAGES: usize = 200;
/// Volume and open interest arrive in millionths of a contract.
const UNIT: Decimal = Decimal::from_parts(1_000_000, 0, 0, false, 0);
/// Places kept on a quoted size.
const SIZE_DP: u32 = 6;
/// A quote older than this when it arrives is not a quote any more.
const QUOTE_MAX_AGE_S: i64 = 30;
/// Longest rules text kept, in bytes.
const MAX_RULES: usize = 20_000;
/// How the recurring price markets say their two readings are taken, word for word.
const WINDOW_READINGS: &str = "This market is settled using the {source} price feed. The open price is the {source} price at market open time, and the close price is the {source} price at market close time. Each price is a time-weighted average: over the {window}-second window ending at that time, the {source} price is continuously averaged, and that average is the value used to settle.";
/// The rule every recurring price market states, word for word.
const WINDOW_RULE: &str = "If the {source} price at {closeTime} is at least the {source} price at {openTime}, then the market resolves to Yes.";

pub struct World {
    http: reqwest::Client,
    base: String,
    budget: Budget,
}

#[derive(Deserialize)]
struct MarketsPage {
    #[serde(default)]
    markets: Vec<Market>,
    #[serde(default)]
    cursor: Option<i64>,
}

impl World {
    pub fn new(api_key: &str, base: &str) -> Result<Self, VenueError> {
        let key = api_key.trim();
        if key.is_empty() {
            return Err(VenueError::Invalid("World API key is empty".into()));
        }
        if !http::may_receive_key(base, BASE) {
            return Err(VenueError::Invalid(format!(
                "refusing to send the World API key to {base}"
            )));
        }
        http::keep_secret(key);
        let mut value = HeaderValue::from_str(key)
            .map_err(|_| VenueError::Invalid("World API key is not a valid header".into()))?;
        value.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert("x-api-key", value);
        Ok(Self {
            http: http::client(headers)?,
            base: base.trim_end_matches('/').to_string(),
            // No limit is published for the metadata API.
            budget: Budget::per_minute(240, 8),
        })
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<T, VenueError> {
        let url = format!("{}{path}", self.base);
        http::json(&self.budget, &url, || self.http.get(&url).query(query)).await
    }

    /// Every market open for trading.
    pub async fn active_markets(&self) -> Result<Vec<Market>, VenueError> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut query = vec![("status", "active"), ("limit", PAGE)];
            if let Some(cursor) = cursor.as_deref() {
                query.push(("cursor", cursor));
            }
            let page: MarketsPage = self.get("/api/v1/markets", &query).await?;
            let done = page.markets.is_empty() || page.cursor.is_none();
            all.extend(page.markets);
            if done {
                break;
            }
            cursor = page.cursor.map(|c| c.to_string());
        }
        Ok(all)
    }

    pub async fn market(&self, ticker: &str) -> Result<Market, VenueError> {
        self.get(&format!("/api/v1/market/{}", http::segment(ticker)?), &[])
            .await
    }

    /// Reads one market from the list. Succeeds only if the key is accepted.
    pub async fn probe(&self) -> Result<(), VenueError> {
        let query = [("status", "active"), ("limit", "1")];
        self.get::<MarketsPage>("/api/v1/markets", &query)
            .await
            .map(|_| ())
    }

    /// The indicative ask of each outcome.
    pub async fn book(&self, ticker: &str) -> Result<BookSnapshot, VenueError> {
        let path = format!("/api/v1/market/{}/orderbook", http::segment(ticker)?);
        let raw: RawBook = self.get(&path, &[]).await?;
        raw.snapshot(Timestamp::now())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Market {
    pub ticker: String,
    #[serde(default)]
    pub event_ticker: Option<String>,
    #[serde(default)]
    pub market_type: Option<String>,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub subtitle: Option<String>,
    #[serde(default)]
    pub yes_sub_title: Option<String>,
    /// `active` while trading.
    #[serde(default)]
    pub status: Option<String>,
    /// Unix seconds.
    #[serde(default)]
    pub open_time: Option<i64>,
    #[serde(default)]
    pub close_time: Option<i64>,
    #[serde(default)]
    pub rules_primary: Option<Rules>,
    #[serde(default)]
    pub rules_secondary: Option<Rules>,
    #[serde(default, deserialize_with = "decimal_opt")]
    pub volume_24h_fp: Option<Decimal>,
}

/// Resolution rules as a template plus typed tokens.
#[derive(Clone, Debug, Deserialize)]
pub struct Rules {
    #[serde(default)]
    pub template: String,
    #[serde(default)]
    pub tokens: serde_json::Map<String, Value>,
}

impl Rules {
    fn token(&self, name: &str) -> Option<&Value> {
        self.tokens.get(name)?.get("value")
    }

    /// Fills the template's `{token}` placeholders, in one pass: a value is copied in as it
    /// is and never read for placeholders itself. Timestamps are written in UTC. The result
    /// is cut at [`MAX_RULES`].
    pub fn render(&self) -> String {
        let mut text = String::new();
        let mut rest = self.template.as_str();
        while let Some(open) = rest.find('{') {
            text.push_str(&rest[..open]);
            let known = rest[open + 1..].find('}').and_then(|close| {
                let name = &rest[open + 1..open + 1 + close];
                Some((close, self.tokens.get(name)?))
            });
            let Some((close, token)) = known else {
                text.push('{');
                rest = &rest[open + 1..];
                continue;
            };
            let kind = token.get("type").and_then(Value::as_str);
            match (kind, token.get("value")) {
                (Some("timestamp"), Some(Value::Number(n))) => {
                    let at = n.as_i64().and_then(|s| Timestamp::from_second(s).ok());
                    text.push_str(&at.map_or_else(|| n.to_string(), |t| t.to_string()));
                }
                (_, Some(Value::String(s))) => text.push_str(s),
                (_, Some(other)) => text.push_str(&other.to_string()),
                (_, None) => text.push_str(&rest[open..open + close + 2]),
            }
            rest = &rest[open + close + 2..];
            if text.len() > MAX_RULES {
                break;
            }
        }
        text.push_str(rest);
        if text.len() > MAX_RULES {
            let cut = (0..=MAX_RULES).rev().find(|&i| text.is_char_boundary(i));
            text.truncate(cut.unwrap_or_default());
        }
        text
    }
}

/// The feed named by "Chainlink BTC/USD 60-second time-weighted average".
fn chainlink_feed(source: &str) -> Option<String> {
    let pair = source
        .strip_prefix("Chainlink ")?
        .strip_suffix(" 60-second time-weighted average")?;
    let (base, quote) = pair.split_once('/')?;
    let simple = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric());
    (simple(base) && simple(quote))
        .then(|| format!("chainlink:{}-{}:twap60", base, quote).to_lowercase())
}

impl Market {
    fn rules_text(&self) -> String {
        [&self.rules_primary, &self.rules_secondary]
            .into_iter()
            .flatten()
            .map(Rules::render)
            .filter(|text| !text.trim().is_empty())
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The price window this market asks about: its rule is the recurring-market rule word
    /// for word, the source is a Chainlink 60-second TWAP, and the rule's two times are the
    /// market's own open and close.
    pub fn window(&self) -> Option<PriceWindow> {
        let rule = self.rules_primary.as_ref()?;
        if rule.template != WINDOW_RULE {
            return None;
        }
        let feed = chainlink_feed(rule.token("source")?.as_str()?)?;
        let (opens, closes) = (self.open_time?, self.close_time?);
        if rule.token("openTime")?.as_i64() != Some(opens)
            || rule.token("closeTime")?.as_i64() != Some(closes)
        {
            return None;
        }
        // How the two readings are taken must be stated, in the known words: the same
        // source, averaged over the 60 seconds ending at each time.
        let readings = self.rules_secondary.as_ref()?;
        if readings.template != WINDOW_READINGS
            || readings.token("window")?.as_str() != Some("60")
            || readings.token("source") != rule.token("source")
        {
            return None;
        }
        PriceWindow::new(feed, opens, closes)
    }

    /// `None` when the market is not a yes/no market.
    pub fn listing(&self) -> Option<Listing> {
        if self.market_type.as_deref() != Some("binary") || !http::path_segment(&self.ticker) {
            return None;
        }
        let window = self.window();
        let rules_text = self.rules_text();
        let extra = |text: &Option<String>| {
            text.as_deref()
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(str::to_string)
        };
        let title = match (&window, extra(&self.subtitle), extra(&self.yes_sub_title)) {
            // A recurring market's title is the same every window; its subtitle is the date.
            (Some(_), Some(when), _) => format!("{} {when}", self.title),
            (None, _, Some(outcome)) => format!("{}: {outcome}", self.title),
            _ => self.title.clone(),
        };
        Some(
            Listing {
                venue: VenueId::World,
                id: self.ticker.clone(),
                title,
                url: None,
                outcomes: ["Yes".to_string(), "No".to_string()],
                // The window rule pays Yes when the price did not fall: "Up" elsewhere.
                aliases: match window {
                    Some(_) => [vec!["Up".to_string()], vec!["Down".to_string()]],
                    None => Default::default(),
                },
                tradable: self.status.as_deref() == Some("active"),
                settlement: SettlementSpec {
                    structure: Structure::Binary,
                    resolution_authority: Some("world".to_string()),
                    underlying_question_id: None,
                    observation_deadline: None,
                    rules_hash: rules::hash(&rules_text),
                    canonicalization_version: rules::CANONICALIZATION_VERSION,
                },
                rules: rules::canonical(&rules_text),
                terms: Terms::Known(terms()),
                volume_24h: self.volume_24h_fp.map(|v| v / UNIT),
                book_keys: vec![self.ticker.clone()],
                window,
                outcome_name: None,
            }
            .made_safe(),
        )
    }
}

/// World's protocol charges no fee; an application may add its own, and an API key's own
/// orders carry none. Contracts trade in whole units.
pub fn terms() -> MarketTerms {
    MarketTerms {
        fee: FeeModel::None,
        fee_provenance: FeeProvenance::Exact,
        min_notional: Decimal::ZERO,
        min_size: Decimal::ONE,
        fixed_cost: Decimal::ZERO,
        taker_delay: false,
        collateral: "CASH".to_string(),
    }
}

#[derive(Clone, Debug, Deserialize)]
struct RawBook {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    yes: Option<RawSide>,
    #[serde(default)]
    no: Option<RawSide>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawSide {
    /// Unix seconds.
    #[serde(default)]
    ts: Option<i64>,
    #[serde(default, deserialize_with = "decimal_opt")]
    ask: Option<Decimal>,
    #[serde(default, deserialize_with = "decimal_opt")]
    ask_qty: Option<Decimal>,
}

impl RawBook {
    fn snapshot(self, received: Timestamp) -> Result<BookSnapshot, VenueError> {
        let open = self.status.as_deref() == Some("active");
        let ladder = |side: &Option<RawSide>| -> Result<Ladder, VenueError> {
            let level = side.as_ref().filter(|_| open).and_then(|side| {
                // The endpoint repeats a maker's last quote for as long as nobody replaces
                // it. One without a time, or with an old one, is not an offer now.
                let age = received.as_second() - side.ts?;
                if !(-QUOTE_MAX_AGE_S..=QUOTE_MAX_AGE_S).contains(&age) {
                    return None;
                }
                let size = side
                    .ask_qty?
                    .round_dp_with_strategy(SIZE_DP, rust_decimal::RoundingStrategy::ToZero);
                let price = side.ask?;
                // A missing or degenerate quote is no quote.
                (size > Decimal::ZERO && price > Decimal::ZERO && price < Decimal::ONE)
                    .then_some(Level { price, size })
            });
            Ladder::new(level.into_iter().collect())
                .map_err(|e| VenueError::Invalid(format!("World quote: {e}")))
        };
        let asks = [ladder(&self.yes)?, ladder(&self.no)?];
        // The older of the two quotes dates the pair.
        let quoted = [&self.yes, &self.no]
            .into_iter()
            .filter_map(|side| side.as_ref()?.ts)
            .min();
        Ok(BookSnapshot {
            asks,
            venue_time: quoted.and_then(|s| Timestamp::from_second(s).ok()),
            received,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    // Trimmed from GET /api/v1/market/WXBTC5M-26DEC150455-5 on 2026-12-15.
    const WINDOW: &str = r#"{"ticker":"WXBTC5M-26DEC150455-5","eventTicker":"WXBTC5M-26DEC150455",
        "marketType":"binary","title":"BTC price up in next 5 mins?",
        "subtitle":"On Dec 15, 2026 at 4:55AM UTC","yesSubTitle":"Price to beat: $44,684.39",
        "openTime":1797310500,"closeTime":1797310800,"status":"active","volume24hFp":"489932077",
        "rulesPrimary":{"template":"If the {source} price at {closeTime} is at least the {source} price at {openTime}, then the market resolves to Yes.",
          "tokens":{"closeTime":{"type":"timestamp","value":1797310800},
                    "openTime":{"type":"timestamp","value":1797310500},
                    "source":{"type":"string","value":"Chainlink BTC/USD 60-second time-weighted average"}}},
        "rulesSecondary":{"template":"This market is settled using the {source} price feed. The open price is the {source} price at market open time, and the close price is the {source} price at market close time. Each price is a time-weighted average: over the {window}-second window ending at that time, the {source} price is continuously averaged, and that average is the value used to settle.",
          "tokens":{"source":{"type":"string","value":"Chainlink BTC/USD 60-second time-weighted average"},
                    "window":{"type":"string","value":"60"}}}}"#;

    #[test]
    fn a_price_window_market_is_read_from_its_structured_rules() {
        let market: Market = serde_json::from_str(WINDOW).unwrap();
        let listing = market.listing().unwrap();
        assert_eq!(
            listing.window,
            PriceWindow::new("chainlink:btc-usd:twap60".into(), 1797310500, 1797310800)
        );
        assert_eq!(
            listing.title,
            "BTC price up in next 5 mins? On Dec 15, 2026 at 4:55AM UTC"
        );
        assert!(listing.outcome_is(0, "Up") && listing.outcome_is(1, "Down"));
        assert_eq!(listing.volume_24h, Some(dec!(489.932077)));
        assert!(
            listing
                .rules
                .contains("at 2026-12-15T05:00:00Z is at least")
        );
        assert!(listing.settlement.rules_hash.is_some());
    }

    #[test]
    fn a_window_is_not_claimed_when_the_rule_or_its_times_differ() {
        let market: Market = serde_json::from_str(WINDOW).unwrap();

        let mut other = market.clone();
        other.close_time = Some(1797310801);
        assert_eq!(other.window(), None);

        let mut other = market.clone();
        other.rules_primary.as_mut().unwrap().template =
            "If the {source} price at {closeTime} is above the {source} price at {openTime}, then the market resolves to Yes.".into();
        assert_eq!(other.window(), None);
        assert!(other.listing().unwrap().aliases[0].is_empty());

        let mut other = market.clone();
        other.rules_secondary.as_mut().unwrap().tokens["window"]["value"] = "300".into();
        assert_eq!(other.window(), None);

        // An average that starts at each time, not one that ends there.
        let mut other = market.clone();
        other.rules_secondary.as_mut().unwrap().template =
            WINDOW_READINGS.replace("ending at that time", "starting at that time");
        assert_eq!(other.window(), None);

        let mut other = market.clone();
        other.rules_secondary = None;
        assert_eq!(other.window(), None);

        let mut other = market;
        other.rules_primary.as_mut().unwrap().tokens["source"]["value"] =
            "Binance BTC/USDT 1-minute close".into();
        assert_eq!(other.window(), None);
    }

    #[test]
    fn a_value_is_never_read_for_placeholders() {
        // Each value names the next token twice: filled in repeatedly this would double
        // in size at every step.
        let mut tokens = serde_json::Map::new();
        for i in 0..40 {
            let next = format!("{{t{}}}{{t{}}}", i + 1, i + 1);
            tokens.insert(
                format!("t{i}"),
                serde_json::json!({"type":"string","value":next}),
            );
        }
        let rules = Rules {
            template: "{t0} and {unknown} and {".into(),
            tokens,
        };
        assert_eq!(rules.render(), "{t1}{t1} and {unknown} and {");

        let long = Rules {
            template: "{a}".repeat(10),
            tokens: serde_json::from_str(&format!(
                r#"{{"a":{{"type":"string","value":"{}"}}}}"#,
                "é".repeat(4_000)
            ))
            .unwrap(),
        };
        assert!(long.render().len() <= MAX_RULES);
    }

    #[test]
    fn the_quote_becomes_one_level_per_outcome() {
        // Captured from /api/v1/market/WXBTC5M-26DEC150455-5/orderbook on 2026-12-15.
        let raw: RawBook = serde_json::from_str(
            r#"{"yesMint":"4Lbu","noMint":"fgfH","status":"active",
                "yes":{"ts":1797310620,"bid":0.73101561,"ask":0.74405965,"bidQty":13.442464,"askQty":13.442464,"slotId":481682670},
                "no":{"ts":1797310618,"bid":0.25494477,"ask":0.26898438,"bidQty":37.184297,"askQty":37.184297,"slotId":481682670}}"#,
        )
        .unwrap();
        let seen = Timestamp::from_second(1797310621).unwrap();
        let book = raw.clone().snapshot(seen).unwrap();
        assert_eq!(
            book.asks[0].levels(),
            [Level {
                price: dec!(0.74405965),
                size: dec!(13.442464)
            }]
        );
        assert_eq!(book.asks[1].best().unwrap().price, dec!(0.26898438));
        assert_eq!(book.venue_time, Timestamp::from_second(1797310618).ok());

        // The same quote, still being served two minutes later, is no longer an offer.
        let later = Timestamp::from_second(1797310621 + 120).unwrap();
        let book = raw.snapshot(later).unwrap();
        assert!(book.asks[0].is_empty() && book.asks[1].is_empty());
    }

    #[test]
    fn a_missing_or_closed_quote_is_an_empty_ladder() {
        let raw: RawBook = serde_json::from_str(
            r#"{"status":"active","yes":null,"no":{"ts":1,"bid":null,"ask":null}}"#,
        )
        .unwrap();
        let book = raw.snapshot(Timestamp::UNIX_EPOCH).unwrap();
        assert!(book.asks[0].is_empty() && book.asks[1].is_empty());

        let raw: RawBook = serde_json::from_str(
            r#"{"status":"closed","yes":{"ts":1,"ask":0.5,"askQty":10},"no":{"ts":1,"ask":1.0,"askQty":10}}"#,
        )
        .unwrap();
        let book = raw.snapshot(Timestamp::from_second(1).unwrap()).unwrap();
        assert!(book.asks[0].is_empty() && book.asks[1].is_empty());
    }

    #[test]
    fn the_key_is_not_sent_anywhere_but_world() {
        assert!(World::new("k", "https://example.com").is_err());
        assert!(World::new(" ", BASE).is_err());
        assert!(World::new("k", BASE).is_ok());
    }
}
