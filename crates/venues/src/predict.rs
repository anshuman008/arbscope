//! Predict.fun: an order book on BNB Chain settling in USDT. The API needs a key
//! (`x-api-key`, self-serve in the developer console).
//!
//! Many markets mirror a Polymarket market and say so in `polymarketConditionIds`. A book is
//! quoted on the outcome with `indexSet` 1: its asks are given, and the other outcome's asks
//! are the complement of its bids. The taker fee is taken from the shares bought.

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

use crate::de::{Num, decimal_opt};
use crate::http::{self, Budget, VenueError};
use crate::{BookSnapshot, Listing, Terms, VenueId};

pub const BASE: &str = "https://api.predict.fun/v1";
/// Most markets one book request may name.
pub const BOOKS_PER_REQUEST: usize = 100;
/// Markets per page of the listing endpoint.
const PAGE: u32 = 100;
/// Venue minimum order value, in USDT.
const MIN_NOTIONAL: Decimal = Decimal::ONE;
/// Book sizes arrive as floats; anything past this many places is noise.
const SIZE_DP: u32 = 6;

pub struct Predict {
    http: reqwest::Client,
    base: String,
    /// One budget for every request. The published limit for these routes is 240 to 250 a
    /// minute across an app's keys, counted together: books and listings share it.
    budget: Budget,
}

#[derive(Deserialize)]
struct Envelope<T> {
    data: T,
    #[serde(default)]
    cursor: Option<String>,
}

impl Predict {
    pub fn new(api_key: &str) -> Result<Self, VenueError> {
        Self::with_base(api_key, BASE)
    }

    pub fn with_base(api_key: &str, base: &str) -> Result<Self, VenueError> {
        if !http::may_receive_key(base, BASE) {
            return Err(VenueError::Invalid(format!(
                "refusing to send the Predict.fun API key to {base}"
            )));
        }
        http::keep_secret(api_key);
        let mut key = HeaderValue::from_str(api_key.trim())
            .map_err(|_| VenueError::Invalid("Predict.fun API key is not a valid header".into()))?;
        key.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert("x-api-key", key);
        Ok(Self {
            http: http::client(headers)?,
            base: base.trim_end_matches('/').to_string(),
            // Under the lower published limit even when a burst lands in one window.
            budget: Budget::per_minute(220, 6),
        })
    }

    async fn get<T: DeserializeOwned>(
        &self,
        budget: &Budget,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<Envelope<T>, VenueError> {
        let url = format!("{}{path}", self.base);
        http::json(budget, &url, || self.http.get(&url).query(query)).await
    }

    /// Every open market, busiest first, up to `limit`.
    pub async fn open_markets(&self, limit: usize) -> Result<Vec<Market>, VenueError> {
        let first = PAGE.to_string();
        let mut markets: Vec<Market> = Vec::new();
        let mut cursor: Option<String> = None;
        while markets.len() < limit {
            let mut query = vec![
                ("first", first.as_str()),
                ("status", "OPEN"),
                ("sort", "VOLUME_24H_DESC"),
                ("includeStats", "true"),
            ];
            if let Some(after) = cursor.as_deref() {
                query.push(("after", after));
            }
            let page: Envelope<Vec<Market>> = self.get(&self.budget, "/markets", &query).await?;
            let next = page.cursor.filter(|c| !c.is_empty());
            let done = page.data.is_empty() || next.is_none() || next == cursor;
            markets.extend(page.data);
            if done {
                break;
            }
            cursor = next;
        }
        markets.truncate(limit);
        Ok(markets)
    }

    pub async fn market(&self, id: &str) -> Result<Market, VenueError> {
        Ok(self
            .get::<Market>(&self.budget, &format!("/markets/{id}"), &[])
            .await?
            .data)
    }

    /// Books for up to [`BOOKS_PER_REQUEST`] markets in one request, keyed by market id.
    /// Markets the venue leaves out are simply absent.
    pub async fn books(&self, ids: &[&str]) -> Result<Vec<(String, BookSnapshot)>, VenueError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        if ids.len() > BOOKS_PER_REQUEST {
            return Err(VenueError::Invalid(format!(
                "{} books requested at once; the limit is {BOOKS_PER_REQUEST}",
                ids.len()
            )));
        }
        let joined = ids.join(",");
        let raw: Envelope<Vec<RawBook>> = self
            .get(
                &self.budget,
                "/markets/orderbooks",
                &[("ids", joined.as_str())],
            )
            .await?;
        let received = Timestamp::now();
        raw.data
            .into_iter()
            .map(|book| Ok((book.market_id.to_string(), book.snapshot(received)?)))
            .collect()
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Market {
    pub id: i64,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub question: String,
    /// The rules text. Mirrored markets copy Polymarket's.
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub trading_status: String,
    #[serde(default)]
    pub is_neg_risk: Option<bool>,
    #[serde(default)]
    pub fee_rate_bps: Option<u32>,
    #[serde(default)]
    pub fee_exponent: Option<u32>,
    #[serde(default)]
    pub oracle_question_id: Option<String>,
    #[serde(default)]
    pub resolver_address: Option<String>,
    #[serde(default)]
    pub outcomes: Vec<Outcome>,
    #[serde(default)]
    pub polymarket_condition_ids: Option<Vec<String>>,
    #[serde(default)]
    pub category_slug: Option<String>,
    #[serde(default)]
    pub speed_bump: Option<SpeedBump>,
    /// Sports markets list their teams here.
    #[serde(default)]
    pub variant_data: Option<MarketVariant>,
    #[serde(default)]
    pub stats: Option<Stats>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct MarketVariant {
    #[serde(default)]
    pub teams: Vec<Team>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Outcome {
    pub name: String,
    pub index_set: u32,
    #[serde(default)]
    pub variant_data: Option<OutcomeVariant>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OutcomeVariant {
    #[serde(default)]
    pub team: Option<Team>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Team {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub abbreviation: Option<String>,
}

impl Outcome {
    /// Other names for this outcome: its team's name and abbreviation (from the outcome or
    /// the market's team list), and for a label like
    /// "Over 2.5" the word without the line (the line itself is fixed by the rules text).
    fn aliases(&self, teams: &[Team]) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(team) = self.variant_data.as_ref().and_then(|v| v.team.as_ref()) {
            out.extend(team.name.clone());
            out.extend(team.abbreviation.clone());
        }
        // An outcome labelled with a team's abbreviation also goes by that team's name.
        let mut named = teams.iter().filter(|t| {
            t.abbreviation
                .as_deref()
                .is_some_and(|a| crate::same_label(a, &self.name))
        });
        if let (Some(team), None) = (named.next(), named.next()) {
            out.extend(team.name.clone());
        }
        if let Some((word, line)) = self.name.trim().rsplit_once(' ')
            && line.parse::<f64>().is_ok()
        {
            out.push(word.trim().to_string());
        }
        out.retain(|a| !a.trim().is_empty() && !crate::same_label(a, &self.name));
        out
    }
}

/// Predict.fun appends " Created At: <timestamp>" to some rules texts. It is listing
/// metadata, not a rule, and is removed before the rules are compared.
fn rules_text(description: &str) -> &str {
    const MARK: &str = "Created At:";
    match description.rfind(MARK) {
        Some(at)
            if description[at + MARK.len()..]
                .trim()
                .parse::<Timestamp>()
                .is_ok() =>
        {
            description[..at].trim_end()
        }
        _ => description,
    }
}

/// A hold applied to marketable orders before they match.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpeedBump {
    /// Always-on delay.
    #[serde(default)]
    pub delay_ms: Option<u64>,
    /// Delay that applies from `live_from` (the start of a live event).
    #[serde(default)]
    pub live_delay_ms: Option<u64>,
    #[serde(default)]
    pub live_from: Option<Timestamp>,
}

impl SpeedBump {
    fn active(&self, now: Timestamp) -> bool {
        self.delay_ms.is_some_and(|ms| ms > 0)
            || (self.live_delay_ms.is_some_and(|ms| ms > 0)
                // A live delay with no start time is treated as already running.
                && self.live_from.is_none_or(|from| from <= now))
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Stats {
    #[serde(default, deserialize_with = "decimal_opt")]
    pub volume24h_usd: Option<Decimal>,
}

impl Market {
    /// The single Polymarket condition this market says it mirrors.
    pub fn polymarket_condition(&self) -> Option<String> {
        match self.polymarket_condition_ids.as_deref() {
            Some([one]) => Some(one.to_lowercase()),
            _ => None,
        }
    }

    /// `None` when the market does not have exactly the two outcomes a book is quoted on.
    pub fn listing(&self, now: Timestamp) -> Option<Listing> {
        let outcome = |index_set: u32| {
            let mut found = self.outcomes.iter().filter(|o| o.index_set == index_set);
            match (found.next(), found.next()) {
                (Some(o), None) => Some(o),
                _ => None,
            }
        };
        if self.outcomes.len() != 2 {
            return None;
        }
        let (first, second) = (outcome(1)?, outcome(2)?);
        let outcomes = [
            first.name.trim().to_string(),
            second.name.trim().to_string(),
        ];
        let rules_text = rules_text(&self.description);
        let structure = match self.is_neg_risk {
            Some(false) => Structure::Binary,
            Some(true) => Structure::NegRisk {
                event: self.category_slug.clone().unwrap_or_default(),
            },
            None => Structure::Other,
        };
        Some(
            Listing {
                venue: VenueId::Predict,
                id: self.id.to_string(),
                title: if self.question.is_empty() {
                    self.title.clone()
                } else {
                    self.question.clone()
                },
                url: self
                    .category_slug
                    .as_ref()
                    .map(|slug| format!("https://predict.fun/market/{slug}")),
                outcomes,
                aliases: {
                    let teams = self.variant_data.as_ref().map_or(&[][..], |v| &v.teams);
                    [first.aliases(teams), second.aliases(teams)]
                },
                tradable: self.trading_status == "OPEN",
                settlement: SettlementSpec {
                    structure,
                    resolution_authority: self.resolver_address.as_ref().map(|a| a.to_lowercase()),
                    underlying_question_id: self
                        .oracle_question_id
                        .as_ref()
                        .map(|q| q.to_lowercase()),
                    observation_deadline: None,
                    rules_hash: rules::hash(rules_text),
                    canonicalization_version: rules::CANONICALIZATION_VERSION,
                },
                rules: rules::canonical(rules_text),
                terms: self.terms(now),
                volume_24h: self.stats.as_ref().and_then(|s| s.volume24h_usd),
                book_keys: vec![self.id.to_string()],
                window: None,
                outcome_name: None,
            }
            .made_safe(),
        )
    }

    fn terms(&self, now: Timestamp) -> Terms {
        let unknown = |reason: &str| Terms::Unknown {
            reason: reason.to_string(),
        };
        let Some(bps) = self.fee_rate_bps else {
            return unknown("venue did not state a fee rate");
        };
        // The fee is `rate × min(p, 1−p)` only when the exponent is 1.
        if self.fee_exponent != Some(1) {
            return unknown("fee exponent is not 1");
        }
        let fee = FeeModel::ShareMinPrice {
            rate: Decimal::from(bps) / Decimal::from(10_000),
        };
        if let Err(e) = fee.validate() {
            return unknown(&e.to_string());
        }
        Terms::Known(MarketTerms {
            fee,
            fee_provenance: FeeProvenance::Exact,
            min_notional: MIN_NOTIONAL,
            min_size: Decimal::ZERO,
            fixed_cost: Decimal::ZERO,
            taker_delay: self.speed_bump.as_ref().is_some_and(|s| s.active(now)),
            collateral: "USDT".to_string(),
        })
    }
}

/// Levels are `[price, size]`, quoted on the `indexSet` 1 outcome.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawBook {
    pub(crate) market_id: i64,
    #[serde(default)]
    asks: Vec<(Num, Num)>,
    #[serde(default)]
    bids: Vec<(Num, Num)>,
    #[serde(default)]
    pub(crate) update_timestamp_ms: Option<i64>,
}

impl RawBook {
    pub(crate) fn snapshot(self, received: Timestamp) -> Result<BookSnapshot, VenueError> {
        let levels = |raw: Vec<(Num, Num)>| -> Vec<Level> {
            raw.into_iter()
                .map(|(price, size)| Level {
                    price: price.0,
                    // Round down: never claim more size than was quoted.
                    size: size
                        .0
                        .round_dp_with_strategy(SIZE_DP, rust_decimal::RoundingStrategy::ToZero),
                })
                .filter(|l| !l.size.is_zero())
                .collect()
        };
        let invalid = |e| VenueError::Invalid(format!("Predict.fun book {}: {e}", self.market_id));
        Ok(BookSnapshot {
            asks: [
                Ladder::new(levels(self.asks)).map_err(invalid)?,
                Ladder::from_complement_bids(levels(self.bids)).map_err(invalid)?,
            ],
            venue_time: self
                .update_timestamp_ms
                .and_then(|ms| Timestamp::from_millisecond(ms).ok()),
            received,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn now() -> Timestamp {
        "2026-12-14T21:00:00Z".parse().unwrap()
    }

    // Trimmed from GET /v1/markets on 2026-12-14.
    const MARKET: &str = r#"{"id":5086205,"title":"TOT","question":"Will Tottenham Hotspur FC win on 2026-12-14?",
        "description":"If Tottenham Hotspur FC wins, this market will resolve to \"Yes\".\nOtherwise, this market will resolve to \"No\".",
        "tradingStatus":"OPEN","status":"REGISTERED","isNegRisk":false,"feeRateBps":200,"feeExponent":1,
        "oracleQuestionId":"0xF9C4","resolverAddress":"0x26B3",
        "outcomes":[{"name":"No","indexSet":2},{"name":"Yes","indexSet":1}],
        "polymarketConditionIds":["0x02DAAB"],"categorySlug":"epl-hul-tot-2026-12-14","decimalPrecision":2,
        "speedBump":{"delayMs":null,"liveDelayMs":1500,"liveFrom":"2026-12-14T20:00:00.000Z","isRemovalLocked":false},
        "stats":{"volume24hUsd":92840.81}}"#;

    #[test]
    fn listing_from_market() {
        let market: Market = serde_json::from_str(MARKET).unwrap();
        assert_eq!(market.polymarket_condition().as_deref(), Some("0x02daab"));
        let listing = market.listing(now()).unwrap();
        // Outcomes follow indexSet, not the order they were sent in.
        assert_eq!(listing.outcomes, ["Yes", "No"]);
        assert!(listing.tradable);
        assert_eq!(listing.settlement.structure, Structure::Binary);
        assert!(listing.settlement.rules_hash.is_some());
        assert_eq!(listing.volume_24h, Some(dec!(92840.81)));
        let Terms::Known(terms) = listing.terms else {
            panic!("terms should be known");
        };
        assert_eq!(terms.fee, FeeModel::ShareMinPrice { rate: dec!(0.02) });
        // The game went live an hour before `now`.
        assert!(terms.taker_delay);
    }

    #[test]
    fn team_and_line_aliases_and_created_at_suffix() {
        let mut market: Market = serde_json::from_str(MARKET).unwrap();
        market.outcomes = serde_json::from_str(
            r#"[{"name":"BKN","indexSet":1,"variantData":{"provider":"PREDICT_SPORTS",
                 "team":{"abbreviation":"BKN","id":8,"name":"Nets"}}},
                {"name":"Under 2.5","indexSet":2,"variantData":null}]"#,
        )
        .unwrap();
        let plain = market.listing(now()).unwrap();
        assert_eq!(
            plain.aliases,
            [vec!["Nets".to_string()], vec!["Under".to_string()]]
        );
        assert!(plain.outcome_is(0, "nets") && !plain.outcome_is(1, "nets"));

        // The suffix is dropped only when it really is a trailing timestamp.
        market.description += " Created At: 2026-03-02T12:00:42.67434923Z";
        assert_eq!(
            market.listing(now()).unwrap().settlement.rules_hash,
            plain.settlement.rules_hash
        );
        market.description += " and more";
        assert_ne!(
            market.listing(now()).unwrap().settlement.rules_hash,
            plain.settlement.rules_hash
        );
    }

    #[test]
    fn live_delay_starts_at_live_from() {
        let market: Market = serde_json::from_str(MARKET).unwrap();
        let before = "2026-12-14T19:00:00Z".parse().unwrap();
        let Terms::Known(terms) = market.listing(before).unwrap().terms else {
            panic!("terms should be known");
        };
        assert!(!terms.taker_delay);
    }

    #[test]
    fn unstated_fee_or_structure_is_not_guessed() {
        let mut market: Market = serde_json::from_str(MARKET).unwrap();
        market.fee_exponent = Some(2);
        market.is_neg_risk = None;
        let listing = market.listing(now()).unwrap();
        assert!(matches!(listing.terms, Terms::Unknown { .. }));
        assert_eq!(listing.settlement.structure, Structure::Other);
        market.outcomes.pop();
        assert!(market.listing(now()).is_none());
    }

    #[test]
    fn book_from_first_outcome_quotes() {
        // Trimmed from GET /v1/markets/orderbooks on 2026-12-14.
        let raw = r#"{"asks":[[0.84,1238],[0.839,2812.9999999999995]],"bids":[[0.811,100],[0.81,30]],
            "marketId":4471664,"updateTimestampMs":1796888420135,"lastOrderSettled":null}"#;
        let book: RawBook = serde_json::from_str(raw).unwrap();
        let snapshot = book.snapshot(now()).unwrap();
        assert_eq!(
            snapshot.asks[0].best(),
            Some(Level {
                price: dec!(0.839),
                size: dec!(2812.999999)
            })
        );
        // A bid at 0.811 on the first outcome is an ask at 0.189 on the second.
        assert_eq!(
            snapshot.asks[1].best(),
            Some(Level {
                price: dec!(0.189),
                size: dec!(100)
            })
        );
        assert!(snapshot.venue_time.is_some());
    }
}
