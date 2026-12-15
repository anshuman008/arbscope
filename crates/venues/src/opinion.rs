//! Opinion (opinion.trade): an order book on BNB Chain settling in USDT.
//!
//! Market data is readable without a key at a lower rate limit; a key raises it. Most volume
//! sits in categorical events whose outcomes are binary child markets with their own yes and
//! no tokens. A child carries no rules text: its event does. The yes and no books mirror each
//! other (a yes bid at `p` is a no ask at `1 − p`), so one request for the yes token's book
//! gives both outcomes' asks.
//!
//! Opinion does not say which markets mirror another venue's, so pairs involving it come from
//! the reviewed registry, never from discovery.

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

pub const BASE: &str = "https://openapi.opinion.trade/openapi";
/// Published taker fee: `rate × p(1−p)` of the order's value, 1% at a price of 0.50.
const FEE_RATE: Decimal = Decimal::from_parts(4, 0, 0, false, 2);
/// Published minimum fee per order, in USDT.
const FEE_FLOOR: Decimal = Decimal::from_parts(25, 0, 0, false, 2);
/// Published minimum order value, in USDT.
const MIN_NOTIONAL: Decimal = Decimal::from_parts(5, 0, 0, false, 0);
/// Places kept on a level's size.
const SIZE_DP: u32 = 6;

pub struct Opinion {
    http: reqwest::Client,
    base: String,
    budget: Budget,
}

/// Every response is `{errno, errmsg, result}`; a non-zero `errno` is an error.
#[derive(Deserialize)]
struct Envelope<T> {
    errno: i64,
    #[serde(default)]
    errmsg: String,
    result: Option<T>,
}

#[derive(Deserialize)]
struct Detail<T> {
    data: T,
}

impl Opinion {
    pub fn new(api_key: Option<&str>, base: &str) -> Result<Self, VenueError> {
        let mut headers = HeaderMap::new();
        let key = api_key.map(str::trim).filter(|k| !k.is_empty());
        if let Some(key) = key {
            if !http::may_receive_key(base, BASE) {
                return Err(VenueError::Invalid(format!(
                    "refusing to send the Opinion API key to {base}"
                )));
            }
            http::keep_secret(key);
            let mut value = HeaderValue::from_str(key)
                .map_err(|_| VenueError::Invalid("Opinion API key is not a valid header".into()))?;
            value.set_sensitive(true);
            headers.insert("apikey", value);
        }
        Ok(Self {
            http: http::client(headers)?,
            base: base.trim_end_matches('/').to_string(),
            // Published limits: 15 requests a second with a key, 5 a second per address without.
            budget: if key.is_some() {
                Budget::per_minute(600, 10)
            } else {
                Budget::per_minute(240, 5)
            },
        })
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<T, VenueError> {
        let url = format!("{}{path}", self.base);
        let envelope: Envelope<T> =
            http::json(&self.budget, &url, || self.http.get(&url).query(query)).await?;
        match (envelope.errno, envelope.result) {
            (0, Some(result)) => Ok(result),
            (errno, _) => Err(VenueError::Decode {
                url,
                reason: http::presentable(&format!("errno {errno}: {}", envelope.errmsg)),
            }),
        }
    }

    /// A binary market, including one outcome of a categorical event.
    pub async fn market(&self, id: &str) -> Result<Market, VenueError> {
        Ok(self
            .get::<Detail<Market>>(&format!("/market/{id}"), &[])
            .await?
            .data)
    }

    /// A categorical event. Its `rules` apply to each of its outcome markets.
    pub async fn event(&self, id: &str) -> Result<Market, VenueError> {
        Ok(self
            .get::<Detail<Market>>(&format!("/market/categorical/{id}"), &[])
            .await?
            .data)
    }

    /// Both outcomes' asks, from the yes token's book.
    pub async fn book(&self, yes_token: &str) -> Result<BookSnapshot, VenueError> {
        let raw: RawBook = self
            .get("/token/orderbook", &[("token_id", yes_token)])
            .await?;
        raw.snapshot(Timestamp::now())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Market {
    pub market_id: i64,
    #[serde(default)]
    pub market_title: String,
    /// `Activated` while trading.
    #[serde(default)]
    pub status_enum: Option<String>,
    #[serde(default)]
    pub yes_token_id: Option<String>,
    #[serde(default)]
    pub no_token_id: Option<String>,
    #[serde(default)]
    pub yes_label: Option<String>,
    #[serde(default)]
    pub no_label: Option<String>,
    /// Empty on an event's outcome markets: the event carries the rules.
    #[serde(default)]
    pub rules: Option<String>,
    #[serde(default)]
    pub question_id: Option<String>,
    #[serde(default)]
    pub slug: Option<String>,
    #[serde(default, deserialize_with = "decimal_opt")]
    pub volume24h: Option<Decimal>,
}

impl Market {
    /// `event` is the categorical event this market is an outcome of, when it is one. `None`
    /// when the market has no outcome tokens (it is itself an event).
    pub fn listing(&self, event: Option<&Market>) -> Option<Listing> {
        let token = |t: &Option<String>| t.clone().filter(|t| !t.is_empty());
        let (yes_token, no_token) = (token(&self.yes_token_id)?, token(&self.no_token_id)?);
        let label = |l: &Option<String>, fallback: &str| {
            l.as_deref()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .unwrap_or(fallback)
                .to_string()
        };
        let own_rules = self.rules.as_deref().unwrap_or_default();
        let rules_text = if rules::canonical(own_rules).is_empty() {
            event.and_then(|e| e.rules.as_deref()).unwrap_or_default()
        } else {
            own_rules
        };
        Some(
            Listing {
                venue: VenueId::Opinion,
                id: self.market_id.to_string(),
                title: match event {
                    Some(event) => format!("{}: {}", event.market_title, self.market_title),
                    None => self.market_title.clone(),
                },
                url: self
                    .slug
                    .as_ref()
                    .map(|slug| format!("https://app.opinion.trade/market/{slug}")),
                outcomes: [label(&self.yes_label, "Yes"), label(&self.no_label, "No")],
                aliases: Default::default(),
                tradable: self.status_enum.as_deref() == Some("Activated"),
                settlement: SettlementSpec {
                    structure: match event {
                        Some(event) => Structure::CategoricalChild {
                            event: event.market_id.to_string(),
                        },
                        None => Structure::Binary,
                    },
                    resolution_authority: Some("opinion".to_string()),
                    underlying_question_id: self.question_id.as_ref().map(|q| q.to_lowercase()),
                    observation_deadline: None,
                    rules_hash: rules::hash(rules_text),
                    canonicalization_version: rules::CANONICALIZATION_VERSION,
                },
                rules: rules::canonical(rules_text),
                terms: Terms::Known(terms()),
                volume_24h: self.volume24h,
                book_keys: vec![yes_token, no_token],
                window: None,
                outcome_name: None,
            }
            .made_safe(),
        )
    }
}

/// Opinion does not publish a per-market fee, so every market is priced at the published
/// schedule, marked as a bound rather than an exact reading.
pub fn terms() -> MarketTerms {
    MarketTerms {
        fee: FeeModel::NotionalCurve {
            rate: FEE_RATE,
            floor: FEE_FLOOR,
        },
        fee_provenance: FeeProvenance::ConservativeBound,
        min_notional: MIN_NOTIONAL,
        min_size: Decimal::ZERO,
        fixed_cost: Decimal::ZERO,
        taker_delay: false,
        collateral: "USDT".to_string(),
    }
}

#[derive(Debug, Deserialize)]
struct RawBook {
    #[serde(default)]
    asks: Vec<RawLevel>,
    #[serde(default)]
    bids: Vec<RawLevel>,
    /// Milliseconds since the epoch.
    #[serde(default)]
    timestamp: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct RawLevel {
    price: Num,
    size: Num,
}

impl RawBook {
    fn snapshot(self, received: Timestamp) -> Result<BookSnapshot, VenueError> {
        let levels = |raw: Vec<RawLevel>| -> Vec<Level> {
            raw.into_iter()
                .map(|l| Level {
                    price: l.price.0,
                    // Sizes arrive with binary floating-point tails. Round down: never claim
                    // more size than was quoted.
                    size: l
                        .size
                        .0
                        .round_dp_with_strategy(SIZE_DP, rust_decimal::RoundingStrategy::ToZero),
                })
                .filter(|l| !l.size.is_zero())
                .collect()
        };
        let invalid = |e| VenueError::Invalid(format!("Opinion book: {e}"));
        Ok(BookSnapshot {
            asks: [
                Ladder::new(levels(self.asks)).map_err(invalid)?,
                Ladder::from_complement_bids(levels(self.bids)).map_err(invalid)?,
            ],
            venue_time: self
                .timestamp
                .and_then(|ms| Timestamp::from_millisecond(ms).ok()),
            received,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    // Trimmed from GET /market/6814 and /market/categorical/380 on 2026-12-15.
    const CHILD: &str = r#"{"marketId":6814,"marketTitle":"Mark Kelly","statusEnum":"Activated",
        "yesLabel":"YES","noLabel":"NO","yesTokenId":"7742","noTokenId":"5807","rules":"",
        "questionId":"CEF7","slug":"democratic-presidential-nominee-2028-mark-kelly","volume24h":"7.855"}"#;
    const EVENT: &str = r#"{"marketId":380,"marketTitle":"Democratic Presidential Nominee 2028",
        "statusEnum":"Created","yesTokenId":"","noTokenId":"",
        "rules":"This market will resolve to “Yes” if the named individual wins the nomination."}"#;

    #[test]
    fn an_outcome_market_takes_its_rules_from_the_event() {
        let child: Market = serde_json::from_str(CHILD).unwrap();
        let event: Market = serde_json::from_str(EVENT).unwrap();
        let listing = child.listing(Some(&event)).unwrap();
        assert_eq!(
            listing.title,
            "Democratic Presidential Nominee 2028: Mark Kelly"
        );
        assert_eq!(listing.outcomes, ["YES", "NO"]);
        assert_eq!(listing.book_keys, ["7742", "5807"]);
        assert!(listing.tradable);
        assert_eq!(
            listing.settlement.structure,
            Structure::CategoricalChild {
                event: "380".into()
            }
        );
        assert_eq!(
            listing.settlement.rules_hash,
            rules::hash(event.rules.as_deref().unwrap())
        );
        let Terms::Known(terms) = listing.terms else {
            panic!("terms should be known")
        };
        assert_eq!(
            terms.fee,
            FeeModel::NotionalCurve {
                rate: dec!(0.04),
                floor: dec!(0.25)
            }
        );
        assert_eq!(terms.fee_provenance, FeeProvenance::ConservativeBound);
        assert_eq!(terms.min_notional, dec!(5));

        // Without its event there are no rules to compare, and an event itself has no book.
        assert_eq!(child.listing(None).unwrap().settlement.rules_hash, None);
        assert!(event.listing(None).is_none());
    }

    #[test]
    fn both_outcomes_come_from_the_yes_book() {
        // Trimmed from GET /token/orderbook on 2026-12-15.
        let raw: RawBook = serde_json::from_str(
            r#"{"asks":[{"price":"0.35","size":"12.000000000000000001"}],"bids":[{"price":"0.3","size":"20.519999999999999574"},{"price":"0.01","size":"388"}],
                "market":"cef7","timestamp":1797292933870,"tokenId":"7742"}"#,
        )
        .unwrap();
        let book = raw.snapshot(Timestamp::now()).unwrap();
        assert_eq!(
            book.asks[0].best(),
            Some(Level {
                price: dec!(0.35),
                size: dec!(12)
            })
        );
        // A yes bid at 0.30 is a no ask at 0.70.
        assert_eq!(
            book.asks[1].best(),
            Some(Level {
                price: dec!(0.70),
                size: dec!(20.519999)
            })
        );
        assert_eq!(book.asks[1].levels().len(), 2);
    }
}
