//! Polymarket: public market data from Gamma (market metadata) and the CLOB (books, live
//! trading rules). No key is needed.
//!
//! A market has one token per outcome, each with its own book. Gamma lists outcome labels and
//! token ids as parallel arrays; the CLOB's own record pairs them explicitly and is used to
//! confirm the mapping before a result is reported.

use arbscope_core::fees::{FeeModel, FeeProvenance};
use arbscope_core::model::{Ladder, Level};
use arbscope_core::rules;
use arbscope_core::settlement::{SettlementSpec, Structure};
use arbscope_core::terms::MarketTerms;
use jiff::Timestamp;
use reqwest::header::HeaderMap;
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::de::{Num, decimal_opt, json_list};
use crate::http::{self, Budget, VenueError};
use crate::{BookSnapshot, Listing, PriceWindow, Terms, VenueId, same_label};

pub const GAMMA: &str = "https://gamma-api.polymarket.com";
pub const CLOB: &str = "https://clob.polymarket.com";
/// Condition ids per Gamma request (they travel in the query string).
pub const CONDITIONS_PER_REQUEST: usize = 40;
/// Tokens per book request.
pub const TOKENS_PER_REQUEST: usize = 100;
/// Market slugs asked for in one Gamma request.
pub const SLUGS_PER_REQUEST: usize = 20;
/// Marketable buys below this value are rejected, in collateral units.
const MIN_NOTIONAL: Decimal = Decimal::ONE;

pub struct Polymarket {
    http: reqwest::Client,
    gamma: String,
    clob: String,
    gamma_budget: Budget,
    clob_budget: Budget,
}

impl Polymarket {
    pub fn new() -> Result<Self, VenueError> {
        Self::with_bases(GAMMA, CLOB)
    }

    pub fn with_bases(gamma: &str, clob: &str) -> Result<Self, VenueError> {
        Ok(Self {
            http: http::client(HeaderMap::new())?,
            gamma: gamma.trim_end_matches('/').to_string(),
            clob: clob.trim_end_matches('/').to_string(),
            gamma_budget: Budget::per_minute(600, 10),
            clob_budget: Budget::per_minute(480, 10),
        })
    }

    /// Markets for up to [`CONDITIONS_PER_REQUEST`] condition ids. Unknown ids are absent.
    pub async fn markets_by_condition(&self, ids: &[&str]) -> Result<Vec<Market>, VenueError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        if ids.len() > CONDITIONS_PER_REQUEST {
            return Err(VenueError::Invalid(format!(
                "{} conditions requested at once; the limit is {CONDITIONS_PER_REQUEST}",
                ids.len()
            )));
        }
        let url = format!("{}/markets", self.gamma);
        let limit = ids.len().to_string();
        let mut query: Vec<(&str, &str)> = ids.iter().map(|id| ("condition_ids", *id)).collect();
        query.push(("limit", limit.as_str()));
        http::json(&self.gamma_budget, &url, || {
            self.http.get(&url).query(&query)
        })
        .await
    }

    /// Markets for up to [`SLUGS_PER_REQUEST`] market slugs. Unknown slugs are absent.
    pub async fn markets_by_slug(&self, slugs: &[&str]) -> Result<Vec<Market>, VenueError> {
        if slugs.is_empty() {
            return Ok(Vec::new());
        }
        if slugs.len() > SLUGS_PER_REQUEST {
            return Err(VenueError::Invalid(format!(
                "{} slugs requested at once; the limit is {SLUGS_PER_REQUEST}",
                slugs.len()
            )));
        }
        let url = format!("{}/markets", self.gamma);
        let limit = slugs.len().to_string();
        let mut query: Vec<(&str, &str)> = slugs.iter().map(|slug| ("slug", *slug)).collect();
        query.push(("limit", limit.as_str()));
        http::json(&self.gamma_budget, &url, || {
            self.http.get(&url).query(&query)
        })
        .await
    }

    /// One market by its Gamma id (the number in a market's API record).
    pub async fn market_by_id(&self, gamma_id: &str) -> Result<Market, VenueError> {
        let url = format!("{}/markets/{gamma_id}", self.gamma);
        http::json(&self.gamma_budget, &url, || self.http.get(&url)).await
    }

    /// The CLOB's own record of a market: tokens by outcome, fee, order rules.
    pub async fn clob_market(&self, condition_id: &str) -> Result<ClobMarket, VenueError> {
        let url = format!(
            "{}/clob-markets/{}",
            self.clob,
            http::segment(condition_id)?
        );
        http::json(&self.clob_budget, &url, || self.http.get(&url)).await
    }

    /// Books for up to [`TOKENS_PER_REQUEST`] tokens, keyed by token id. Tokens the venue
    /// leaves out are absent.
    pub async fn token_books(
        &self,
        tokens: &[&str],
    ) -> Result<Vec<(String, TokenBook)>, VenueError> {
        if tokens.is_empty() {
            return Ok(Vec::new());
        }
        if tokens.len() > TOKENS_PER_REQUEST {
            return Err(VenueError::Invalid(format!(
                "{} token books requested at once; the limit is {TOKENS_PER_REQUEST}",
                tokens.len()
            )));
        }
        let url = format!("{}/books", self.clob);
        let body: Vec<_> = tokens
            .iter()
            .map(|t| serde_json::json!({ "token_id": t }))
            .collect();
        let raw: Vec<RawBook> =
            http::json(&self.clob_budget, &url, || self.http.post(&url).json(&body)).await?;
        let received = Timestamp::now();
        raw.into_iter()
            .map(|book| {
                let token = book.asset_id.clone();
                Ok((token, book.into_token_book(received)?))
            })
            .collect()
    }
}

/// One token's asks.
#[derive(Clone, Debug)]
pub struct TokenBook {
    pub asks: Ladder,
    pub venue_time: Option<Timestamp>,
    pub received: Timestamp,
}

/// Joins the two tokens' books into one snapshot. The older timestamps win, so the snapshot
/// is never reported fresher than its staler half.
pub fn snapshot(first: TokenBook, second: TokenBook) -> BookSnapshot {
    BookSnapshot {
        venue_time: match (first.venue_time, second.venue_time) {
            (Some(a), Some(b)) => Some(a.min(b)),
            _ => None,
        },
        received: first.received.min(second.received),
        asks: [first.asks, second.asks],
    }
}

#[derive(Debug, Deserialize)]
struct RawBook {
    asset_id: String,
    #[serde(default)]
    asks: Vec<RawLevel>,
    /// Milliseconds since the epoch, as a string.
    #[serde(default)]
    timestamp: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawLevel {
    price: Num,
    size: Num,
}

impl RawBook {
    fn into_token_book(self, received: Timestamp) -> Result<TokenBook, VenueError> {
        let levels = self
            .asks
            .iter()
            .map(|l| Level {
                price: l.price.0,
                size: l.size.0,
            })
            .collect();
        Ok(TokenBook {
            asks: Ladder::new(levels).map_err(|e| {
                VenueError::Invalid(format!("Polymarket book {}: {e}", self.asset_id))
            })?,
            venue_time: self
                .timestamp
                .and_then(|t| t.parse::<i64>().ok())
                .and_then(|ms| Timestamp::from_millisecond(ms).ok()),
            received,
        })
    }
}

/// A Gamma market record. Every field the venue might omit is optional, and an omitted field
/// is never read as a favourable default.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Market {
    pub id: String,
    #[serde(default)]
    pub question: String,
    #[serde(default)]
    pub condition_id: Option<String>,
    #[serde(default)]
    pub slug: Option<String>,
    #[serde(default, deserialize_with = "json_list")]
    pub outcomes: Vec<String>,
    #[serde(default, deserialize_with = "json_list")]
    pub clob_token_ids: Vec<String>,
    /// "v2" markets trade the ids in `position_ids`.
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub position_ids: Option<Vec<String>>,
    #[serde(default)]
    pub closed: Option<bool>,
    #[serde(default)]
    pub accepting_orders: Option<bool>,
    #[serde(default)]
    pub neg_risk: Option<bool>,
    #[serde(default, rename = "negRiskMarketID")]
    pub neg_risk_market_id: Option<String>,
    #[serde(default)]
    pub fees_enabled: Option<bool>,
    #[serde(default)]
    pub fee_schedule: Option<FeeSchedule>,
    #[serde(default, deserialize_with = "decimal_opt")]
    pub order_min_size: Option<Decimal>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default, rename = "questionID")]
    pub question_id: Option<String>,
    #[serde(default)]
    pub resolved_by: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    /// Where the answer is read from, when the venue names a page.
    #[serde(default)]
    pub resolution_source: Option<String>,
    /// When the period the question is about begins (recurring price markets).
    #[serde(default)]
    pub event_start_time: Option<String>,
    #[serde(default, rename = "volume24hr", deserialize_with = "decimal_opt")]
    pub volume_24h: Option<Decimal>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct FeeSchedule {
    pub rate: Num,
    pub exponent: Num,
}

impl Market {
    /// `None` when the market does not have exactly two outcomes with a token each.
    pub fn listing(&self) -> Option<Listing> {
        let tokens = if self.version.as_deref() == Some("v2") {
            self.position_ids.as_deref()?
        } else {
            &self.clob_token_ids
        };
        let [first, second] = self.outcomes.as_slice() else {
            return None;
        };
        let [token_first, token_second] = tokens else {
            return None;
        };
        if token_first == token_second || token_first.is_empty() || token_second.is_empty() {
            return None;
        }
        let condition = self.condition_id.as_ref()?.to_lowercase();
        let structure = match self.neg_risk {
            Some(false) => Structure::Binary,
            Some(true) => Structure::NegRisk {
                event: self.neg_risk_market_id.clone().unwrap_or_default(),
            },
            None => Structure::Other,
        };
        let description = self.description.as_deref().unwrap_or_default();
        Some(
            Listing {
                venue: VenueId::Polymarket,
                id: condition,
                title: self.question.clone(),
                url: self
                    .slug
                    .as_ref()
                    .map(|slug| format!("https://polymarket.com/market/{slug}")),
                outcomes: [first.trim().to_string(), second.trim().to_string()],
                aliases: Default::default(),
                tradable: self.closed == Some(false) && self.accepting_orders == Some(true),
                settlement: SettlementSpec {
                    structure,
                    resolution_authority: self.resolved_by.as_ref().map(|a| a.to_lowercase()),
                    underlying_question_id: self.question_id.as_ref().map(|q| q.to_lowercase()),
                    observation_deadline: None,
                    rules_hash: rules::hash(description),
                    canonicalization_version: rules::CANONICALIZATION_VERSION,
                },
                rules: rules::canonical(description),
                terms: self.terms(),
                volume_24h: self.volume_24h,
                book_keys: vec![token_first.clone(), token_second.clone()],
                window: self.window(),
                outcome_name: None,
            }
            .made_safe(),
        )
    }

    /// The price window this market asks about, when its resolution source is a Chainlink
    /// 60-second TWAP stream, its rules say "Up" wins on greater-or-equal, and it states both
    /// ends of the window.
    pub fn window(&self) -> Option<PriceWindow> {
        let feed = crate::chainlink_twap_feed(self.resolution_source.as_deref()?)?;
        let source = self.resolution_source.as_deref()?.trim();
        let rules = rules::canonical(self.description.as_deref()?);
        // The rule as one sentence: "Up" wins when the closing reading is at least the
        // opening one. Only the asset's name varies.
        let template = [
            "This market will resolve to \"Up\" if the 60-second time-weighted average price (TWAP) of ",
            ", generated by Chainlink, at the end of the specified time range is greater than or equal to the 60-second TWAP at the beginning of that range. Otherwise, it will resolve to \"Down\".",
        ];
        if !(crate::follows_template(&rules, &template)
            && rules.contains(source)
            && self.outcomes.len() == 2
            && same_label(&self.outcomes[0], "Up")
            && same_label(&self.outcomes[1], "Down"))
        {
            return None;
        }
        // A reading taken part-way through a second is not the reading on the second.
        let seconds = |text: &Option<String>| -> Option<i64> {
            let at = text.as_deref()?.parse::<Timestamp>().ok()?;
            (at.subsec_nanosecond() == 0).then(|| at.as_second())
        };
        PriceWindow::new(
            feed,
            seconds(&self.event_start_time)?,
            seconds(&self.end_date)?,
        )
    }

    fn fee(&self) -> Option<FeeModel> {
        match (self.fees_enabled, &self.fee_schedule) {
            (Some(false), _) => Some(FeeModel::None),
            (_, Some(schedule)) => Some(FeeModel::VarianceCurve {
                rate: schedule.rate.0,
                exponent: whole(schedule.exponent.0)?,
            }),
            _ => None,
        }
    }

    fn terms(&self) -> Terms {
        let unknown = |reason: String| Terms::Unknown { reason };
        let Some(fee) = self.fee() else {
            return unknown("venue did not state a fee schedule".into());
        };
        if let Err(e) = fee.validate() {
            return unknown(e.to_string());
        }
        let Some(min_size) = self.order_min_size.filter(|s| *s > Decimal::ZERO) else {
            return unknown("venue did not state a minimum order size".into());
        };
        Terms::Known(MarketTerms {
            fee,
            fee_provenance: FeeProvenance::Exact,
            min_notional: MIN_NOTIONAL,
            min_size,
            fixed_cost: Decimal::ZERO,
            // Gamma does not say. `ClobMarket::confirm` does.
            taker_delay: false,
            collateral: "USD".to_string(),
        })
    }
}

fn whole(value: Decimal) -> Option<u32> {
    value.is_integer().then(|| u32::try_from(value).ok())?
}

/// `GET /clob-markets/{condition_id}`.
#[derive(Clone, Debug, Deserialize)]
pub struct ClobMarket {
    #[serde(rename = "c")]
    pub condition_id: String,
    #[serde(rename = "ao", default)]
    pub accepting_orders: bool,
    #[serde(rename = "mos")]
    pub min_order_size: Num,
    /// Marketable orders are held before matching.
    #[serde(rename = "itode", default)]
    pub taker_delay: bool,
    #[serde(rename = "t", default)]
    pub tokens: Vec<ClobToken>,
    #[serde(rename = "fd", default)]
    pub fee: Option<ClobFee>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ClobToken {
    #[serde(rename = "t")]
    pub token_id: String,
    #[serde(rename = "o")]
    pub outcome: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ClobFee {
    #[serde(rename = "r")]
    pub rate: Num,
    #[serde(rename = "e")]
    pub exponent: Num,
}

impl ClobMarket {
    /// Checks a listing built from Gamma against the CLOB's record and returns the terms to
    /// price with. Any disagreement is an error: the listing is not priced.
    pub fn confirm(&self, listing: &Listing) -> Result<MarketTerms, String> {
        let Terms::Known(terms) = &listing.terms else {
            return Err("terms were not known to begin with".into());
        };
        if !self.condition_id.eq_ignore_ascii_case(&listing.id) {
            return Err("CLOB returned a different market".into());
        }
        if !self.accepting_orders {
            return Err("CLOB is not accepting orders".into());
        }
        if self.tokens.len() != 2 || listing.book_keys.len() != 2 {
            return Err("CLOB market does not have two tokens".into());
        }
        for (label, token) in listing.outcomes.iter().zip(&listing.book_keys) {
            let agrees = self
                .tokens
                .iter()
                .any(|t| t.token_id == *token && same_label(&t.outcome, label));
            if !agrees {
                return Err(format!("CLOB disagrees on the token for outcome {label:?}"));
            }
        }
        let fee = match &self.fee {
            Some(fee) if fee.rate.0.is_zero() => FeeModel::None,
            Some(fee) => FeeModel::VarianceCurve {
                rate: fee.rate.0,
                exponent: whole(fee.exponent.0).ok_or("CLOB fee exponent is not a whole number")?,
            },
            None => return Err("CLOB did not state a fee".into()),
        };
        let zero_rate = matches!(terms.fee, FeeModel::VarianceCurve { rate, .. } if rate.is_zero());
        if fee != terms.fee && !(fee == FeeModel::None && zero_rate) {
            return Err("CLOB fee disagrees with Gamma".into());
        }
        if self.min_order_size.0 <= Decimal::ZERO {
            return Err("CLOB minimum order size is not positive".into());
        }
        Ok(MarketTerms {
            fee,
            min_size: self.min_order_size.0.max(terms.min_size),
            taker_delay: self.taker_delay,
            ..terms.clone()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    // Shaped like GET /markets?condition_ids=… (Gamma), trimmed.
    const MARKET: &str = r#"{"id":"7697159","question":"Bitcoin Up or Down - December 10, 12:00AM-12:05AM ET",
        "conditionId":"0xABC1","slug":"btc-updown-5m-1796878800",
        "outcomes":"[\"Up\", \"Down\"]","clobTokenIds":"[\"111\", \"222\"]",
        "endDate":"2026-12-10T05:05:00Z","closed":false,"acceptingOrders":true,"negRisk":false,
        "feesEnabled":true,"feeSchedule":{"exponent":1,"rate":0.05,"takerOnly":true,"rebateRate":0.2},
        "orderMinSize":5,"questionID":"0xQ1","resolvedBy":"0xUMA",
        "description":"This market will resolve to \"Up\" if the price rises."}"#;

    fn clob() -> ClobMarket {
        serde_json::from_str(
            r#"{"ao":true,"itode":true,"mos":5,"mts":0.001,"c":"0xabc1","fd":{"r":0.05,"e":1},
                "t":[{"o":"Down","t":"222"},{"o":"Up","t":"111"}]}"#,
        )
        .unwrap()
    }

    // Trimmed from GET /markets?slug=btc-updown-5m-1797310500 (Gamma) on 2026-12-15.
    const WINDOW: &str = r#"{"id":"7700001","question":"Bitcoin Up or Down - December 14, 11:55PM-12:00AM ET",
        "conditionId":"0x0105","slug":"btc-updown-5m-1797310500",
        "outcomes":"[\"Up\", \"Down\"]","clobTokenIds":"[\"462\", \"463\"]",
        "resolutionSource":"https://data.chain.link/streams/btc-usd-twap-60s-streams",
        "eventStartTime":"2026-12-15T04:55:00Z","endDate":"2026-12-15T05:00:00Z",
        "closed":false,"acceptingOrders":true,"negRisk":false,"orderMinSize":5,
        "feesEnabled":true,"feeSchedule":{"exponent":1,"rate":0.05},
        "description":"This market will resolve to \"Up\" if the 60-second time-weighted average price (TWAP) of Bitcoin, generated by Chainlink, at the end of the specified time range is greater than or equal to the 60-second TWAP at the beginning of that range. Otherwise, it will resolve to \"Down\".\nThe resolution source for this market is information from Chainlink, specifically the BTC/USD TWAP data stream available at https://data.chain.link/streams/btc-usd-twap-60s-streams."}"#;

    #[test]
    fn a_price_window_needs_the_stream_both_times_and_the_rule() {
        let market: Market = serde_json::from_str(WINDOW).unwrap();
        assert_eq!(
            market.listing().unwrap().window,
            PriceWindow::new("chainlink:btc-usd:twap60".into(), 1797310500, 1797310800)
        );

        // An hourly market read from an exchange candle is not this kind of window.
        let mut other = market.clone();
        other.resolution_source = Some("https://www.binance.com/en/trade/BTC_USDT".into());
        assert_eq!(other.window(), None);

        let mut other = market.clone();
        other.event_start_time = None;
        assert_eq!(other.window(), None);

        let mut other = market.clone();
        other.description = Some("Resolves to \"Up\" if the price is strictly greater.".into());
        assert_eq!(other.window(), None);

        // The same phrases with the outcomes the other way round are a different market.
        let mut other = market.clone();
        other.description = Some(
            market
                .description
                .clone()
                .unwrap()
                .replace("\"Up\"", "\"X\"")
                .replace("\"Down\"", "\"Up\"")
                .replace("\"X\"", "\"Down\""),
        );
        assert_eq!(other.window(), None);

        let mut other = market.clone();
        other.end_date = Some("2026-12-15T05:00:00.900Z".into());
        assert_eq!(other.window(), None);

        // The fixture above has no stream and no start time.
        let plain: Market = serde_json::from_str(MARKET).unwrap();
        assert_eq!(plain.listing().unwrap().window, None);
    }

    #[test]
    fn a_chainlink_stream_page_names_its_feed() {
        use crate::chainlink_twap_feed as feed;
        assert_eq!(
            feed("https://data.chain.link/streams/eth-usd-twap-60s-streams/"),
            Some("chainlink:eth-usd:twap60".into())
        );
        assert_eq!(feed("https://data.chain.link/streams/btc-usd"), None);
        assert_eq!(
            feed("https://example.com/streams/btc-usd-twap-60s-streams"),
            None
        );
        assert_eq!(
            feed("https://data.chain.link/streams/../x-twap-60s-streams"),
            None
        );
    }

    #[test]
    fn listing_from_gamma_market() {
        let market: Market = serde_json::from_str(MARKET).unwrap();
        let listing = market.listing().unwrap();
        assert_eq!(listing.id, "0xabc1");
        assert_eq!(listing.outcomes, ["Up", "Down"]);
        assert_eq!(listing.book_keys, ["111", "222"]);
        assert!(listing.tradable);
        assert_eq!(listing.settlement.structure, Structure::Binary);
        let Terms::Known(terms) = &listing.terms else {
            panic!("terms should be known");
        };
        assert_eq!(
            terms.fee,
            FeeModel::VarianceCurve {
                rate: dec!(0.05),
                exponent: 1
            }
        );
        assert_eq!(terms.min_size, dec!(5));
    }

    #[test]
    fn omitted_fields_are_not_read_as_favourable() {
        let market: Market = serde_json::from_str(
            r#"{"id":"1","question":"q","conditionId":"0x1",
                "outcomes":"[\"Yes\",\"No\"]","clobTokenIds":"[\"1\",\"2\"]"}"#,
        )
        .unwrap();
        let listing = market.listing().unwrap();
        assert!(!listing.tradable);
        assert_eq!(listing.settlement.structure, Structure::Other);
        assert_eq!(listing.settlement.rules_hash, None);
        assert!(matches!(listing.terms, Terms::Unknown { .. }));
        let not_binary: Market = serde_json::from_str(
            r#"{"id":"1","conditionId":"0x1","outcomes":"[\"A\",\"B\",\"C\"]"}"#,
        )
        .unwrap();
        assert!(not_binary.listing().is_none());
    }

    #[test]
    fn fees_disabled_means_no_fee() {
        let mut market: Market = serde_json::from_str(MARKET).unwrap();
        market.fees_enabled = Some(false);
        let Terms::Known(terms) = market.listing().unwrap().terms else {
            panic!("terms should be known");
        };
        assert_eq!(terms.fee, FeeModel::None);
    }

    #[test]
    fn clob_confirms_tokens_fee_and_delay() {
        let market: Market = serde_json::from_str(MARKET).unwrap();
        let listing = market.listing().unwrap();
        let terms = clob().confirm(&listing).unwrap();
        assert!(terms.taker_delay);
        assert_eq!(terms.min_size, dec!(5));

        let mut swapped = clob();
        swapped.tokens[0].outcome = "Up".into();
        swapped.tokens[1].outcome = "Down".into();
        assert!(swapped.confirm(&listing).unwrap_err().contains("token"));

        let mut other_fee = clob();
        other_fee.fee.as_mut().unwrap().rate = Num(dec!(0.01));
        assert!(other_fee.confirm(&listing).unwrap_err().contains("fee"));

        let mut closed = clob();
        closed.accepting_orders = false;
        assert!(closed.confirm(&listing).is_err());
    }

    #[test]
    fn token_books_join_with_the_staler_time() {
        let raw: Vec<RawBook> = serde_json::from_str(
            r#"[{"asset_id":"111","timestamp":"1796888420135","asks":[{"price":"0.53","size":"120.5"},{"price":"0.52","size":"10"}],"bids":[]},
                {"asset_id":"222","timestamp":"1796888420000","asks":[]}]"#,
        )
        .unwrap();
        let now = Timestamp::now();
        let mut books = raw.into_iter().map(|b| b.into_token_book(now).unwrap());
        let joined = snapshot(books.next().unwrap(), books.next().unwrap());
        assert_eq!(joined.asks[0].best().unwrap().price, dec!(0.52));
        assert!(joined.asks[1].is_empty());
        assert_eq!(joined.venue_time.unwrap().as_millisecond(), 1796888420000);
    }
}
