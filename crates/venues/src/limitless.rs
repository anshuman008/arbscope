//! Limitless (limitless.exchange): an order book on Base settling in USDC.
//!
//! Market data is public and needs no key. Many markets copy a Polymarket market, and say so:
//! `metadata.externalProvider` is `polymarket` and `metadata.externalSlug` is that market's
//! slug. The yes and no books mirror each other, so one request gives both outcomes' asks.
//!
//! Two fee schemes are live. Markets on the newer contracts (`venue.feeModuleType` is
//! `COLLATERAL`) charge takers `5% × (1 − price)` of the order's value in USDC. Older markets
//! charge a buyer in shares, 3% at prices up to 0.50 and less above; that curve is published
//! only as a table, so it is priced at its 3% ceiling and marked as a bound.

use arbscope_core::fees::{FeeModel, FeeProvenance};
use arbscope_core::model::{Ladder, Level};
use arbscope_core::rules;
use arbscope_core::settlement::{SettlementSpec, Structure};
use arbscope_core::terms::MarketTerms;
use jiff::Timestamp;
use reqwest::header::HeaderMap;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::de::Num;
use crate::http::{self, Budget, VenueError};
use crate::{BookSnapshot, Listing, PriceWindow, Terms, VenueId, chainlink_twap_feed};

pub const BASE: &str = "https://api.limitless.exchange";
/// Markets per page of the active list (the venue's maximum).
const PAGE: usize = 25;
/// Most pages read of one list. Bounds the work a misbehaving server can ask for.
const MAX_PAGES: usize = 400;
/// Most markets taken from the lists together, groups' outcome markets included.
const MAX_MARKETS: usize = 50_000;
/// Longest group title kept, in characters. It is copied to every outcome market.
const MAX_TITLE: usize = 300;
/// Taker fee on the newer contracts: `rate × (1 − price)` of the order's value.
const COLLATERAL_FEE: Decimal = Decimal::from_parts(5, 0, 0, false, 2);
/// Ceiling of the older contracts' buy fee, taken in shares.
const LEGACY_FEE_CEILING: Decimal = Decimal::from_parts(3, 0, 0, false, 2);
/// Shares and USDC both have six decimal places; book sizes arrive in raw units.
const DECIMALS: u32 = 6;
/// The venue does not publish a minimum order. One dollar is assumed.
const MIN_NOTIONAL: Decimal = Decimal::ONE;

pub struct Limitless {
    http: reqwest::Client,
    base: String,
    budget: Budget,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    #[serde(default)]
    data: Vec<Market>,
    #[serde(default)]
    total_markets_count: usize,
}

impl Limitless {
    pub fn new(base: &str) -> Result<Self, VenueError> {
        Ok(Self {
            http: http::client(HeaderMap::new())?,
            base: base.trim_end_matches('/').to_string(),
            // No limit is published. This stays inside what the venue's own site uses, and
            // gets through a few hundred mirrored markets' books in under a minute.
            budget: Budget::per_minute(360, 8),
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

    /// Every market open for trading on the order book: standalone markets and the outcome
    /// markets of groups, each knowing its group.
    pub async fn active_markets(&self) -> Result<Vec<Market>, VenueError> {
        let mut out = Vec::new();
        for kind in ["clob", "group"] {
            for page in 1..=MAX_PAGES {
                let number = page.to_string();
                let limit = PAGE.to_string();
                let query = [
                    ("page", number.as_str()),
                    ("limit", limit.as_str()),
                    ("tradeType", kind),
                ];
                let got: Page = self.get("/markets/active", &query).await?;
                let last = got.data.is_empty() || page * PAGE >= got.total_markets_count;
                for mut market in got.data {
                    let children = std::mem::take(&mut market.markets);
                    if children.is_empty() {
                        out.push(market);
                        continue;
                    }
                    let group = market.as_group();
                    for mut child in children {
                        child.group = Some(group.clone());
                        out.push(child);
                    }
                }
                if out.len() > MAX_MARKETS {
                    return Err(VenueError::Invalid(format!(
                        "Limitless listed more than {MAX_MARKETS} markets"
                    )));
                }
                if last {
                    break;
                }
            }
        }
        Ok(out)
    }

    /// One market. An outcome market of a group is given its group, read with a second
    /// request, so that it is described the same way here as in the active list.
    pub async fn market(&self, slug: &str) -> Result<Market, VenueError> {
        let mut market: Market = self
            .get(&format!("/markets/{}", http::segment(slug)?), &[])
            .await?;
        if let Some(group_slug) = market.group_slug.clone().filter(|g| !g.is_empty()) {
            let group: Market = self
                .get(&format!("/markets/{}", http::segment(&group_slug)?), &[])
                .await?;
            if !group.markets.iter().any(|child| child.slug == market.slug) {
                return Err(VenueError::Invalid(format!(
                    "Limitless group {group_slug} does not list {slug}"
                )));
            }
            market.group = Some(group.as_group());
        }
        Ok(market)
    }

    /// Both outcomes' asks.
    pub async fn book(&self, slug: &str) -> Result<BookSnapshot, VenueError> {
        let path = format!("/markets/{}/orderbook", http::segment(slug)?);
        let raw: RawBook = self.get(&path, &[]).await?;
        raw.snapshot(Timestamp::now())
    }
}

/// The group an outcome market belongs to, as the active list gives it.
#[derive(Clone, Debug)]
pub struct Group {
    pub title: String,
    pub slug: String,
    pub neg_risk: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Market {
    pub slug: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub description: Option<String>,
    /// `FUNDED` while trading.
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub expired: Option<bool>,
    /// Milliseconds since the epoch.
    #[serde(default)]
    pub expiration_timestamp: Option<i64>,
    #[serde(default)]
    pub start_at: Option<String>,
    #[serde(default)]
    pub trade_type: Option<String>,
    #[serde(default)]
    pub tokens: Option<Tokens>,
    #[serde(default)]
    pub collateral_token: Option<Collateral>,
    #[serde(default)]
    pub venue: Option<Contracts>,
    #[serde(default)]
    pub settings: Option<Settings>,
    #[serde(default)]
    pub metadata: Option<Metadata>,
    #[serde(default)]
    pub neg_risk_request_id: Option<String>,
    #[serde(default)]
    pub neg_risk_market_id: Option<String>,
    /// On an outcome market read by itself: the group it belongs to.
    #[serde(default)]
    pub group_slug: Option<String>,
    /// A group's outcome markets. Empty on a market.
    #[serde(default)]
    pub markets: Vec<Market>,
    #[serde(skip)]
    pub group: Option<Group>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Tokens {
    pub yes: String,
    pub no: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Collateral {
    #[serde(default)]
    pub symbol: Option<String>,
    #[serde(default)]
    pub decimals: Option<u32>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Contracts {
    #[serde(default)]
    pub fee_module_type: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    #[serde(default)]
    pub taker_delay_ms: Option<Num>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Metadata {
    #[serde(default)]
    pub fee: Option<bool>,
    #[serde(default)]
    pub external_provider: Option<String>,
    #[serde(default)]
    pub external_slug: Option<String>,
    #[serde(default)]
    pub group_slug: Option<String>,
    #[serde(default)]
    pub chainlink_data_stream: Option<ChainlinkStream>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainlinkStream {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub stream_type: Option<String>,
    #[serde(default)]
    pub twap_window_seconds: Option<i64>,
    #[serde(default)]
    pub stream_url: Option<String>,
    /// The pair as the rules write it, e.g. `BTC/USD`.
    #[serde(default)]
    pub pair: Option<String>,
}

impl Market {
    /// This market as the group of its outcome markets.
    fn as_group(&self) -> Group {
        Group {
            title: self.title.chars().take(MAX_TITLE).collect(),
            slug: self.slug.chars().take(MAX_TITLE).collect(),
            neg_risk: self.neg_risk_market_id.is_some(),
        }
    }

    /// The slug of the Polymarket market this one says it copies.
    pub fn polymarket_slug(&self) -> Option<&str> {
        let metadata = self.metadata.as_ref()?;
        if metadata.external_provider.as_deref() != Some("polymarket") {
            return None;
        }
        metadata
            .external_slug
            .as_deref()
            .map(str::trim)
            .filter(|slug| !slug.is_empty())
    }

    /// The price window this market asks about: a Chainlink 60-second TWAP stream, both ends
    /// of the window stated, and rules that say "Up" wins on greater-or-equal.
    pub fn window(&self) -> Option<PriceWindow> {
        let stream = self.metadata.as_ref()?.chainlink_data_stream.as_ref()?;
        if stream.enabled != Some(true)
            || stream.stream_type.as_deref() != Some("twap")
            || stream.twap_window_seconds != Some(60)
        {
            return None;
        }
        let url = stream.stream_url.as_deref()?.trim();
        let feed = chainlink_twap_feed(url)?;
        let pair = stream.pair.as_deref()?;
        if format!("chainlink:{}:twap60", pair.replace('/', "-").to_lowercase()) != feed {
            return None;
        }
        // The rule as one sentence: "Up" wins when the closing reading is at least the
        // opening one, both from the stream named in the structured data. Only the two
        // dates vary.
        let rules = rules::canonical(self.description.as_deref()?);
        let opening = format!(
            "This market will resolve to \"Up\" if the Chainlink {pair} 60-second TWAP ({url}) on "
        );
        let template = [
            opening.as_str(),
            " UTC is greater than or equal to the Price to Beat captured from the same TWAP on ",
            " UTC. Otherwise, this market will resolve to \"Down\".",
        ];
        if !crate::follows_template(&rules, &template) {
            return None;
        }
        let opens = self.start_at.as_deref()?.parse::<Timestamp>().ok()?;
        let closes = self.expiration_timestamp?;
        if closes % 1000 != 0 || opens.subsec_nanosecond() != 0 {
            return None;
        }
        PriceWindow::new(feed, opens.as_second(), closes / 1000)
    }

    /// `None` when the market has no pair of outcome tokens (it is a group).
    pub fn listing(&self) -> Option<Listing> {
        let tokens = self.tokens.as_ref()?;
        if tokens.yes.is_empty() || tokens.no.is_empty() || tokens.yes == tokens.no {
            return None;
        }
        if !http::path_segment(&self.slug) {
            return None;
        }
        let window = self.window();
        let description = self.description.as_deref().unwrap_or_default();
        let structure = match (&self.group, &self.neg_risk_request_id) {
            (Some(group), _) if group.neg_risk => Structure::NegRisk {
                event: group.slug.clone(),
            },
            (Some(group), None) => Structure::CategoricalChild {
                event: group.slug.clone(),
            },
            (_, Some(_)) => Structure::NegRisk {
                event: self
                    .metadata
                    .as_ref()
                    .and_then(|m| m.group_slug.clone())
                    .unwrap_or_default(),
            },
            (None, None) => Structure::Binary,
        };
        Some(
            Listing {
                venue: VenueId::Limitless,
                id: self.slug.clone(),
                title: match &self.group {
                    Some(group) => format!("{}: {}", group.title, self.title),
                    None => self.title.clone(),
                },
                url: Some(format!("https://limitless.exchange/markets/{}", self.slug)),
                outcomes: ["Yes".to_string(), "No".to_string()],
                // The venue's rules for a price window call its yes token "Up".
                aliases: match window {
                    Some(_) => [vec!["Up".to_string()], vec!["Down".to_string()]],
                    None => Default::default(),
                },
                tradable: self.status.as_deref() == Some("FUNDED")
                    && self.expired == Some(false)
                    && self.trade_type.as_deref() == Some("clob"),
                settlement: SettlementSpec {
                    structure,
                    resolution_authority: Some("limitless".to_string()),
                    underlying_question_id: None,
                    observation_deadline: None,
                    rules_hash: rules::hash(description),
                    canonicalization_version: rules::CANONICALIZATION_VERSION,
                },
                rules: rules::canonical(description),
                terms: self.terms(),
                volume_24h: None,
                book_keys: vec![self.slug.clone()],
                window,
                outcome_name: self.group.as_ref().map(|_| self.title.clone()),
            }
            .made_safe(),
        )
    }

    fn terms(&self) -> Terms {
        let unknown = |reason: &str| Terms::Unknown {
            reason: reason.to_string(),
        };
        let Some(collateral) = &self.collateral_token else {
            return unknown("venue did not name the collateral token");
        };
        if collateral.decimals != Some(DECIMALS) {
            return unknown("collateral does not have six decimal places");
        }
        let new_contracts = self
            .venue
            .as_ref()
            .and_then(|v| v.fee_module_type.as_deref());
        let charged = self.metadata.as_ref().and_then(|m| m.fee);
        let (fee, fee_provenance) = match (charged, new_contracts) {
            (None, _) => return unknown("venue did not say whether the market charges a fee"),
            (Some(false), _) => (FeeModel::None, FeeProvenance::Exact),
            (Some(true), Some("COLLATERAL")) => (
                FeeModel::ComplementOfPrice {
                    rate: COLLATERAL_FEE,
                },
                FeeProvenance::Exact,
            ),
            (Some(true), None) => (
                FeeModel::ShareFlat {
                    rate: LEGACY_FEE_CEILING,
                },
                FeeProvenance::ConservativeBound,
            ),
            (Some(true), Some(_)) => return unknown("unrecognised fee contract"),
        };
        let delay = self
            .settings
            .as_ref()
            .and_then(|s| s.taker_delay_ms)
            .map_or(Decimal::ZERO, |ms| ms.0);
        Terms::Known(MarketTerms {
            fee,
            fee_provenance,
            min_notional: MIN_NOTIONAL,
            min_size: Decimal::ZERO,
            fixed_cost: Decimal::ZERO,
            taker_delay: !delay.is_zero(),
            collateral: collateral.symbol.clone().unwrap_or_else(|| "USDC".into()),
        })
    }
}

/// The yes token's book, as the REST endpoint and the stream both send it.
#[derive(Debug, Deserialize)]
pub(crate) struct RawBook {
    #[serde(default)]
    asks: Vec<RawLevel>,
    #[serde(default)]
    bids: Vec<RawLevel>,
}

#[derive(Debug, Deserialize)]
struct RawLevel {
    price: Num,
    /// Raw units: a million to the share.
    size: Num,
}

impl RawBook {
    pub(crate) fn snapshot(self, received: Timestamp) -> Result<BookSnapshot, VenueError> {
        let unit = Decimal::from(10u64.pow(DECIMALS));
        let levels = |raw: Vec<RawLevel>| -> Vec<Level> {
            raw.into_iter()
                .map(|l| Level {
                    price: l.price.0,
                    size: (l.size.0 / unit)
                        .round_dp_with_strategy(DECIMALS, rust_decimal::RoundingStrategy::ToZero),
                })
                .filter(|l| !l.size.is_zero())
                .collect()
        };
        let invalid = |e| VenueError::Invalid(format!("Limitless book: {e}"));
        Ok(BookSnapshot {
            asks: [
                Ladder::new(levels(self.asks)).map_err(invalid)?,
                Ladder::from_complement_bids(levels(self.bids)).map_err(invalid)?,
            ],
            venue_time: None,
            received,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    // Trimmed from GET /markets/btc-up-or-down-5-min-1797310500 on 2026-12-15.
    const WINDOW: &str = r#"{"id":495191,"slug":"btc-up-or-down-5-min-1797310500",
        "title":"BTC Up or Down - 5 Min","status":"FUNDED","expired":false,
        "expirationTimestamp":1797310800000,"startAt":"2026-12-15T04:55:00.000Z",
        "tradeType":"clob","marketType":"single",
        "description":"<p>This market will resolve to \"Up\" if the <a href=\"https://data.chain.link/streams/btc-usd-twap-60s-streams\">Chainlink BTC/USD 60-second TWAP</a> on December 15, 2026, at 05:00 UTC is greater than or equal to the Price to Beat captured from the same TWAP on December 15, 2026, at 04:55 UTC. Otherwise, this market will resolve to \"Down\".</p>",
        "tokens":{"yes":"3757","no":"3397"},
        "collateralToken":{"address":"0x8335","decimals":6,"symbol":"USDC"},
        "venue":{"exchange":"0x05c7","feeModule":"0x7B6f","feeModuleType":"COLLATERAL"},
        "settings":{"minSize":"50000000","takerDelayMs":250},
        "metadata":{"fee":true,"externalSlug":"btc-updown-5m-1797310500",
          "externalProvider":"polymarket","isPolyArbitrage":true,
          "chainlinkDataStream":{"pair":"BTC/USD","enabled":true,"streamType":"twap",
            "streamUrl":"https://data.chain.link/streams/btc-usd-twap-60s-streams",
            "twapWindowSeconds":60}}}"#;

    #[test]
    fn a_price_window_market_is_read_from_its_structured_fields() {
        let market: Market = serde_json::from_str(WINDOW).unwrap();
        assert_eq!(market.polymarket_slug(), Some("btc-updown-5m-1797310500"));
        let listing = market.listing().unwrap();
        assert_eq!(
            listing.window,
            PriceWindow::new("chainlink:btc-usd:twap60".into(), 1797310500, 1797310800)
        );
        assert!(listing.outcome_is(0, "Up") && listing.outcome_is(1, "Down"));
        assert!(listing.tradable);
        let Terms::Known(terms) = listing.terms else {
            panic!("terms should be known");
        };
        assert_eq!(terms.fee, FeeModel::ComplementOfPrice { rate: dec!(0.05) });
        // The published example: 100 shares at $0.40 cost $40.00 plus a $1.20 fee.
        assert_eq!(terms.fee.cash_per_share(dec!(0.40)) * dec!(100), dec!(1.20));
        assert!(terms.taker_delay);
    }

    #[test]
    fn a_window_is_not_claimed_without_the_rule_or_the_feed() {
        let mut market: Market = serde_json::from_str(WINDOW).unwrap();
        market.description = Some("Resolves to \"Up\" if the price is higher.".into());
        assert_eq!(market.window(), None);
        assert!(market.listing().unwrap().aliases[0].is_empty());

        let mut market: Market = serde_json::from_str(WINDOW).unwrap();
        let stream = market
            .metadata
            .as_mut()
            .and_then(|m| m.chainlink_data_stream.as_mut())
            .unwrap();
        stream.twap_window_seconds = Some(300);
        assert_eq!(market.window(), None);

        // The same phrases with the outcomes the other way round are a different market.
        let mut market: Market = serde_json::from_str(WINDOW).unwrap();
        market.description = Some(
            "<p>This market will resolve to \"Down\" if the Chainlink BTC/USD 60-second TWAP is greater than or equal to the Price to Beat. Otherwise, this market will resolve to \"Up\".</p>".into(),
        );
        assert_eq!(market.window(), None);

        // A stream for another asset than the rules name.
        let mut market: Market = serde_json::from_str(WINDOW).unwrap();
        let stream = market
            .metadata
            .as_mut()
            .and_then(|m| m.chainlink_data_stream.as_mut())
            .unwrap();
        stream.stream_url = Some("https://data.chain.link/streams/eth-usd-twap-60s-streams".into());
        assert_eq!(market.window(), None);
    }

    #[test]
    fn an_identifier_that_could_name_another_path_is_refused() {
        let mut market: Market = serde_json::from_str(WINDOW).unwrap();
        for slug in ["a/../b", "a?x=1", "a#b", "..", "a b", ""] {
            market.slug = slug.into();
            assert!(market.listing().is_none(), "{slug:?}");
            assert!(http::segment(slug).is_err(), "{slug:?}");
        }
        assert!(http::segment("btc-up-or-down-5-min-1797310500").is_ok());
        assert!(http::segment("0x05c748E2f4DcDe0ec9Fa8DDc40DE6b867f923fa5").is_ok());
    }

    #[test]
    fn an_older_market_is_priced_at_the_fee_ceiling() {
        let mut market: Market = serde_json::from_str(WINDOW).unwrap();
        market.venue = None;
        let Terms::Known(terms) = market.listing().unwrap().terms else {
            panic!("terms should be known");
        };
        assert_eq!(terms.fee, FeeModel::ShareFlat { rate: dec!(0.03) });
        assert_eq!(terms.fee_provenance, FeeProvenance::ConservativeBound);

        market.metadata.as_mut().unwrap().fee = None;
        assert!(matches!(
            market.listing().unwrap().terms,
            Terms::Unknown { .. }
        ));
    }

    #[test]
    fn book_sizes_are_raw_units_and_no_asks_come_from_yes_bids() {
        let raw: RawBook = serde_json::from_str(
            r#"{"bids":[{"price":0.676,"size":100000000,"side":"BUY"},
                        {"price":0.675,"size":5000000,"side":"BUY"}],
                "asks":[{"price":0.69,"size":2500000,"side":"SELL"}],
                "tokenId":"3757","midpoint":0.683}"#,
        )
        .unwrap();
        let book = raw.snapshot(Timestamp::UNIX_EPOCH).unwrap();
        assert_eq!(
            book.asks[0].levels(),
            [Level {
                price: dec!(0.69),
                size: dec!(2.5)
            }]
        );
        assert_eq!(
            book.asks[1].best(),
            Some(Level {
                price: dec!(0.324),
                size: dec!(100)
            })
        );
    }

    #[test]
    fn a_group_outcome_carries_its_group() {
        let mut market: Market = serde_json::from_str(WINDOW).unwrap();
        market.metadata = None;
        market.title = "Bologna".into();
        market.group = Some(Group {
            title: "Bologna vs Palermo".into(),
            slug: "bologna-vs-palermo".into(),
            neg_risk: true,
        });
        let listing = market.listing().unwrap();
        assert_eq!(listing.title, "Bologna vs Palermo: Bologna");
        assert_eq!(
            listing.settlement.structure,
            Structure::NegRisk {
                event: "bologna-vs-palermo".into()
            }
        );
    }
}
