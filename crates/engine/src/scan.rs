//! One pass over every pair: discover, match, price, then confirm what was found.
//!
//! A result is only reported after it survives a second look: the venue's live trading rules
//! are read, both books are fetched again, and the pair is priced afresh. What is shown is
//! the second pricing.

use std::collections::{BTreeMap, HashMap};

use arbscope_core::sizing::{Limits, Outcome, Sizing};
use arbscope_core::terms::MarketTerms;
use arbscope_venues::limitless::Limitless;
use arbscope_venues::opinion::{self, Opinion};
use arbscope_venues::polymarket::{self, Polymarket, TokenBook};
use arbscope_venues::predict::{self, Predict};
use arbscope_venues::world::World;
use arbscope_venues::{BookSnapshot, Listing, PriceWindow, Terms, VenueError, VenueId};
use futures_util::{StreamExt, stream};
use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::Serialize;

use crate::evaluate::{Quote, evaluate, skew_ms};
use crate::log::EventLog;
use crate::matcher::{self, Pair, Policy, Rejection};
use crate::registry::Entry;

/// Pairs priced per round of book requests: one request to each venue.
const PAIRS_PER_ROUND: usize = 50;
/// Opinion, Limitless and World books are one request each, so their pairs go in smaller
/// rounds to keep a round's books close together in time.
const SINGLE_BOOKS_PER_ROUND: usize = 8;
/// Concurrent metadata requests. The per-venue budgets do the real pacing.
const CONCURRENCY: usize = 4;

#[derive(Clone, Debug, Serialize)]
pub struct Options {
    pub policy: Policy,
    /// Stop discovery after this many Predict.fun markets (busiest first).
    pub max_markets: usize,
    pub max_capital: Option<Decimal>,
    /// Smallest profit worth reporting, in collateral units.
    pub min_profit: Decimal,
    /// Two books that arrived further apart than this are not priced together.
    pub max_skew_ms: i64,
    /// Most results to confirm in one scan.
    pub max_confirmations: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            policy: Policy::default(),
            max_markets: 25_000,
            max_capital: None,
            min_profit: Decimal::new(1, 2),
            max_skew_ms: 3_000,
            max_confirmations: 40,
        }
    }
}

impl Options {
    fn limits(&self) -> Limits {
        Limits {
            max_capital: self.max_capital,
            set_increment: None,
        }
    }
}

/// Where every market went. The counts account for all of `predict_open`.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Funnel {
    /// Open Predict.fun markets read.
    pub predict_open: usize,
    /// Of those, markets that do not name exactly one Polymarket market.
    pub no_mirror: usize,
    /// Open Limitless markets read, and those that do not name a Polymarket market.
    pub limitless_open: usize,
    pub limitless_no_mirror: usize,
    /// Open World markets read, and those that are not a recurring price window.
    pub world_open: usize,
    pub world_no_window: usize,
    /// Reviewed pairs read from the registry.
    pub registry_entries: usize,
    /// Mirrors that were not paired, by reason.
    pub rejected: BTreeMap<String, usize>,
    /// Pairs eligible for pricing.
    pub paired: usize,
    /// Pairs with a coherent book from both venues.
    pub priced: usize,
    /// Pairs skipped because a book was missing, unusable or too far apart in time.
    pub unpriced: BTreeMap<String, usize>,
    /// Pairs showing a profit of at least the minimum on first look.
    pub observed: usize,
    /// Of those, pairs that were looked at a second time.
    pub rechecked: usize,
    /// Of those, pairs still showing it.
    pub confirmed: usize,
}

#[derive(Clone, Debug, Serialize)]
pub struct Rejected {
    pub venue: VenueId,
    /// That venue's market id.
    pub market: String,
    pub title: String,
    pub polymarket_condition: String,
    pub rejection: Rejection,
}

#[derive(Clone, Debug, Default)]
pub struct Discovery {
    pub funnel: Funnel,
    pub pairs: Vec<Pair>,
    pub rejected: Vec<Rejected>,
    /// Venues whose listings could not be read this time. Their pairs are missing from
    /// `pairs`, which says nothing about whether they still exist.
    pub failed: Vec<VenueId>,
}

/// A confirmed result.
#[derive(Clone, Debug, Serialize)]
pub struct Finding {
    pub pair: Pair,
    pub buy_a: usize,
    pub buy_b: usize,
    pub sizing: Sizing,
    /// Profit on the first look, for comparison with `sizing.profit`.
    pub first_profit: Decimal,
    pub skew_ms: i64,
    pub book_a: BookSnapshot,
    pub book_b: BookSnapshot,
}

#[derive(Debug, Default)]
pub struct Report {
    pub funnel: Funnel,
    pub findings: Vec<Finding>,
    /// Results that could not be rechecked because the confirmation limit was reached.
    pub unconfirmed: usize,
}

pub struct Scanner {
    pub polymarket: Polymarket,
    /// Absent without an API key; its mirrors are then not discovered.
    pub predict: Option<Predict>,
    pub opinion: Opinion,
    /// Absent when left out.
    pub limitless: Option<Limitless>,
    /// Absent without an API key.
    pub world: Option<World>,
    /// Reviewed pairs for venues that do not say what they mirror.
    pub registry: Vec<Entry>,
}

pub type Books = (BookSnapshot, BookSnapshot);

impl Scanner {
    /// Reads the venues' listings and pairs them: Predict.fun markets that name the
    /// Polymarket market they mirror, and the registry's reviewed pairs.
    pub async fn discover(&self, options: &Options) -> Result<Discovery, VenueError> {
        let mut out = Discovery::default();
        let markets = match &self.predict {
            Some(predict) => predict.open_markets(options.max_markets).await?,
            None => Vec::new(),
        };
        out.funnel.predict_open = markets.len();
        out.funnel.registry_entries = self.registry.len();
        let now = Timestamp::now();

        let mut mirrors = Vec::new();
        for market in &markets {
            match market.polymarket_condition() {
                Some(condition) => mirrors.push((condition, market)),
                None => out.funnel.no_mirror += 1,
            }
        }

        let mut conditions: Vec<String> = mirrors
            .iter()
            .map(|(condition, _)| condition.clone())
            .chain(self.registry.iter().map(|e| e.polymarket.to_lowercase()))
            .collect();
        conditions.sort_unstable();
        conditions.dedup();
        // Owned chunks: the requests run concurrently and must not borrow from this frame.
        let chunks: Vec<Vec<String>> = conditions
            .chunks(polymarket::CONDITIONS_PER_REQUEST)
            .map(<[String]>::to_vec)
            .collect();
        let venue = &self.polymarket;
        let fetched: Vec<_> = stream::iter(chunks)
            .map(|chunk| async move {
                let ids: Vec<&str> = chunk.iter().map(String::as_str).collect();
                venue.markets_by_condition(&ids).await
            })
            .buffer_unordered(CONCURRENCY)
            .collect()
            .await;
        let mut by_condition = HashMap::new();
        for page in fetched {
            for market in page? {
                if let Some(condition) = &market.condition_id {
                    by_condition.insert(condition.to_lowercase(), market);
                }
            }
        }
        let polymarket_listing = |condition: &str| {
            by_condition
                .get(condition)
                .ok_or(Rejection::CounterpartNotFound)?
                .listing()
                .ok_or(Rejection::NotBinary {
                    venue: VenueId::Polymarket,
                })
        };
        for (condition, market) in mirrors {
            let paired = (|| {
                let b = market.listing(now).ok_or(Rejection::NotBinary {
                    venue: VenueId::Predict,
                })?;
                matcher::pair(&polymarket_listing(&condition)?, &b, options.policy)
            })();
            record(
                &mut out,
                VenueId::Predict,
                market.id.to_string(),
                market.question.clone(),
                condition,
                paired,
            );
        }

        // Opinion events carry the rules for all their outcome markets: read each once.
        let mut events: HashMap<String, Result<opinion::Market, String>> = HashMap::new();
        for entry in &self.registry {
            let condition = entry.polymarket.to_lowercase();
            let listed = self.registry_listing(entry, &mut events).await;
            let title = listed.as_ref().map(|l| l.title.clone()).unwrap_or_default();
            let paired = listed.and_then(|b| {
                matcher::pair_reviewed(
                    &polymarket_listing(&condition)?,
                    &b,
                    entry.review(),
                    options.policy,
                )
            });
            record(
                &mut out,
                entry.venue,
                entry.market.clone(),
                title,
                condition,
                paired,
            );
        }
        self.linked(options, false, &mut out).await;
        // A pair that was reviewed and is also found automatically is one pair: the review,
        // which comes first, is the one kept.
        let mut seen = std::collections::HashSet::new();
        out.pairs
            .retain(|pair| seen.insert((pair.a.id.clone(), pair.b.venue, pair.b.id.clone())));
        out.funnel.paired = out.pairs.len();
        Ok(out)
    }

    /// Only the pairs made from recurring price windows. These markets live for minutes, so
    /// they are looked for far more often than everything else.
    pub async fn discover_windows(&self, options: &Options) -> Discovery {
        let mut out = Discovery::default();
        self.linked(options, true, &mut out).await;
        out
    }

    /// Whether any configured venue lists recurring price windows.
    pub fn follows_windows(&self) -> bool {
        self.limitless.is_some() || self.world.is_some()
    }

    /// Pairs found through a Polymarket slug: Limitless markets that name the market they
    /// copy, and World's recurring price windows, whose Polymarket counterpart has a slug
    /// made from the window itself. The slug only finds the candidate; the match is made by
    /// [`matcher::pair`] or [`matcher::pair_window`].
    ///
    /// A venue that cannot be read costs its own pairs, not the other's: it is named in
    /// `out.failed` and the rest carries on.
    async fn linked(&self, options: &Options, windows_only: bool, out: &mut Discovery) {
        let mut wanted: Vec<(Listing, String)> = Vec::new();
        let limitless = match &self.limitless {
            Some(limitless) => Some(limitless.active_markets().await),
            None => None,
        };
        let world = match &self.world {
            Some(world) => Some(world.active_markets().await),
            None => None,
        };
        for (venue, error) in [
            (
                VenueId::Limitless,
                limitless.as_ref().and_then(|r| r.as_ref().err()),
            ),
            (
                VenueId::World,
                world.as_ref().and_then(|r| r.as_ref().err()),
            ),
        ] {
            if let Some(e) = error {
                tracing::warn!("{} pairs left out: {e}", venue.name());
                out.failed.push(venue);
            }
        }
        if let Some(Ok(markets)) = &limitless {
            out.funnel.limitless_open = markets.len();
            for market in markets {
                let Some(slug) = market.polymarket_slug() else {
                    out.funnel.limitless_no_mirror += 1;
                    continue;
                };
                match market.listing() {
                    Some(listing) if windows_only && listing.window.is_none() => {}
                    Some(listing) => wanted.push((listing, slug.to_string())),
                    None => record(
                        out,
                        VenueId::Limitless,
                        market.slug.clone(),
                        market.title.clone(),
                        slug.to_string(),
                        Err(Rejection::NotBinary {
                            venue: VenueId::Limitless,
                        }),
                    ),
                }
            }
        }
        if let Some(Ok(markets)) = &world {
            out.funnel.world_open = markets.len();
            for market in markets {
                let found = market.listing().and_then(|listing| {
                    let slug = updown_slug(listing.window.as_ref()?)?;
                    Some((listing, slug))
                });
                match found {
                    Some(found) => wanted.push(found),
                    None => out.funnel.world_no_window += 1,
                }
            }
        }

        let mut slugs: Vec<String> = wanted.iter().map(|(_, slug)| slug.clone()).collect();
        slugs.sort_unstable();
        slugs.dedup();
        let chunks: Vec<Vec<String>> = slugs
            .chunks(polymarket::SLUGS_PER_REQUEST)
            .map(<[String]>::to_vec)
            .collect();
        let venue = &self.polymarket;
        let fetched: Vec<_> = stream::iter(chunks)
            .map(|chunk| async move {
                let slugs: Vec<&str> = chunk.iter().map(String::as_str).collect();
                venue.markets_by_slug(&slugs).await
            })
            .buffer_unordered(CONCURRENCY)
            .collect()
            .await;
        let mut by_slug = HashMap::new();
        for page in fetched {
            let page = match page {
                Ok(page) => page,
                Err(e) => {
                    // Without Polymarket's side nothing here can be matched.
                    tracing::warn!("Limitless and World pairs left out: {e}");
                    for venue in [VenueId::Limitless, VenueId::World] {
                        if !out.failed.contains(&venue) {
                            out.failed.push(venue);
                        }
                    }
                    return;
                }
            };
            for market in page {
                if let Some(slug) = market.slug.clone() {
                    by_slug.insert(slug, market);
                }
            }
        }
        let now = Timestamp::now().as_second();
        for (b, slug) in wanted {
            // A venue can go on listing a window for a while after it has closed.
            if b.window.as_ref().is_some_and(|w| w.closes <= now) {
                continue;
            }
            let paired = (|| {
                let a = by_slug
                    .get(&slug)
                    .ok_or(Rejection::CounterpartNotFound)?
                    .listing()
                    .ok_or(Rejection::NotBinary {
                        venue: VenueId::Polymarket,
                    })?;
                if b.window.is_some() {
                    matcher::pair_window(&a, &b, options.policy)
                } else {
                    matcher::pair(&a, &b, options.policy)
                }
            })();
            record(out, b.venue, b.id.clone(), b.title.clone(), slug, paired);
        }
    }

    /// The venue-side listing of a registry entry. A venue that cannot be read rejects the
    /// entry rather than failing discovery.
    async fn registry_listing(
        &self,
        entry: &Entry,
        events: &mut HashMap<String, Result<opinion::Market, String>>,
    ) -> Result<Listing, Rejection> {
        let venue = entry.venue;
        let unavailable = |detail: String| Rejection::Unavailable { venue, detail };
        let asked = |got: &str| {
            if got == entry.market {
                Ok(())
            } else {
                Err(unavailable(format!(
                    "asked for market {}, got {got}",
                    entry.market
                )))
            }
        };
        match venue {
            VenueId::Opinion => {}
            VenueId::Limitless => {
                let Some(limitless) = &self.limitless else {
                    return Err(unavailable("Limitless is left out".into()));
                };
                let market = limitless
                    .market(&entry.market)
                    .await
                    .map_err(|e| unavailable(e.to_string()))?;
                asked(&market.slug)?;
                return market.listing().ok_or(Rejection::NotBinary { venue });
            }
            VenueId::World => {
                let Some(world) = &self.world else {
                    return Err(unavailable("World needs WORLD_API_KEY".into()));
                };
                let market = world
                    .market(&entry.market)
                    .await
                    .map_err(|e| unavailable(e.to_string()))?;
                asked(&market.ticker)?;
                return market.listing().ok_or(Rejection::NotBinary { venue });
            }
            VenueId::Predict | VenueId::Polymarket => {
                return Err(unavailable("the registry does not cover this venue".into()));
            }
        }
        let market = self
            .opinion
            .market(&entry.market)
            .await
            .map_err(|e| unavailable(e.to_string()))?;
        if market.market_id.to_string() != entry.market {
            return Err(unavailable(format!(
                "asked for market {}, got {}",
                entry.market, market.market_id
            )));
        }
        let event = match &entry.event {
            None => None,
            Some(id) => {
                if !events.contains_key(id) {
                    let fetched = self.opinion.event(id).await.map_err(|e| e.to_string());
                    events.insert(id.clone(), fetched);
                }
                match &events[id] {
                    Ok(event) if event.market_id.to_string() == *id => Some(event),
                    Ok(event) => {
                        return Err(unavailable(format!(
                            "asked for event {id}, got {}",
                            event.market_id
                        )));
                    }
                    Err(e) => return Err(unavailable(e.clone())),
                }
            }
        };
        market.listing(event).ok_or(Rejection::NotBinary { venue })
    }

    /// The pair's current order terms on the venue paired with Polymarket. `Ok(Err(why))`
    /// means the venue answered and the market can no longer be priced.
    pub async fn fresh_terms_b(
        &self,
        pair: &Pair,
    ) -> Result<Result<MarketTerms, String>, VenueError> {
        // What the pair was made on must still hold: the same market, the same rules, the
        // same outcome names, the same price window.
        let current = |listing: Option<Listing>| match listing {
            Some(listing) if !listing.tradable => Err("not accepting orders".to_string()),
            Some(listing) if listing.id != pair.b.id => {
                Err(format!("asked for {}, got another market", pair.b.id))
            }
            Some(listing) if listing.settlement.rules_hash != pair.b.settlement.rules_hash => {
                Err("rules changed since the pair was made".to_string())
            }
            Some(listing)
                if listing.outcomes != pair.b.outcomes || listing.aliases != pair.b.aliases =>
            {
                Err("outcome names changed since the pair was made".to_string())
            }
            Some(listing) if listing.window != pair.b.window => {
                Err("no longer the same price window".to_string())
            }
            Some(listing) => match listing.terms {
                Terms::Known(terms) => Ok(terms),
                Terms::Unknown { reason } => Err(reason),
            },
            None => Err("no longer a two-outcome market".to_string()),
        };
        match pair.b.venue {
            VenueId::Predict => {
                let Some(predict) = &self.predict else {
                    return Ok(Err("Predict.fun is not configured".into()));
                };
                let market = predict.market(&pair.b.id).await?;
                Ok(current(market.listing(Timestamp::now())))
            }
            VenueId::Opinion => {
                let market = self.opinion.market(&pair.b.id).await?;
                Ok(match market.listing(None) {
                    Some(listing) if listing.tradable => Ok(opinion::terms()),
                    Some(_) => Err("not accepting orders".into()),
                    None => Err("no longer a two-outcome market".into()),
                })
            }
            VenueId::Limitless => {
                let Some(limitless) = &self.limitless else {
                    return Ok(Err("Limitless is left out".into()));
                };
                let market = limitless.market(&pair.b.id).await?;
                Ok(current(market.listing()))
            }
            VenueId::World => {
                let Some(world) = &self.world else {
                    return Ok(Err("World is not configured".into()));
                };
                let market = world.market(&pair.b.id).await?;
                Ok(current(market.listing()))
            }
            VenueId::Polymarket => Ok(Err("not a paired venue".into())),
        }
    }

    /// Discovers, prices and confirms.
    pub async fn scan(&self, options: &Options, log: &mut EventLog) -> Result<Report, VenueError> {
        log.write("scan_started", options);
        let Discovery {
            mut funnel,
            pairs,
            rejected,
            failed: _,
        } = self.discover(options).await?;
        for r in &rejected {
            log.write("pair_rejected", r);
        }

        // First look: every pair, in rounds of one request per venue.
        // Each with the direction it was seen in: the second look confirms that one.
        let mut observed: Vec<(Pair, usize, Decimal)> = Vec::new();
        for round in pairs.chunks(PAIRS_PER_ROUND) {
            let books = self.books(round).await;
            for (pair, books) in round.iter().zip(books) {
                match best(pair, books, options, None) {
                    Err(why) => *funnel.unpriced.entry(why).or_default() += 1,
                    Ok(seen) => {
                        funnel.priced += 1;
                        if let Some((quote, sizing, _)) = seen {
                            log.write(
                                "observed",
                                &serde_json::json!({
                                    "polymarket": pair.a.id, "venue": pair.b.venue,
                                    "market": pair.b.id, "quote": quote,
                                }),
                            );
                            observed.push((pair.clone(), quote.buy_a, sizing.profit));
                        }
                    }
                }
            }
        }
        funnel.observed = observed.len();

        // Second look, largest first.
        observed.sort_by(|x, y| y.2.cmp(&x.2));
        let unconfirmed = observed.len().saturating_sub(options.max_confirmations);
        observed.truncate(options.max_confirmations);
        funnel.rechecked = observed.len();
        let mut findings = Vec::new();
        for (pair, buy_a, first_profit) in observed {
            match self.confirm(pair, buy_a, first_profit, options).await {
                Ok(finding) => {
                    log.write("confirmed", &finding);
                    findings.push(finding);
                }
                Err(why) => log.write("not_confirmed", &why),
            }
        }
        funnel.confirmed = findings.len();
        findings.sort_by(|x, y| y.sizing.profit.cmp(&x.sizing.profit));
        log.write("scan_finished", &funnel);
        log.flush();
        Ok(Report {
            funnel,
            findings,
            unconfirmed,
        })
    }

    /// Reads the Polymarket CLOB's live rules for the pair, fetches both books again and
    /// reprices the direction seen on the first look (buying outcome `buy_a` on Polymarket).
    /// A profit that has moved to the other direction is a new observation, not a
    /// confirmation. Errors say why the result did not survive.
    pub async fn confirm(
        &self,
        mut pair: Pair,
        buy_a: usize,
        first_profit: Decimal,
        options: &Options,
    ) -> Result<Finding, serde_json::Value> {
        let gone = |pair: &Pair, why: String| {
            serde_json::json!({
                "polymarket": pair.a.id, "venue": pair.b.venue, "market": pair.b.id, "why": why,
            })
        };
        let clob = match self.polymarket.clob_market(&pair.a.id).await {
            Ok(clob) => clob,
            Err(e) => return Err(gone(&pair, e.to_string())),
        };
        pair.terms_a = match clob.confirm(&pair.a) {
            Ok(terms) => terms,
            Err(why) => return Err(gone(&pair, why)),
        };
        // The other venue's terms can have changed since discovery (a delay switching on).
        pair.terms_b = match self.fresh_terms_b(&pair).await {
            Ok(Ok(terms)) => terms,
            Ok(Err(why)) => {
                let why = format!("{}: {why}", pair.b.venue.name());
                return Err(gone(&pair, why));
            }
            Err(e) => return Err(gone(&pair, e.to_string())),
        };
        if let Err(rejection) = matcher::check_delay(&mut pair, options.policy) {
            return Err(gone(&pair, rejection.to_string()));
        }
        let books = self
            .books(std::slice::from_ref(&pair))
            .await
            .pop()
            .flatten();
        let Some((book_a, book_b)) = books.clone() else {
            return Err(gone(&pair, "a book was missing on the second look".into()));
        };
        match best(&pair, books, options, Some(buy_a)) {
            Ok(Some((quote, sizing, skew_ms))) => Ok(Finding {
                buy_a: quote.buy_a,
                buy_b: quote.buy_b,
                sizing,
                first_profit,
                skew_ms,
                book_a,
                book_b,
                pair,
            }),
            Ok(None) => Err(gone(
                &pair,
                "no longer profitable on the second look".into(),
            )),
            Err(why) => Err(gone(&pair, why)),
        }
    }

    /// Both venues' books for each pair. Pairs are fetched in rounds per venue, each round's
    /// requests made at the same moment. `None` where either side is missing; a failed
    /// request empties its round.
    pub async fn books(&self, pairs: &[Pair]) -> Vec<Option<Books>> {
        let mut out: Vec<Option<Books>> = vec![None; pairs.len()];
        // A window that has closed is being settled: whatever its books still show is not
        // an offer.
        let closed = |pair: &Pair| window_closed(pair, Timestamp::now().as_second());
        let of = |venue: VenueId| -> Vec<usize> {
            (0..pairs.len())
                .filter(|&i| pairs[i].b.venue == venue && !closed(&pairs[i]))
                .collect()
        };
        for round in of(VenueId::Predict).chunks(PAIRS_PER_ROUND) {
            let Some(predict) = &self.predict else { break };
            let ids: Vec<&str> = round.iter().map(|&i| pairs[i].b.id.as_str()).collect();
            debug_assert!(ids.len() <= predict::BOOKS_PER_REQUEST);
            let (a, b) = tokio::join!(self.polymarket_books(pairs, round), predict.books(&ids));
            match (a, b) {
                (Ok(mut a), Ok(b)) => {
                    let mut b: HashMap<_, _> = b.into_iter().collect();
                    for &i in round {
                        out[i] = joined(&mut a, &pairs[i]).zip(b.remove(&pairs[i].b.id));
                    }
                }
                (Err(e), _) | (_, Err(e)) => tracing::warn!("book round failed: {e}"),
            }
        }
        for venue in [VenueId::Opinion, VenueId::Limitless, VenueId::World] {
            for round in of(venue).chunks(SINGLE_BOOKS_PER_ROUND) {
                let each = round.iter().map(|&i| self.single_book(&pairs[i]));
                let (a, b) = tokio::join!(
                    self.polymarket_books(pairs, round),
                    futures_util::future::join_all(each)
                );
                match a {
                    Ok(mut a) => {
                        for (&i, book_b) in round.iter().zip(b) {
                            match book_b {
                                Ok(book_b) => out[i] = joined(&mut a, &pairs[i]).zip(book_b),
                                Err(e) => tracing::warn!("{} book failed: {e}", venue.name()),
                            }
                        }
                    }
                    Err(e) => tracing::warn!("book round failed: {e}"),
                }
            }
        }
        // The requests took time: a window may have closed while they were out.
        for (pair, books) in pairs.iter().zip(&mut out) {
            if closed(pair) {
                *books = None;
            }
        }
        out
    }

    /// The book of a pair's other venue, where that venue serves one market per request.
    async fn single_book(&self, pair: &Pair) -> Result<Option<BookSnapshot>, VenueError> {
        let Some(key) = pair.b.book_keys.first() else {
            return Ok(None);
        };
        Ok(match pair.b.venue {
            VenueId::Opinion => Some(self.opinion.book(key).await?),
            VenueId::Limitless => match &self.limitless {
                Some(limitless) => match limitless.book(key).await {
                    // Limitless takes a market's book away shortly before the market
                    // expires: no book, not a failure.
                    Err(VenueError::Status { status: 404, .. }) => None,
                    book => Some(book?),
                },
                None => None,
            },
            VenueId::World => match &self.world {
                Some(world) => Some(world.book(key).await?),
                None => None,
            },
            VenueId::Predict | VenueId::Polymarket => None,
        })
    }

    /// The Polymarket token books of the pairs at `indices`, by token id.
    async fn polymarket_books(
        &self,
        pairs: &[Pair],
        indices: &[usize],
    ) -> Result<HashMap<String, TokenBook>, VenueError> {
        let tokens: Vec<&str> = indices
            .iter()
            .flat_map(|&i| pairs[i].a.book_keys.iter().map(String::as_str))
            .collect();
        debug_assert!(tokens.len() <= polymarket::TOKENS_PER_REQUEST);
        Ok(self
            .polymarket
            .token_books(&tokens)
            .await?
            .into_iter()
            .collect())
    }
}

fn record(
    out: &mut Discovery,
    venue: VenueId,
    market: String,
    title: String,
    condition: String,
    paired: Result<Pair, Rejection>,
) {
    match paired {
        Ok(pair) => out.pairs.push(pair),
        Err(rejection) => {
            *out.funnel.rejected.entry(rejection.key()).or_default() += 1;
            out.rejected.push(Rejected {
                venue,
                market,
                title,
                polymarket_condition: condition,
                rejection,
            });
        }
    }
}

/// The slug Polymarket gives its market for a Chainlink price window: asset, length in
/// minutes, opening time. Used only to look the market up.
/// Whether the pair is made on a price window that has closed.
pub fn window_closed(pair: &Pair, now_s: i64) -> bool {
    [&pair.a, &pair.b]
        .iter()
        .any(|listing| listing.window.as_ref().is_some_and(|w| w.closes <= now_s))
}

pub fn updown_slug(window: &PriceWindow) -> Option<String> {
    let asset = window
        .feed
        .strip_prefix("chainlink:")?
        .strip_suffix("-usd:twap60")?;
    let length = window.closes - window.opens;
    (length % 60 == 0).then(|| format!("{asset}-updown-{}m-{}", length / 60, window.opens))
}

/// The pair's Polymarket book, from its two tokens' books.
fn joined(tokens: &mut HashMap<String, TokenBook>, pair: &Pair) -> Option<BookSnapshot> {
    match pair.a.book_keys.as_slice() {
        // Two pairs can share a Polymarket market, so the token books are left in place.
        [first, second] => tokens
            .get(first)
            .cloned()
            .zip(tokens.get(second).cloned())
            .map(|(x, y)| polymarket::snapshot(x, y)),
        _ => None,
    }
}

/// The better of the pair's two directions (or only the one buying outcome `direction` on
/// Polymarket), if it clears the minimum profit. `Err` names why the pair could not be priced
/// at all.
fn best(
    pair: &Pair,
    books: Option<Books>,
    options: &Options,
    direction: Option<usize>,
) -> Result<Option<(Quote, Sizing, i64)>, String> {
    let Some((book_a, book_b)) = books else {
        return Err("book_missing".into());
    };
    let skew = skew_ms(&book_a, &book_b);
    if skew > options.max_skew_ms {
        return Err("books_too_far_apart".into());
    }
    let quotes = evaluate(pair, &book_a, &book_b, options.limits());
    Ok(quotes
        .into_iter()
        .filter(|quote| direction.is_none_or(|buy_a| quote.buy_a == buy_a))
        .filter_map(|quote| match &quote.outcome {
            Outcome::Opportunity(sizing) if sizing.profit >= options.min_profit => {
                let sizing = sizing.clone();
                Some((quote, sizing, skew))
            }
            _ => None,
        })
        .max_by(|x, y| x.1.profit.cmp(&y.1.profit)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::tests::listing;
    use arbscope_core::model::{Ladder, Level};
    use arbscope_venues::VenueId;
    use jiff::{SignedDuration, Timestamp};
    use rust_decimal_macros::dec;

    fn book(received: Timestamp, first: Decimal, second: Decimal) -> BookSnapshot {
        let ladder = |price| {
            Ladder::new(vec![Level {
                price,
                size: dec!(100),
            }])
            .unwrap()
        };
        BookSnapshot {
            asks: [ladder(first), ladder(second)],
            venue_time: None,
            received,
        }
    }

    fn pair() -> Pair {
        let rules = "Resolves Yes if it happens.";
        matcher::pair(
            &listing(VenueId::Polymarket, ["Yes", "No"], rules),
            &listing(VenueId::Predict, ["Yes", "No"], rules),
            Policy::default(),
        )
        .unwrap()
    }

    #[test]
    fn reports_the_better_direction_above_the_minimum() {
        let now = Timestamp::now();
        // Yes 0.40 on a + No 0.55 on b = 0.95; the other way costs 1.15.
        let books = Some((
            book(now, dec!(0.40), dec!(0.65)),
            book(now, dec!(0.50), dec!(0.55)),
        ));
        let options = Options::default();
        let (quote, sizing, _) = best(&pair(), books.clone(), &options, None)
            .unwrap()
            .unwrap();
        assert_eq!((quote.buy_a, quote.buy_b), (0, 1));
        assert_eq!(sizing.profit, dec!(5.00));

        let picky = Options {
            min_profit: dec!(5.01),
            ..Options::default()
        };
        assert!(
            best(&pair(), books.clone(), &picky, None)
                .unwrap()
                .is_none()
        );
        // Asked for one direction only, the other's profit does not count.
        assert!(
            best(&pair(), books.clone(), &options, Some(0))
                .unwrap()
                .is_some()
        );
        assert!(best(&pair(), books, &options, Some(1)).unwrap().is_none());
    }

    #[test]
    fn books_that_arrived_far_apart_are_not_priced_together() {
        let now = Timestamp::now();
        let books = Some((
            book(now, dec!(0.40), dec!(0.65)),
            book(now - SignedDuration::from_secs(4), dec!(0.50), dec!(0.55)),
        ));
        assert_eq!(
            best(&pair(), books, &Options::default(), None).unwrap_err(),
            "books_too_far_apart"
        );
        assert_eq!(
            best(&pair(), None, &Options::default(), None).unwrap_err(),
            "book_missing"
        );
    }
}
