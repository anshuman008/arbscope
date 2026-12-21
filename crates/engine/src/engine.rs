//! The engine: a deterministic function from timed inputs to opportunity events.
//!
//! It owns all state (the registry of pairs, the book store, the open tracks) and performs no
//! I/O and reads no clock. Feeding it the same inputs with the same times produces the same
//! events, so a recorded run can be replayed exactly.
//!
//! One track exists per pair and direction. It is `Opened` the first time a profit of at least
//! the minimum is seen, becomes `Revalidated` once **both** legs have been observed again and
//! the profit is still there, and is `Closed` the moment it is not, or a leg's book stops
//! being trustworthy. Neither state says anything about whether an order would fill.

use std::collections::{BTreeMap, HashMap};

use arbscope_core::sizing::{Limits, Outcome, Sizing};
use arbscope_core::terms::MarketTerms;
use arbscope_venues::{BookSnapshot, VenueId};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::evaluate::watch_outcomes;
use crate::matcher::{Flag, Pair, Policy};
use crate::store::{BookStore, ListingKey, LiveBook, Millis};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    pub policy: Policy,
    pub max_capital: Option<Decimal>,
    /// Smallest profit that opens a track.
    pub min_profit: Decimal,
    /// The two legs' books must have been observed within this long of each other.
    pub max_skew_ms: Millis,
    /// A book older than this is not used.
    pub max_age_ms: Millis,
    /// How long a streamed book stays in use after its stream missed an update, while the
    /// stream fetches a fresh one.
    #[serde(default = "default_resync_grace_ms")]
    pub resync_grace_ms: Millis,
    /// How long a venue's streamed books stay in use after its stream went down, while it
    /// reconnects.
    #[serde(default = "default_reconnect_grace_ms")]
    pub reconnect_grace_ms: Millis,
}

fn default_reconnect_grace_ms() -> Millis {
    10_000
}

fn default_resync_grace_ms() -> Millis {
    2_000
}

impl Default for Config {
    fn default() -> Self {
        Self {
            policy: Policy::default(),
            max_capital: None,
            min_profit: Decimal::new(1, 2),
            max_skew_ms: 3_000,
            max_age_ms: 90_000,
            resync_grace_ms: default_resync_grace_ms(),
            reconnect_grace_ms: default_reconnect_grace_ms(),
        }
    }
}

/// Everything that can happen to the engine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Input {
    /// The full set of pairs. Replaces the previous set.
    Registry { pairs: Vec<Pair> },
    /// A listing's book was observed.
    Book {
        listing: ListingKey,
        book: BookSnapshot,
        /// Maintained by a live stream rather than fetched once.
        #[serde(default)]
        streamed: bool,
    },
    /// Books fetched together by polling. They are all taken in before anything is priced,
    /// so a pair is never priced with one new leg and one old.
    Books { books: Vec<Observed> },
    /// A venue's stream is connected and delivering: its streamed books are current.
    StreamAlive { venue: VenueId },
    /// A venue's stream went down and is reconnecting. Its streamed books stay in use for
    /// [`Config::reconnect_grace_ms`], but open and confirm nothing; those the stream has not
    /// delivered again by then are not used.
    StreamDown { venue: VenueId, reason: String },
    /// One connection (shard) of a venue's stream is connected and delivering: the streamed
    /// books of the listings it carries are current. `listings` are listing ids as in
    /// [`ListingKey::id`] (for Polymarket the condition id, not a token id). Says nothing
    /// about the venue's other shards.
    ShardAlive {
        venue: VenueId,
        listings: Vec<String>,
    },
    /// One connection (shard) of a venue's stream went down and is reconnecting. As
    /// [`Input::StreamDown`], for the streamed books of the listings it carries only: they
    /// stay in use for [`Config::reconnect_grace_ms`], but open and confirm nothing.
    ShardDown {
        venue: VenueId,
        listings: Vec<String>,
        reason: String,
    },
    /// A listing's book can no longer be trusted.
    Invalidate { listing: ListingKey, reason: String },
    /// A listing's stream missed an update and is fetching a fresh book. The old one stays in
    /// use for [`Config::resync_grace_ms`], but opens and confirms nothing.
    Doubt { listing: ListingKey, reason: String },
    /// A listing's order terms were read again. `None` means it can no longer be priced.
    Terms {
        listing: ListingKey,
        terms: Option<MarketTerms>,
        /// Why not, when `terms` is `None`.
        reason: Option<String>,
    },
    /// Time passed.
    Tick,
}

/// A polled book and how long ago it was observed when it reached the engine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Observed {
    pub listing: ListingKey,
    pub book: BookSnapshot,
    pub age_ms: Millis,
}

/// One pair, one direction.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TrackId {
    /// Polymarket condition id.
    pub a: String,
    pub venue_b: VenueId,
    /// The other venue's market id.
    pub b: String,
    /// Outcome index bought on `a`.
    pub buy_a: usize,
    /// Outcome index bought on `b`.
    pub buy_b: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    Opened {
        track: TrackId,
        sizing: Sizing,
    },
    /// Both venues' order terms were read again, both legs were observed again, and the
    /// profit is still there.
    Revalidated {
        track: TrackId,
        sizing: Sizing,
    },
    /// The best trade changed while the track stayed open.
    Changed {
        track: TrackId,
        sizing: Sizing,
    },
    Closed {
        track: TrackId,
        reason: String,
        open_for_ms: Millis,
        revalidated: bool,
        /// The last trade seen before it closed.
        last: Sizing,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Track {
    pub opened_at: Millis,
    pub revalidated: bool,
    pub sizing: Sizing,
    /// The legs' observation counters when the track opened.
    seen_a: u64,
    seen_b: u64,
    /// How many times each leg's order terms had been read when the track opened.
    terms_a: u64,
    terms_b: u64,
}

pub struct Engine {
    config: Config,
    pairs: Vec<Pair>,
    /// Per pair, how far the best prices are from a profit: `1 −` the cheaper direction's
    /// cost of one set at the top of both books, fees included. Positive means a gap.
    gaps: Vec<Option<Decimal>>,
    /// Pairs each listing takes part in, as indices into `pairs`.
    by_listing: HashMap<ListingKey, Vec<usize>>,
    /// Listings that may not be priced, and why.
    blocked: HashMap<ListingKey, String>,
    /// How many times each listing's order terms have been read successfully.
    terms_read: HashMap<ListingKey, u64>,
    books: BookStore,
    tracks: BTreeMap<TrackId, Track>,
}

fn keys(pair: &Pair) -> (ListingKey, ListingKey) {
    (
        ListingKey::new(pair.a.venue, &pair.a.id),
        ListingKey::new(pair.b.venue, &pair.b.id),
    )
}

impl Engine {
    pub fn new(config: Config) -> Self {
        Self {
            books: BookStore::new(config.max_age_ms),
            config,
            pairs: Vec::new(),
            gaps: Vec::new(),
            by_listing: HashMap::new(),
            blocked: HashMap::new(),
            terms_read: HashMap::new(),
            tracks: BTreeMap::new(),
        }
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn pairs(&self) -> &[Pair] {
        &self.pairs
    }

    pub fn tracks(&self) -> &BTreeMap<TrackId, Track> {
        &self.tracks
    }

    pub fn pair_of(&self, track: &TrackId) -> Option<&Pair> {
        let key = ListingKey::new(VenueId::Polymarket, &track.a);
        self.by_listing
            .get(&key)?
            .iter()
            .map(|&i| &self.pairs[i])
            .find(|pair| pair.b.venue == track.venue_b && pair.b.id == track.b)
    }

    /// A listing's book, if it is usable right now.
    pub fn book(&self, listing: &ListingKey) -> Option<&LiveBook> {
        self.books.live(listing)
    }

    /// Listings with a usable book right now.
    pub fn live_books(&self) -> usize {
        self.books.live_count()
    }

    /// Of those, books maintained by a stream.
    pub fn streamed_books(&self) -> usize {
        self.books.streamed_count()
    }

    /// The `n` pairs most worth watching closely: those with an open track, then those whose
    /// best prices are nearest to a profit.
    pub fn hottest(&self, n: usize, wanted: impl Fn(&&Pair) -> bool) -> Vec<&Pair> {
        let mut ranked: Vec<(bool, Decimal, usize)> = self
            .gaps
            .iter()
            .enumerate()
            .filter_map(|(index, gap)| {
                let pair = &self.pairs[index];
                let open = self
                    .tracks
                    .keys()
                    .any(|t| t.a == pair.a.id && t.venue_b == pair.b.venue && t.b == pair.b.id);
                Some((open, (*gap)?, index))
            })
            .collect();
        ranked.sort_by(|x, y| (y.0, y.1, x.2).cmp(&(x.0, x.1, y.2)));
        ranked
            .into_iter()
            .map(|(_, _, index)| &self.pairs[index])
            .filter(wanted)
            .take(n)
            .collect()
    }

    /// The `n` pairs without an open track whose best prices are nearest to a profit, with
    /// how far off each is: `1 −` the cost of one set at the top of both books, fees included.
    /// Only pairs whose two books are still in use: the figure was true of those books.
    pub fn nearest(&self, n: usize) -> Vec<(&Pair, Decimal)> {
        let mut ranked: Vec<(Decimal, usize)> =
            self.gaps
                .iter()
                .enumerate()
                .filter_map(|(index, gap)| Some(((*gap)?, index)))
                .filter(|(_, index)| {
                    let pair = &self.pairs[*index];
                    let (a, b) = keys(pair);
                    self.books.live(&a).is_some()
                        && self.books.live(&b).is_some()
                        && !self.tracks.keys().any(|t| {
                            t.a == pair.a.id && t.venue_b == pair.b.venue && t.b == pair.b.id
                        })
                })
                .collect();
        ranked.sort_by(|x, y| (y.0, x.1).cmp(&(x.0, y.1)));
        ranked
            .into_iter()
            .take(n)
            .map(|(gap, index)| (&self.pairs[index], gap))
            .collect()
    }

    /// Applies one input that happened at `now` and returns what changed as a result.
    pub fn apply(&mut self, now: Millis, input: Input) -> Vec<Event> {
        let mut events = Vec::new();
        // Deadlines that passed before this input are settled first, so that a book which ran
        // out is not revived by whatever arrives next.
        self.books.expire(now);
        self.reprice_dirty(Vec::new(), now, &mut events);
        let mut touched: Vec<usize> = Vec::new();
        match input {
            Input::Registry { mut pairs } => {
                // Terms no venue could publish are not priced with, wherever they came from.
                pairs.retain(|pair| {
                    pair.terms_a.validate().is_ok() && pair.terms_b.validate().is_ok()
                });
                self.replace_registry(pairs, now, &mut events);
                // Terms and mappings may have changed under every pair.
                touched = (0..self.pairs.len()).collect();
            }
            Input::Book {
                listing,
                book,
                streamed,
            } => self.books.install(listing, book, streamed, now),
            Input::Books { books } => {
                for Observed {
                    listing,
                    book,
                    age_ms,
                } in books
                {
                    self.books
                        .install_observed(listing, book, false, now, age_ms);
                }
            }
            Input::StreamAlive { venue } => self.books.heartbeat(venue, now),
            Input::StreamDown { venue, reason } => {
                let grace = self.config.reconnect_grace_ms;
                self.books.doubt_streamed(venue, &reason, now, grace);
            }
            Input::ShardAlive { venue, listings } => {
                self.books.heartbeat_listings(venue, &listings, now);
            }
            Input::ShardDown {
                venue,
                listings,
                reason,
            } => {
                let grace = self.config.reconnect_grace_ms;
                self.books
                    .doubt_listings(venue, &listings, &reason, now, grace);
            }
            Input::Invalidate { listing, reason } => self.books.invalidate(listing, &reason),
            Input::Doubt { listing, reason } => {
                let grace = self.config.resync_grace_ms;
                self.books.doubt(listing, &reason, now, grace);
            }
            Input::Terms {
                listing,
                terms,
                reason,
            } => {
                let indices = self.by_listing.get(&listing).cloned().unwrap_or_default();
                let (terms, reason) = match terms.as_ref().map(MarketTerms::validate) {
                    Some(Err(why)) => (None, Some(format!("invalid order terms: {why}"))),
                    _ => (terms, reason),
                };
                match terms {
                    Some(terms) => {
                        *self.terms_read.entry(listing.clone()).or_default() += 1;
                        self.blocked.remove(&listing);
                        if terms.taker_delay && !self.config.policy.include_delayed {
                            let why = "venue holds taker orders before matching".to_string();
                            self.blocked.insert(listing.clone(), why);
                        }
                        for &i in &indices {
                            let pair = &mut self.pairs[i];
                            if pair.a.venue == listing.venue && pair.a.id == listing.id {
                                pair.terms_a = terms.clone();
                            } else {
                                pair.terms_b = terms.clone();
                            }
                            let delayed = pair.terms_a.taker_delay || pair.terms_b.taker_delay;
                            pair.flags.retain(|f| *f != Flag::TakerDelay);
                            if delayed {
                                pair.flags.push(Flag::TakerDelay);
                            }
                        }
                    }
                    None => {
                        let why = reason.unwrap_or_else(|| "order terms unknown".to_string());
                        self.blocked.insert(listing, why);
                    }
                }
                touched = indices;
            }
            Input::Tick => {}
        }
        self.reprice_dirty(touched, now, &mut events);
        events
    }

    /// Reprices `touched` and every pair with a leg whose book changed state.
    fn reprice_dirty(&mut self, mut touched: Vec<usize>, now: Millis, events: &mut Vec<Event>) {
        for listing in self.books.drain_dirty() {
            if let Some(indices) = self.by_listing.get(&listing) {
                touched.extend(indices);
            }
        }
        touched.sort_unstable();
        touched.dedup();
        for index in touched {
            self.reprice(index, now, events);
        }
    }

    fn replace_registry(&mut self, pairs: Vec<Pair>, now: Millis, events: &mut Vec<Event>) {
        self.pairs = pairs;
        self.gaps = vec![None; self.pairs.len()];
        self.by_listing.clear();
        for (index, pair) in self.pairs.iter().enumerate() {
            let (a, b) = keys(pair);
            self.by_listing.entry(a).or_default().push(index);
            self.by_listing.entry(b).or_default().push(index);
        }
        let by_listing = &self.by_listing;
        self.books.retain(|key| by_listing.contains_key(key));
        self.blocked.retain(|key, _| by_listing.contains_key(key));
        self.terms_read
            .retain(|key, _| by_listing.contains_key(key));
        // Tracks of pairs that are gone, or whose outcomes now line up differently, close;
        // the rest carry on.
        let gone: Vec<TrackId> = self
            .tracks
            .keys()
            .filter(|track| {
                self.pair_of(track)
                    .is_none_or(|pair| pair.complement_on_b(track.buy_a) != track.buy_b)
            })
            .cloned()
            .collect();
        for track in gone {
            self.close(track, "pair no longer listed", now, events);
        }
    }

    fn close(&mut self, id: TrackId, reason: &str, now: Millis, events: &mut Vec<Event>) {
        if let Some(track) = self.tracks.remove(&id) {
            events.push(Event::Closed {
                track: id,
                reason: reason.to_string(),
                open_for_ms: now.saturating_sub(track.opened_at),
                revalidated: track.revalidated,
                last: track.sizing,
            });
        }
    }

    fn reprice(&mut self, index: usize, now: Millis, events: &mut Vec<Event>) {
        let pair = &self.pairs[index];
        let (key_a, key_b) = keys(pair);
        let ids = [0, 1].map(|buy_a| TrackId {
            a: pair.a.id.clone(),
            venue_b: pair.b.venue,
            b: pair.b.id.clone(),
            buy_a,
            buy_b: pair.complement_on_b(buy_a),
        });

        // A leg that cannot be used closes both directions at once.
        let unusable = [&key_a, &key_b].into_iter().find_map(|key| {
            if let Some(why) = self.blocked.get(key) {
                Some(format!("{}: {why}", key.venue.name()))
            } else if self.books.live(key).is_none() {
                let why = match self.books.state(key) {
                    Some(crate::store::BookState::Invalid { reason }) => reason.as_str(),
                    _ => "no book",
                };
                Some(format!("{} book {why}", key.venue.name()))
            } else {
                None
            }
        });
        if let Some(reason) = unusable {
            for id in ids {
                self.close(id, &reason, now, events);
            }
            return;
        }
        let (Some(live_a), Some(live_b)) = (self.books.live(&key_a), self.books.live(&key_b))
        else {
            return;
        };
        // Two kinds of book pair are not evidence of a gap: books observed too far apart, and
        // a book its stream is replacing. Neither opens, updates or confirms a track. They
        // can still close one: if even these books show no profit, it is not left on display.
        let skew = live_a.current_at(now).abs_diff(live_b.current_at(now));
        let frozen = skew > self.config.max_skew_ms || live_a.doubted() || live_b.doubted();
        let gap = top_gap(pair, &live_a.book, &live_b.book);
        let limits = Limits {
            max_capital: self.config.max_capital,
            set_increment: None,
        };
        let quotes = watch_outcomes(pair, &live_a.book, &live_b.book, limits);
        let (seen_a, seen_b) = (live_a.observations, live_b.observations);
        let terms_read = |key| self.terms_read.get(key).copied().unwrap_or_default();
        let (terms_a, terms_b) = (terms_read(&key_a), terms_read(&key_b));
        if !frozen {
            self.gaps[index] = gap;
        }
        for (id, quote) in ids.into_iter().zip(quotes) {
            let sizing = match quote {
                Some(Outcome::Opportunity(sizing)) if sizing.profit >= self.config.min_profit => {
                    sizing
                }
                _ => {
                    self.close(id, "no longer profitable", now, events);
                    continue;
                }
            };
            if frozen {
                continue;
            }
            match self.tracks.get_mut(&id) {
                None => {
                    self.tracks.insert(
                        id.clone(),
                        Track {
                            opened_at: now,
                            revalidated: false,
                            sizing: sizing.clone(),
                            seen_a,
                            seen_b,
                            terms_a,
                            terms_b,
                        },
                    );
                    events.push(Event::Opened { track: id, sizing });
                }
                Some(track) => {
                    let changed = track.sizing != sizing;
                    track.sizing = sizing.clone();
                    // The second look: each venue's order terms read again and each leg's
                    // book observed again, all since the track opened.
                    if !track.revalidated
                        && seen_a > track.seen_a
                        && seen_b > track.seen_b
                        && terms_a > track.terms_a
                        && terms_b > track.terms_b
                    {
                        track.revalidated = true;
                        events.push(Event::Revalidated { track: id, sizing });
                    } else if changed {
                        events.push(Event::Changed { track: id, sizing });
                    }
                }
            }
        }
    }
}

/// `1 −` the cost of one set bought at the best ask of each leg, for the cheaper direction.
/// `None` when either direction lacks an ask on a leg.
fn top_gap(pair: &Pair, book_a: &BookSnapshot, book_b: &BookSnapshot) -> Option<Decimal> {
    [0, 1]
        .into_iter()
        .filter_map(|buy_a| {
            let a = book_a.asks[buy_a].best()?.price;
            let b = book_b.asks[pair.complement_on_b(buy_a)].best()?.price;
            let cost = pair.terms_a.fee.cost_per_delivered_share(a)
                + pair.terms_b.fee.cost_per_delivered_share(b);
            Some(Decimal::ONE - cost)
        })
        .max()
}

/// One line of a capture file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamped {
    pub at: Millis,
    pub input: Input,
}

/// The first line of a capture file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureHeader {
    pub arbscope: String,
    pub schema: u32,
    pub config: Config,
}

pub const CAPTURE_SCHEMA: u32 = 5;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{pair, tests::listing};
    use arbscope_core::model::{Ladder, Level};
    use jiff::Timestamp;
    use rust_decimal_macros::dec;

    fn the_pair() -> Pair {
        let rules = "Resolves Yes if it happens.";
        let mut a = listing(VenueId::Polymarket, ["Yes", "No"], rules);
        let mut b = listing(VenueId::Predict, ["Yes", "No"], rules);
        a.id = "0xa".into();
        b.id = "7".into();
        pair(&a, &b, Policy::default()).unwrap()
    }

    fn book(listing: (VenueId, &str), first: Decimal, second: Decimal) -> Input {
        let ladder = |price| {
            Ladder::new(vec![Level {
                price,
                size: dec!(100),
            }])
            .unwrap()
        };
        Input::Book {
            listing: ListingKey::new(listing.0, listing.1),
            book: BookSnapshot {
                asks: [ladder(first), ladder(second)],
                venue_time: None,
                received: Timestamp::UNIX_EPOCH,
            },
            streamed: false,
        }
    }

    const A: (VenueId, &str) = (VenueId::Polymarket, "0xa");
    const B: (VenueId, &str) = (VenueId::Predict, "7");

    /// Yes 0.40 on a, No 0.55 on b: 0.95 a set, 5.00 on 100 sets.
    /// The venue's order terms for a leg, read again and unchanged.
    fn terms(of: (VenueId, &str)) -> Input {
        let pair = the_pair();
        Input::Terms {
            listing: ListingKey::new(of.0, of.1),
            terms: Some(if of == A { pair.terms_a } else { pair.terms_b }),
            reason: None,
        }
    }

    fn cheap_a() -> Input {
        book(A, dec!(0.40), dec!(0.65))
    }
    fn cheap_b() -> Input {
        book(B, dec!(0.50), dec!(0.55))
    }

    fn engine() -> Engine {
        let mut engine = Engine::new(Config::default());
        engine.apply(
            0,
            Input::Registry {
                pairs: vec![the_pair()],
            },
        );
        engine
    }

    fn kinds(events: &[Event]) -> Vec<&'static str> {
        events
            .iter()
            .map(|e| match e {
                Event::Opened { .. } => "opened",
                Event::Revalidated { .. } => "revalidated",
                Event::Changed { .. } => "changed",
                Event::Closed { .. } => "closed",
            })
            .collect()
    }

    #[test]
    fn opens_then_revalidates_only_after_both_legs_are_seen_again() {
        let mut engine = engine();
        assert!(engine.apply(10, cheap_a()).is_empty());
        let events = engine.apply(10, cheap_b());
        assert_eq!(kinds(&events), ["opened"]);
        let Event::Opened { track, sizing } = &events[0] else {
            unreachable!()
        };
        assert_eq!((track.buy_a, track.buy_b), (0, 1));
        assert_eq!(sizing.profit, dec!(5.00));

        // Both books seen again is not enough without the venues' order terms, nor with
        // one venue's.
        assert!(engine.apply(500, cheap_a()).is_empty());
        assert!(engine.apply(500, cheap_b()).is_empty());
        assert!(engine.apply(600, terms(A)).is_empty());
        // The other venue's terms complete the second look.
        assert_eq!(kinds(&engine.apply(600, terms(B))), ["revalidated"]);

        // The other way round: terms first, then one leg seen again, however often.
        let mut engine = self::engine();
        engine.apply(10, cheap_a());
        engine.apply(10, cheap_b());
        assert!(engine.apply(600, terms(A)).is_empty());
        assert!(engine.apply(600, terms(B)).is_empty());
        assert!(engine.apply(1_000, cheap_a()).is_empty());
        assert!(engine.apply(1_100, cheap_a()).is_empty());
        assert!(engine.apply(1_200, Input::Tick).is_empty());
        // The second leg, unchanged, completes it.
        assert_eq!(kinds(&engine.apply(1_300, cheap_b())), ["revalidated"]);
        // And only once.
        assert!(engine.apply(2_000, cheap_a()).is_empty());
        assert!(engine.apply(2_000, cheap_b()).is_empty());
    }

    #[test]
    fn closes_when_the_profit_goes_and_reports_how_long_it_lasted() {
        let mut engine = engine();
        engine.apply(10, cheap_a());
        engine.apply(10, cheap_b());
        // Books 4 s apart are not evidence of a gap, but they can show one has gone: the
        // track closes without waiting for the other leg.
        let events = engine.apply(4_010, book(B, dec!(0.50), dec!(0.61)));
        let [
            Event::Closed {
                reason,
                open_for_ms,
                revalidated,
                last,
                ..
            },
        ] = events.as_slice()
        else {
            panic!("expected one close, got {events:?}");
        };
        assert_eq!(reason, "no longer profitable");
        assert_eq!(*open_for_ms, 4_000);
        assert!(!revalidated);
        assert_eq!(last.profit, dec!(5.00));
        assert!(engine.tracks().is_empty());
    }

    #[test]
    fn a_change_in_size_is_reported_while_open() {
        let mut engine = engine();
        engine.apply(10, cheap_a());
        engine.apply(10, cheap_b());
        let events = engine.apply(20, book(B, dec!(0.50), dec!(0.56)));
        let [Event::Changed { sizing, .. }] = events.as_slice() else {
            panic!("expected a change, got {events:?}");
        };
        assert_eq!(sizing.profit, dec!(4.00));
    }

    #[test]
    fn an_unrefreshed_book_expires_and_closes_the_track() {
        let mut engine = engine();
        engine.apply(0, cheap_a());
        engine.apply(0, cheap_b());
        // Only one leg keeps being refreshed.
        engine.apply(60_000, cheap_b());
        assert!(engine.apply(89_999, Input::Tick).is_empty());
        let events = engine.apply(90_000, Input::Tick);
        let [Event::Closed { reason, .. }] = events.as_slice() else {
            panic!("expected a close, got {events:?}");
        };
        assert_eq!(reason, "Polymarket book expired");
        assert_eq!(engine.live_books(), 1);
    }

    #[test]
    fn invalidation_and_blocked_terms_close_immediately() {
        let mut engine = engine();
        engine.apply(0, cheap_a());
        engine.apply(0, cheap_b());
        let events = engine.apply(
            5,
            Input::Invalidate {
                listing: ListingKey::new(B.0, B.1),
                reason: "disconnected".into(),
            },
        );
        assert_eq!(kinds(&events), ["closed"]);

        // Reopen, then learn that the venue now delays taker orders.
        engine.apply(10, cheap_b());
        assert_eq!(engine.tracks().len(), 1);
        let mut terms = the_pair().terms_a;
        terms.taker_delay = true;
        let delayed = Input::Terms {
            listing: ListingKey::new(A.0, A.1),
            terms: Some(terms.clone()),
            reason: None,
        };
        let events = engine.apply(20, delayed);
        let [Event::Closed { reason, .. }] = events.as_slice() else {
            panic!("expected a close, got {events:?}");
        };
        assert!(reason.contains("holds taker orders"));
        // Fresh books do not reopen a blocked listing.
        assert!(engine.apply(30, cheap_a()).is_empty());
        assert!(engine.apply(30, cheap_b()).is_empty());
        // Terms without the delay do.
        terms.taker_delay = false;
        let cleared = Input::Terms {
            listing: ListingKey::new(A.0, A.1),
            terms: Some(terms),
            reason: None,
        };
        assert_eq!(kinds(&engine.apply(40, cleared)), ["opened"]);
    }

    #[test]
    fn a_new_registry_keeps_surviving_tracks_and_closes_the_rest() {
        let mut engine = engine();
        engine.apply(0, cheap_a());
        engine.apply(0, cheap_b());
        let same = Input::Registry {
            pairs: vec![the_pair()],
        };
        assert!(engine.apply(100, same).is_empty());
        assert_eq!(engine.tracks().len(), 1);
        let events = engine.apply(200, Input::Registry { pairs: vec![] });
        let [Event::Closed { reason, .. }] = events.as_slice() else {
            panic!("expected a close, got {events:?}");
        };
        assert_eq!(reason, "pair no longer listed");
        assert_eq!(engine.live_books(), 0);
    }

    fn streamed(input: Input) -> Input {
        match input {
            Input::Book { listing, book, .. } => Input::Book {
                listing,
                book,
                streamed: true,
            },
            other => other,
        }
    }

    #[test]
    fn streamed_legs_are_priced_whenever_either_moves() {
        let mut engine = engine();
        engine.apply(0, streamed(cheap_a()));
        // The other leg arrives 20 s later. Polled books that far apart would not be priced.
        let events = engine.apply(20_000, streamed(cheap_b()));
        assert_eq!(kinds(&events), ["opened"]);
        // A move on one leg alone, much later, is priced at once.
        engine.apply(40_000, Input::StreamAlive { venue: A.0 });
        engine.apply(40_000, Input::StreamAlive { venue: B.0 });
        let events = engine.apply(60_000, streamed(book(B, dec!(0.50), dec!(0.61))));
        assert_eq!(kinds(&events), ["closed"]);
        engine.apply(60_100, streamed(cheap_b()));
        assert_eq!(engine.tracks().len(), 1);
    }

    fn down(venue: VenueId) -> Input {
        Input::StreamDown {
            venue,
            reason: "stream down".into(),
        }
    }

    #[test]
    fn a_stream_that_reconnects_in_time_keeps_its_tracks() {
        let mut engine = engine();
        engine.apply(0, streamed(cheap_a()));
        engine.apply(0, streamed(cheap_b()));
        assert_eq!(engine.tracks().len(), 1);
        // The stream drops. The track stays, and the other stream's heartbeat does not
        // extend the books in doubt.
        assert!(engine.apply(1_000, down(B.0)).is_empty());
        assert!(
            engine
                .apply(5_000, Input::StreamAlive { venue: B.0 })
                .is_empty()
        );
        // It is back with the same prices before the grace period ends.
        assert!(engine.apply(9_000, streamed(cheap_b())).is_empty());
        assert!(engine.apply(30_000, Input::Tick).is_empty());
        assert_eq!(engine.tracks().len(), 1);
    }

    #[test]
    fn a_stream_that_stays_down_closes_its_tracks() {
        let mut engine = engine();
        engine.apply(0, streamed(cheap_a()));
        engine.apply(0, streamed(cheap_b()));
        assert!(engine.apply(1_000, down(B.0)).is_empty());
        assert!(engine.apply(10_999, Input::Tick).is_empty());
        let events = engine.apply(11_000, Input::Tick);
        let [Event::Closed { reason, .. }] = events.as_slice() else {
            panic!("expected a close, got {events:?}");
        };
        assert_eq!(reason, "Predict.fun book stream down");
    }

    #[test]
    fn a_stream_that_is_down_opens_nothing() {
        let mut engine = engine();
        engine.apply(0, streamed(book(A, dec!(0.60), dec!(0.65))));
        engine.apply(0, streamed(cheap_b()));
        engine.apply(1_000, down(B.0));
        // A turning cheap against a book whose stream is down is not evidence of a gap.
        assert!(engine.apply(1_100, streamed(cheap_a())).is_empty());
        let events = engine.apply(1_200, streamed(cheap_b()));
        assert_eq!(kinds(&events), ["opened"]);
    }

    fn shard_alive(of: (VenueId, &str)) -> Input {
        Input::ShardAlive {
            venue: of.0,
            listings: vec![of.1.to_string()],
        }
    }

    fn shard_down(venue: VenueId, listings: &[&str]) -> Input {
        Input::ShardDown {
            venue,
            listings: listings.iter().map(|id| id.to_string()).collect(),
            reason: "shard down".into(),
        }
    }

    #[test]
    fn a_shard_keeps_only_its_own_listings_current() {
        let mut engine = engine();
        engine.apply(0, streamed(cheap_a()));
        engine.apply(0, streamed(cheap_b()));
        assert_eq!(engine.tracks().len(), 1);
        // A's shard is alive; the shard alive on B's venue carries some other listing.
        engine.apply(60_000, shard_alive(A));
        engine.apply(60_000, shard_alive((B.0, "other")));
        assert!(engine.apply(89_999, Input::Tick).is_empty());
        let events = engine.apply(90_000, Input::Tick);
        let [Event::Closed { reason, .. }] = events.as_slice() else {
            panic!("expected a close, got {events:?}");
        };
        assert_eq!(reason, "Predict.fun book expired");
        assert_eq!(engine.live_books(), 1);
    }

    #[test]
    fn a_shard_that_goes_down_doubts_only_its_own_listings() {
        let mut engine = engine();
        engine.apply(0, streamed(cheap_a()));
        engine.apply(0, streamed(cheap_b()));
        // Another shard of B's venue drops: this pair is untouched, well past the grace.
        assert!(engine.apply(1_000, shard_down(B.0, &["other"])).is_empty());
        assert!(engine.apply(20_000, Input::Tick).is_empty());
        assert!(!engine.book(&ListingKey::new(B.0, B.1)).unwrap().doubted());

        // B's own shard drops. Its heartbeat does not extend the book in doubt, and the
        // track closes for that reason when the grace period ends.
        assert!(engine.apply(21_000, shard_down(B.0, &[B.1])).is_empty());
        assert!(engine.apply(25_000, shard_alive(B)).is_empty());
        assert!(engine.apply(30_999, Input::Tick).is_empty());
        let events = engine.apply(31_000, Input::Tick);
        let [Event::Closed { reason, .. }] = events.as_slice() else {
            panic!("expected a close, got {events:?}");
        };
        assert_eq!(reason, "Predict.fun book shard down");
    }

    #[test]
    fn a_shard_that_reconnects_in_time_keeps_its_tracks_and_opens_nothing_meanwhile() {
        let mut engine = engine();
        engine.apply(0, streamed(book(A, dec!(0.60), dec!(0.65))));
        engine.apply(0, streamed(cheap_b()));
        engine.apply(1_000, shard_down(B.0, &[B.1]));
        // A turning cheap against a book whose shard is down is not evidence of a gap.
        assert!(engine.apply(1_100, streamed(cheap_a())).is_empty());
        // The shard is back with the same prices before the grace period ends.
        assert_eq!(kinds(&engine.apply(9_000, streamed(cheap_b()))), ["opened"]);
        engine.apply(9_000, shard_alive(A));
        assert!(engine.apply(30_000, Input::Tick).is_empty());
        assert_eq!(engine.tracks().len(), 1);
    }

    #[test]
    fn shard_inputs_are_recorded_by_listing_id() {
        let down = shard_down(B.0, &[B.1]);
        let line = serde_json::to_string(&down).unwrap();
        assert!(line.contains(r#""kind":"shard_down""#) && line.contains(r#""listings":["7"]"#));
        assert_eq!(serde_json::from_str::<Input>(&line).unwrap(), down);
        let alive = shard_alive(A);
        let line = serde_json::to_string(&alive).unwrap();
        assert!(line.contains(r#""kind":"shard_alive""#));
        assert_eq!(serde_json::from_str::<Input>(&line).unwrap(), alive);
        // Captures made before shards still read.
        let legacy = r#"{"kind":"stream_down","venue":"predict","reason":"x"}"#;
        assert!(serde_json::from_str::<Input>(legacy).is_ok());
    }

    fn doubt(of: (VenueId, &str)) -> Input {
        Input::Doubt {
            listing: ListingKey::new(of.0, of.1),
            reason: "sequence gap".into(),
        }
    }

    #[test]
    fn a_resync_that_completes_in_time_leaves_the_track_open() {
        let mut engine = engine();
        engine.apply(0, streamed(cheap_a()));
        engine.apply(0, streamed(cheap_b()));
        assert_eq!(engine.tracks().len(), 1);
        // The stream missed an update on one leg: nothing closes yet, and a heartbeat does
        // not extend the doubted book.
        assert!(engine.apply(1_000, doubt(B)).is_empty());
        assert!(
            engine
                .apply(1_500, Input::StreamAlive { venue: B.0 })
                .is_empty()
        );
        // The fresh book arrives within the grace period and shows the same prices.
        assert!(engine.apply(1_800, streamed(cheap_b())).is_empty());
        engine.apply(3_500, Input::StreamAlive { venue: A.0 });
        engine.apply(3_500, Input::StreamAlive { venue: B.0 });
        assert!(engine.apply(10_000, Input::Tick).is_empty());
        assert_eq!(engine.tracks().len(), 1);
    }

    #[test]
    fn a_resync_that_does_not_complete_closes_the_track_for_that_reason() {
        let mut engine = engine();
        engine.apply(0, streamed(cheap_a()));
        engine.apply(0, streamed(cheap_b()));
        engine.apply(1_000, doubt(B));
        assert!(engine.apply(2_999, Input::Tick).is_empty());
        let events = engine.apply(3_000, Input::Tick);
        let [
            Event::Closed {
                reason,
                open_for_ms,
                ..
            },
        ] = events.as_slice()
        else {
            panic!("expected a close, got {events:?}");
        };
        assert_eq!(reason, "Predict.fun book sequence gap");
        assert_eq!(*open_for_ms, 3_000);
    }

    #[test]
    fn a_doubted_book_opens_and_confirms_nothing() {
        let mut engine = engine();
        engine.apply(0, streamed(book(A, dec!(0.60), dec!(0.65))));
        engine.apply(0, streamed(cheap_b()));
        assert!(engine.tracks().is_empty());
        // While B is in doubt, A turning cheap is not evidence of a gap.
        engine.apply(1_000, doubt(B));
        assert!(engine.apply(1_100, streamed(cheap_a())).is_empty());
        // B's fresh book is: the gap opens then, unconfirmed.
        let events = engine.apply(1_200, streamed(cheap_b()));
        assert_eq!(kinds(&events), ["opened"]);
        // A second look at A while B is in doubt again does not confirm it.
        engine.apply(1_250, terms(A));
        engine.apply(1_250, terms(B));
        engine.apply(1_300, doubt(B));
        assert!(engine.apply(1_400, streamed(cheap_a())).is_empty());
        let events = engine.apply(1_500, streamed(cheap_b()));
        assert_eq!(kinds(&events), ["revalidated"]);
    }

    /// The polled books of one batch, each with its age on arrival.
    fn batch(books: [(Input, Millis); 2]) -> Input {
        Input::Books {
            books: books
                .into_iter()
                .map(|(input, age_ms)| match input {
                    Input::Book { listing, book, .. } => Observed {
                        listing,
                        book,
                        age_ms,
                    },
                    other => panic!("not a book: {other:?}"),
                })
                .collect(),
        }
    }

    #[test]
    fn a_batch_is_priced_by_when_each_book_was_observed() {
        // Both legs arrive together, but one was fetched 5 s before the other: too far apart
        // to be evidence of a gap, whatever time the batch was handed over.
        let mut engine = engine();
        let events = engine.apply(10_000, batch([(cheap_a(), 5_200), (cheap_b(), 200)]));
        assert!(events.is_empty());
        // Fetched within the skew limit, the same books open a track.
        let events = engine.apply(20_000, batch([(cheap_a(), 900), (cheap_b(), 200)]));
        assert_eq!(kinds(&events), ["opened"]);
        // A batch is taken in whole before pricing: one leg dearer and the other cheaper,
        // still profitable together, is a change and never a close followed by an open.
        let moved = batch([
            (book(A, dec!(0.47), dec!(0.65)), 100),
            (book(B, dec!(0.50), dec!(0.50)), 100),
        ]);
        assert_eq!(kinds(&engine.apply(30_000, moved)), ["changed"]);
        // A book's age budget runs from its observation: fetched 89.5 s ago, it has 0.5 s
        // left, and one fetched longer ago than the budget is not taken in at all.
        let mut engine = self::engine();
        let old = batch([(cheap_a(), 89_500), (cheap_b(), 89_500)]);
        assert_eq!(kinds(&engine.apply(100_000, old)), ["opened"]);
        assert_eq!(kinds(&engine.apply(100_500, Input::Tick)), ["closed"]);
        let stale = batch([(cheap_a(), 90_000), (cheap_b(), 90_000)]);
        assert!(engine.apply(200_000, stale).is_empty());
        assert_eq!(engine.live_books(), 0);
    }

    #[test]
    fn a_book_that_ran_out_is_not_revived_by_the_next_one() {
        let mut engine = engine();
        engine.apply(0, cheap_a());
        engine.apply(0, cheap_b());
        // A's book ran out at 90 s. No tick came before its replacement at 91 s: the track
        // still closes for it, and the replacement opens a new one.
        engine.apply(88_000, cheap_b());
        let events = engine.apply(91_000, cheap_a());
        assert_eq!(kinds(&events), ["closed", "opened"]);
        let Event::Closed { reason, .. } = &events[0] else {
            unreachable!()
        };
        assert_eq!(reason, "Polymarket book expired");
    }

    #[test]
    fn a_polled_snapshot_does_not_end_a_resync() {
        let mut engine = engine();
        engine.apply(0, streamed(cheap_a()));
        engine.apply(0, streamed(cheap_b()));
        engine.apply(1_000, doubt(B));
        // A poll that happens to agree with the doubted book replaces it as a polled book:
        // it is no longer kept current by the stream's heartbeat.
        engine.apply(1_500, cheap_b());
        assert_eq!(engine.streamed_books(), 1);
        engine.apply(60_000, Input::StreamAlive { venue: B.0 });
        engine.apply(60_000, Input::StreamAlive { venue: A.0 });
        let events = engine.apply(91_500, Input::Tick);
        let [Event::Closed { reason, .. }] = events.as_slice() else {
            panic!("expected a close, got {events:?}");
        };
        assert_eq!(reason, "Predict.fun book expired");
    }

    #[test]
    fn a_pair_whose_outcomes_line_up_differently_closes_its_tracks() {
        let mut engine = engine();
        engine.apply(0, cheap_a());
        engine.apply(0, cheap_b());
        assert_eq!(engine.tracks().len(), 1);
        let mut inverted = the_pair();
        inverted.mapping = arbscope_core::settlement::OutcomeMapping::Inverted;
        let events = engine.apply(
            100,
            Input::Registry {
                pairs: vec![inverted],
            },
        );
        // The old direction closes; the books are priced again under the new mapping, where
        // buying the first outcome on both venues costs 0.40 + 0.50.
        assert_eq!(kinds(&events), ["closed", "opened"]);
        let Event::Opened { track, .. } = &events[1] else {
            unreachable!()
        };
        assert_eq!((track.buy_a, track.buy_b), (0, 0));
    }

    #[test]
    fn terms_no_venue_could_publish_are_not_priced_with() {
        use arbscope_core::fees::FeeModel;
        // A pair that arrives with such terms (a doctored capture, a venue fault) is dropped.
        let mut bad = the_pair();
        bad.terms_b.fee = FeeModel::ShareFlat { rate: dec!(1) };
        let mut engine = Engine::new(Config::default());
        engine.apply(
            0,
            Input::Registry {
                pairs: vec![bad.clone()],
            },
        );
        assert!(engine.pairs().is_empty());
        // Read later for a pair already open, they close it rather than reprice it.
        let mut engine = self::engine();
        engine.apply(0, cheap_a());
        engine.apply(0, cheap_b());
        let update = Input::Terms {
            listing: ListingKey::new(B.0, B.1),
            terms: Some(bad.terms_b),
            reason: None,
        };
        let events = engine.apply(100, update);
        let [Event::Closed { reason, .. }] = events.as_slice() else {
            panic!("expected a close, got {events:?}");
        };
        assert!(reason.contains("invalid order terms"), "{reason}");
    }

    #[test]
    fn hottest_ranks_open_tracks_then_nearest_to_profit() {
        let rules = "Resolves Yes if it happens.";
        let make = |id: &str| {
            let mut a = listing(VenueId::Polymarket, ["Yes", "No"], rules);
            let mut b = listing(VenueId::Predict, ["Yes", "No"], rules);
            a.id = format!("0x{id}");
            b.id = id.to_string();
            pair(&a, &b, Policy::default()).unwrap()
        };
        let mut engine = Engine::new(Config::default());
        engine.apply(
            0,
            Input::Registry {
                pairs: vec![make("1"), make("2"), make("3"), make("4")],
            },
        );
        // Cheapest set: pair 1 costs 1.10, pair 2 costs 1.02, pair 3 costs 0.95 (open).
        for (id, no_on_b) in [("1", dec!(0.70)), ("2", dec!(0.62)), ("3", dec!(0.55))] {
            let a = format!("0x{id}");
            engine.apply(0, book((VenueId::Polymarket, &a), dec!(0.40), dec!(0.99)));
            engine.apply(0, book((VenueId::Predict, id), dec!(0.99), no_on_b));
        }
        let ids = |n| {
            engine
                .hottest(n, |_| true)
                .iter()
                .map(|p| p.b.id.as_str())
                .collect::<Vec<_>>()
        };
        // Pair 4 has no books and is never chosen.
        assert_eq!(ids(10), ["3", "2", "1"]);
        assert_eq!(ids(2), ["3", "2"]);
    }

    #[test]
    fn replaying_a_capture_reproduces_the_events_exactly() {
        let inputs = vec![
            (
                0,
                Input::Registry {
                    pairs: vec![the_pair()],
                },
            ),
            (10, cheap_a()),
            (10, cheap_b()),
            (500, terms(A)),
            (500, terms(B)),
            (1_000, cheap_a()),
            (1_010, book(B, dec!(0.50), dec!(0.56))),
            (50_000, cheap_b()),
            (95_000, Input::Tick),
        ];
        let run = |inputs: Vec<(Millis, Input)>| {
            let mut engine = Engine::new(Config::default());
            inputs
                .into_iter()
                .flat_map(|(at, input)| engine.apply(at, input))
                .collect::<Vec<_>>()
        };
        let live = run(inputs.clone());
        assert_eq!(kinds(&live), ["opened", "revalidated", "closed"]);

        // Through the capture format and back.
        let lines: Vec<String> = inputs
            .into_iter()
            .map(|(at, input)| serde_json::to_string(&Stamped { at, input }).unwrap())
            .collect();
        let restored = lines
            .iter()
            .map(|line| serde_json::from_str::<Stamped>(line).unwrap())
            .map(|s| (s.at, s.input))
            .collect();
        assert_eq!(run(restored), live);
    }
}
