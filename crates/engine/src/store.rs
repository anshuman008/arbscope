//! The latest book of every listing, and when it stops being trustworthy.
//!
//! A book is `Live` from the moment it is installed until its age budget runs out or something
//! invalidates it. Expiry is driven by the clock, not by traffic: a book nobody updates still
//! expires on time.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap};

use arbscope_venues::{BookSnapshot, VenueId};
use serde::{Deserialize, Serialize};

/// Milliseconds on the engine's own monotonic clock. The engine never reads a clock; every
/// input carries its time, which is what makes a recorded run replayable.
pub type Millis = u64;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ListingKey {
    pub venue: VenueId,
    pub id: String,
}

impl ListingKey {
    pub fn new(venue: VenueId, id: &str) -> Self {
        Self {
            venue,
            id: id.to_string(),
        }
    }
}

/// A polled snapshot may disagree with a streamed book this many times running before the
/// stream is distrusted. One disagreement is normal: the book moved between the two.
const STREAM_STRIKES: u8 = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveBook {
    pub book: BookSnapshot,
    /// Counts every accepted observation, including one that found the book unchanged.
    pub observations: u64,
    pub observed_at: Millis,
    /// Maintained by a live stream: current for as long as the stream is.
    pub streamed: bool,
    deadline: Millis,
    /// Consecutive polled snapshots that disagreed with this streamed book.
    strikes: u8,
    /// Why the stream is replacing this book, while it is.
    doubt: Option<String>,
}

impl LiveBook {
    /// When this book was last known to be current. A streamed book is current now.
    pub fn current_at(&self, now: Millis) -> Millis {
        if self.streamed { now } else { self.observed_at }
    }

    /// The stream missed an update to this book and is fetching a fresh one.
    pub fn doubted(&self) -> bool {
        self.doubt.is_some()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BookState {
    Live(LiveBook),
    Invalid { reason: String },
}

pub struct BookStore {
    max_age: Millis,
    books: HashMap<ListingKey, BookState>,
    /// `(deadline, listing)`, soonest first. An entry only counts if the book's own deadline
    /// still equals it; extended books leave stale entries behind that are skipped.
    deadlines: BinaryHeap<Reverse<(Millis, ListingKey)>>,
    observations: u64,
    dirty: BTreeSet<ListingKey>,
}

impl BookStore {
    pub fn new(max_age: Millis) -> Self {
        Self {
            max_age,
            books: HashMap::new(),
            deadlines: BinaryHeap::new(),
            observations: 0,
            dirty: BTreeSet::new(),
        }
    }

    /// Takes in an observation made at `now`.
    ///
    /// A polled snapshot never replaces a live streamed book (the stream is newer by
    /// construction). If it agrees, it counts as an independent observation of that book; if
    /// it keeps disagreeing, the stream is distrusted and the snapshot installed.
    pub fn install(&mut self, key: ListingKey, book: BookSnapshot, streamed: bool, now: Millis) {
        self.install_observed(key, book, streamed, now, 0);
    }

    /// As [`install`](Self::install), for a book that was observed `age` before `now` (a
    /// polled book waits for the rest of its batch). Its age budget and its skew against
    /// other books run from when it was observed, not from when it got here.
    pub fn install_observed(
        &mut self,
        key: ListingKey,
        book: BookSnapshot,
        streamed: bool,
        now: Millis,
        age: Millis,
    ) {
        let observed = now.saturating_sub(age);
        let deadline = observed.saturating_add(self.max_age);
        if deadline <= now {
            // Too old on arrival to say anything.
            return;
        }
        if !streamed
            && let Some(BookState::Live(live)) = self.books.get(&key)
            && !live.streamed
            && live.observed_at > observed
        {
            // A slower request overtaken by a later one.
            return;
        }
        // A book in doubt takes a polled snapshot as any polled book would: only its own
        // stream can make it streamed again.
        if !streamed
            && let Some(BookState::Live(live)) = self.books.get_mut(&key)
            && live.streamed
            && live.doubt.is_none()
        {
            if live.book.asks == book.asks {
                live.strikes = 0;
            } else {
                live.strikes += 1;
                if live.strikes < STREAM_STRIKES {
                    return;
                }
            }
        }
        self.observations += 1;
        self.deadlines.push(Reverse((deadline, key.clone())));
        self.books.insert(
            key.clone(),
            BookState::Live(LiveBook {
                book,
                observations: self.observations,
                observed_at: observed,
                // A poll that agreed with the stream leaves the book streamed.
                streamed: streamed
                    || matches!(
                        self.books.get(&key),
                        Some(BookState::Live(live))
                            if live.streamed && live.strikes == 0 && live.doubt.is_none()
                    ),
                deadline,
                strikes: 0,
                doubt: None,
            }),
        );
        self.dirty.insert(key);
    }

    /// The venue's stream is alive at `now`: its streamed books stay current.
    pub fn heartbeat(&mut self, venue: VenueId, now: Millis) {
        let deadline = now.saturating_add(self.max_age);
        for (key, state) in &mut self.books {
            if key.venue == venue
                && let BookState::Live(live) = state
                && live.streamed
                && live.doubt.is_none()
            {
                live.deadline = deadline;
                self.deadlines.push(Reverse((deadline, key.clone())));
            }
        }
    }

    /// The stream missed an update to a book and is fetching a fresh one. The book stays in
    /// use for at most `grace` more (never past its own age budget), so that a resync that
    /// completes in time does not look like the market going away; if no fresh book has
    /// arrived by then it becomes unusable for `reason`. A book already in doubt keeps its
    /// first deadline.
    pub fn doubt(&mut self, key: ListingKey, reason: &str, now: Millis, grace: Millis) {
        if let Some(BookState::Live(live)) = self.books.get_mut(&key)
            && live.doubt.is_none()
        {
            live.doubt = Some(reason.to_string());
            live.deadline = live.deadline.min(now.saturating_add(grace));
            self.deadlines.push(Reverse((live.deadline, key)));
        }
    }

    /// Marks a listing's book unusable until a new one arrives.
    pub fn invalidate(&mut self, key: ListingKey, reason: &str) {
        if matches!(self.books.get(&key), Some(BookState::Live(_))) {
            self.books.insert(
                key.clone(),
                BookState::Invalid {
                    reason: reason.to_string(),
                },
            );
            self.dirty.insert(key);
        }
    }

    /// The venue's stream went down and is reconnecting: every streamed book of the venue is
    /// put in doubt, as [`doubt`](Self::doubt) does for one. A reconnect that delivers fresh
    /// books within `grace` does not look like every market going away at once.
    pub fn doubt_streamed(&mut self, venue: VenueId, reason: &str, now: Millis, grace: Millis) {
        let mut lost: Vec<ListingKey> = self
            .books
            .iter()
            .filter(|(key, state)| {
                key.venue == venue && matches!(state, BookState::Live(live) if live.streamed)
            })
            .map(|(key, _)| key.clone())
            .collect();
        lost.sort();
        for key in lost {
            self.doubt(key, reason, now, grace);
        }
    }

    /// One connection of the venue's stream is alive at `now`: the streamed books among
    /// `listings` stay current. As [`heartbeat`](Self::heartbeat), but costs the size of the
    /// shard rather than of the store, and says nothing about the venue's other books.
    pub fn heartbeat_listings(&mut self, venue: VenueId, listings: &[String], now: Millis) {
        let deadline = now.saturating_add(self.max_age);
        for id in listings {
            let key = ListingKey::new(venue, id);
            if let Some(BookState::Live(live)) = self.books.get_mut(&key)
                && live.streamed
                && live.doubt.is_none()
                && live.deadline != deadline
            {
                live.deadline = deadline;
                self.deadlines.push(Reverse((deadline, key)));
            }
        }
    }

    /// One connection of the venue's stream went down and is reconnecting: the streamed books
    /// among `listings` are put in doubt, as [`doubt_streamed`](Self::doubt_streamed) does
    /// for the whole venue. Polled books and listings the store does not hold are left alone.
    pub fn doubt_listings(
        &mut self,
        venue: VenueId,
        listings: &[String],
        reason: &str,
        now: Millis,
        grace: Millis,
    ) {
        for id in listings {
            let key = ListingKey::new(venue, id);
            if matches!(self.books.get(&key), Some(BookState::Live(live)) if live.streamed) {
                self.doubt(key, reason, now, grace);
            }
        }
    }

    /// Expires every book whose age budget ended at or before `now`.
    pub fn expire(&mut self, now: Millis) {
        // At full coverage, heartbeats can extend thousands of deadlines per second.
        // Rebuild occasionally so obsolete entries cannot grow with the message rate.
        if self.deadlines.len() > self.books.len().saturating_mul(4).max(1024) {
            self.deadlines = self
                .books
                .iter()
                .filter_map(|(key, state)| match state {
                    BookState::Live(live) => Some(Reverse((live.deadline, key.clone()))),
                    BookState::Invalid { .. } => None,
                })
                .collect();
        }
        while let Some(Reverse((deadline, _))) = self.deadlines.peek() {
            if *deadline > now {
                break;
            }
            let Some(Reverse((deadline, key))) = self.deadlines.pop() else {
                break;
            };
            let reason = match self.books.get(&key) {
                Some(BookState::Live(live)) if live.deadline == deadline => {
                    live.doubt.clone().unwrap_or_else(|| "expired".to_string())
                }
                _ => continue,
            };
            self.invalidate(key, &reason);
        }
    }

    /// Forgets listings for which `keep` is false.
    pub fn retain(&mut self, keep: impl Fn(&ListingKey) -> bool) {
        self.books.retain(|key, _| keep(key));
        self.dirty.retain(|key| keep(key));
    }

    pub fn live(&self, key: &ListingKey) -> Option<&LiveBook> {
        match self.books.get(key) {
            Some(BookState::Live(live)) => Some(live),
            _ => None,
        }
    }

    pub fn state(&self, key: &ListingKey) -> Option<&BookState> {
        self.books.get(key)
    }

    pub fn live_count(&self) -> usize {
        self.books
            .values()
            .filter(|state| matches!(state, BookState::Live(_)))
            .count()
    }

    pub fn streamed_count(&self) -> usize {
        self.books
            .values()
            .filter(|state| matches!(state, BookState::Live(live) if live.streamed))
            .count()
    }

    /// The listings whose state changed since the last call, in a stable order.
    pub fn drain_dirty(&mut self) -> Vec<ListingKey> {
        std::mem::take(&mut self.dirty).into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arbscope_core::model::Ladder;
    use jiff::Timestamp;

    fn book() -> BookSnapshot {
        BookSnapshot {
            asks: [Ladder::default(), Ladder::default()],
            venue_time: None,
            received: Timestamp::UNIX_EPOCH,
        }
    }

    fn key(id: &str) -> ListingKey {
        ListingKey::new(VenueId::Predict, id)
    }

    #[test]
    fn repeated_heartbeats_bound_deadlines_without_extending_other_books() {
        let mut store = BookStore::new(10000);
        store.install(key("a"), book(), true, 0);
        store.install(key("b"), book(), true, 0);
        for now in 1..5_000 {
            store.heartbeat_listings(VenueId::Predict, &["a".into()], now);
            store.expire(now);
        }
        assert!(store.deadlines.len() <= 1024);
        store.expire(10_000);
        assert!(store.live(&key("a")).is_some());
        assert!(store.live(&key("b")).is_none());
        store.expire(14_999);
        assert!(store.live(&key("a")).is_none());
    }

    #[test]
    fn a_book_expires_on_time_with_no_traffic() {
        let mut store = BookStore::new(1_000);
        store.install(key("a"), book(), false, 0);
        assert_eq!(store.drain_dirty(), [key("a")]);
        store.expire(999);
        assert!(store.live(&key("a")).is_some());
        assert!(store.drain_dirty().is_empty());
        store.expire(1_000);
        assert_eq!(
            store.state(&key("a")),
            Some(&BookState::Invalid {
                reason: "expired".into()
            })
        );
        assert_eq!(store.drain_dirty(), [key("a")]);
    }

    #[test]
    fn a_fresh_observation_extends_the_deadline() {
        let mut store = BookStore::new(1_000);
        store.install(key("a"), book(), false, 0);
        store.install(key("a"), book(), false, 600);
        // The first observation's deadline passes without effect.
        store.expire(1_000);
        let live = store.live(&key("a")).unwrap();
        assert_eq!((live.observations, live.observed_at), (2, 600));
        store.expire(1_600);
        assert!(store.live(&key("a")).is_none());
    }

    #[test]
    fn invalidation_is_immediate_and_a_new_book_recovers() {
        let mut store = BookStore::new(1_000);
        store.install(key("a"), book(), false, 0);
        store.drain_dirty();
        store.invalidate(key("a"), "disconnected");
        assert!(store.live(&key("a")).is_none());
        assert_eq!(store.drain_dirty(), [key("a")]);
        // Invalidating again changes nothing.
        store.invalidate(key("a"), "disconnected");
        assert!(store.drain_dirty().is_empty());
        store.install(key("a"), book(), false, 10);
        assert_eq!(store.live_count(), 1);
    }

    fn book_at(price: rust_decimal::Decimal) -> BookSnapshot {
        let ladder = Ladder::new(vec![arbscope_core::model::Level {
            price,
            size: rust_decimal::Decimal::ONE,
        }])
        .unwrap();
        BookSnapshot {
            asks: [ladder, Ladder::default()],
            ..book()
        }
    }

    #[test]
    fn a_streamed_book_lives_while_its_stream_does() {
        let mut store = BookStore::new(1_000);
        store.install(key("a"), book(), true, 0);
        store.install(key("polled"), book(), false, 0);
        store.heartbeat(VenueId::Predict, 900);
        store.expire(1_500);
        // The heartbeat kept the streamed book; the polled one aged out.
        assert!(store.live(&key("a")).is_some());
        assert!(store.live(&key("polled")).is_none());
        assert_eq!(store.live(&key("a")).unwrap().current_at(1_500), 1_500);
        // No more heartbeats: it expires like anything else.
        store.expire(1_900);
        assert!(store.live(&key("a")).is_none());
    }

    #[test]
    fn a_poll_confirms_a_streamed_book_but_does_not_replace_it() {
        let mut store = BookStore::new(10_000);
        let (streamed, other) = (
            book_at(rust_decimal::Decimal::new(40, 2)),
            book_at(rust_decimal::Decimal::new(41, 2)),
        );
        store.install(key("a"), streamed.clone(), true, 0);
        store.drain_dirty();

        // Agreement is a fresh observation of the same streamed book.
        store.install(key("a"), streamed.clone(), false, 100);
        let live = store.live(&key("a")).unwrap();
        assert!(live.streamed && live.observations == 2 && live.book == streamed);

        // Disagreement is ignored twice, then the stream is distrusted.
        store.drain_dirty();
        store.install(key("a"), other.clone(), false, 200);
        store.install(key("a"), other.clone(), false, 300);
        assert!(store.drain_dirty().is_empty());
        assert_eq!(store.live(&key("a")).unwrap().book, streamed);
        store.install(key("a"), other.clone(), false, 400);
        let live = store.live(&key("a")).unwrap();
        assert!(!live.streamed && live.book == other);

        // The stream going down puts only streamed books in doubt, and they run out together
        // unless the stream delivers them again.
        store.install(key("b"), streamed.clone(), true, 500);
        store.install(key("c"), streamed.clone(), true, 500);
        store.doubt_streamed(VenueId::Predict, "stream down", 600, 100);
        assert!(!store.live(&key("a")).unwrap().doubted());
        assert!(store.live(&key("b")).unwrap().doubted());
        store.install(key("c"), streamed, true, 650);
        store.expire(700);
        assert!(store.live(&key("a")).is_some() && store.live(&key("b")).is_none());
        assert!(!store.live(&key("c")).unwrap().doubted());
        assert_eq!(
            store.state(&key("b")),
            Some(&BookState::Invalid {
                reason: "stream down".into()
            })
        );
    }

    #[test]
    fn a_shard_refreshes_and_doubts_only_its_own_streamed_books() {
        let ids = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect::<Vec<_>>();
        let mut store = BookStore::new(1_000);
        store.install(key("a"), book(), true, 0);
        store.install(key("b"), book(), true, 0);
        store.install(key("polled"), book(), false, 0);
        store.install(ListingKey::new(VenueId::Polymarket, "a"), book(), true, 0);
        store.drain_dirty();

        // Only the named streamed book of the named venue is kept current. A listing the
        // store does not hold is ignored, and a polled one is not made to live longer.
        store.heartbeat_listings(VenueId::Predict, &ids(&["a", "polled", "unknown"]), 900);
        store.expire(1_500);
        assert!(store.live(&key("a")).is_some());
        assert!(store.live(&key("b")).is_none());
        assert!(store.live(&key("polled")).is_none());
        assert!(
            store
                .live(&ListingKey::new(VenueId::Polymarket, "a"))
                .is_none()
        );
        assert_eq!(store.state(&key("unknown")), None);

        // A shard going down doubts its streamed books and nothing else.
        store.install(key("b"), book(), true, 1_500);
        store.install(key("polled"), book(), false, 1_500);
        store.doubt_listings(
            VenueId::Predict,
            &ids(&["a", "polled"]),
            "shard down",
            1_600,
            100,
        );
        assert!(store.live(&key("a")).unwrap().doubted());
        assert!(!store.live(&key("b")).unwrap().doubted());
        assert!(!store.live(&key("polled")).unwrap().doubted());
        // Its heartbeat does not rescue a doubted book; only a fresh streamed book does.
        store.heartbeat_listings(VenueId::Predict, &ids(&["a", "b"]), 1_650);
        store.expire(1_700);
        assert_eq!(
            store.state(&key("a")),
            Some(&BookState::Invalid {
                reason: "shard down".into()
            })
        );
        assert!(store.live(&key("b")).is_some() && store.live(&key("polled")).is_some());
    }
}
