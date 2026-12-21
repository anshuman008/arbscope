//! Each socket owns a bounded inbox and a stable set of complete listings. There is
//! deliberately no shared forwarding queue: retiring a socket drops its pending frames.
use std::collections::{BTreeMap, HashMap};
use std::future::poll_fn;
use std::task::Poll;

use arbscope_core::model::Ladder;
use arbscope_venues::stream::{StreamEvent, StreamHandle};
use arbscope_venues::{BookSnapshot, VenueError, VenueId, polymarket};
use jiff::Timestamp;
use tokio::sync::mpsc;

use crate::engine::Input;
use crate::store::ListingKey;
use crate::watch::StreamState;

pub(crate) type Targets = BTreeMap<String, Vec<String>>;
type Halves = [Option<polymarket::TokenBook>; 2];
type Start<B> = Box<dyn Fn(mpsc::Sender<StreamEvent<B>>) -> StreamHandle + Send + Sync>;

pub(crate) trait Assemble: Sized {
    fn assemble(
        self,
        halves: &mut Halves,
        index: usize,
        venue_time: Option<Timestamp>,
        received: Timestamp,
    ) -> Option<BookSnapshot>;
}

impl Assemble for [Ladder; 2] {
    fn assemble(
        self,
        _: &mut Halves,
        _: usize,
        venue_time: Option<Timestamp>,
        received: Timestamp,
    ) -> Option<BookSnapshot> {
        Some(BookSnapshot {
            asks: self,
            venue_time,
            received,
        })
    }
}

impl Assemble for Ladder {
    fn assemble(
        self,
        halves: &mut Halves,
        index: usize,
        venue_time: Option<Timestamp>,
        received: Timestamp,
    ) -> Option<BookSnapshot> {
        halves[index] = Some(polymarket::TokenBook {
            asks: self,
            venue_time,
            received,
        });
        let [Some(first), Some(second)] = halves else {
            return None;
        };
        Some(polymarket::snapshot(first.clone(), second.clone()))
    }
}

#[derive(Default)]
struct Listing {
    keys: Vec<String>,
    halves: Halves,
}

struct Route {
    id: String,
    index: usize,
    since: Timestamp,
}

struct Shard<B> {
    listings: BTreeMap<String, Listing>,
    routes: HashMap<String, Route>,
    socket: Option<(StreamHandle, mpsc::Receiver<StreamEvent<B>>)>,
    state: StreamState,
}

impl<B> Default for Shard<B> {
    fn default() -> Self {
        Self {
            listings: BTreeMap::new(),
            routes: HashMap::new(),
            socket: None,
            state: StreamState::Connecting,
        }
    }
}

impl<B: Assemble> Shard<B> {
    fn apply(&mut self, venue: VenueId, event: StreamEvent<B>) -> Option<Input> {
        match event {
            StreamEvent::Up => {
                self.state = StreamState::Live;
                None
            }
            StreamEvent::Alive => Some(Input::ShardAlive {
                venue,
                listings: self.listings.keys().cloned().collect(),
            }),
            StreamEvent::Down { reason } => {
                self.state = StreamState::Down(reason.clone());
                for listing in self.listings.values_mut() {
                    listing.halves = [None, None];
                }
                Some(Input::ShardDown {
                    venue,
                    listings: self.listings.keys().cloned().collect(),
                    reason,
                })
            }
            StreamEvent::Lost { key, reason } => {
                let route = self.routes.get(&key)?;
                self.listings.get_mut(&route.id)?.halves[route.index] = None;
                Some(Input::Doubt {
                    listing: ListingKey::new(venue, &route.id),
                    reason,
                })
            }
            StreamEvent::Book {
                key,
                book,
                venue_time,
                received,
            } => {
                let route = self.routes.get(&key)?;
                // A removed key can be assigned again before its old inbox drains.
                if received < route.since {
                    return None;
                }
                let listing = ListingKey::new(venue, &route.id);
                let halves = &mut self.listings.get_mut(&route.id)?.halves;
                // A queue burst cannot turn a delayed update into a new observation.
                if Timestamp::now().duration_since(received).as_millis() > 2_000 {
                    halves[route.index] = None;
                    return Some(Input::Doubt {
                        listing,
                        reason: "stream event delayed over two seconds".into(),
                    });
                }
                let book = book.assemble(halves, route.index, venue_time, received)?;
                Some(Input::Book {
                    listing,
                    book,
                    streamed: true,
                })
            }
        }
    }
}

pub(crate) struct Pool<B> {
    venue: VenueId,
    size: usize,
    shards: Vec<Shard<B>>,
    cursor: usize,
    start: Start<B>,
}

impl<B: Assemble> Pool<B> {
    pub(crate) fn new(
        venue: VenueId,
        size: usize,
        start: impl Fn(mpsc::Sender<StreamEvent<B>>) -> StreamHandle + Send + Sync + 'static,
    ) -> Self {
        Self {
            venue,
            size: size.clamp(1, 100),
            shards: Vec::new(),
            cursor: 0,
            start: Box::new(start),
        }
    }

    /// Pin surviving subscriptions, then fill vacancies in deterministic listing order.
    /// Healthy sockets do not reconnect just because the hot-pair ranking changed.
    pub(crate) fn plan(&mut self, mut wanted: Targets, dropped: &mut Vec<ListingKey>) {
        for shard in &mut self.shards {
            shard.listings.retain(|id, listing| {
                if wanted.get(id) == Some(&listing.keys) {
                    wanted.remove(id);
                    true
                } else {
                    dropped.push(ListingKey::new(self.venue, id));
                    for key in &listing.keys {
                        shard.routes.remove(key);
                    }
                    false
                }
            });
        }
        let since = Timestamp::now();
        let mut rest = wanted.into_iter().peekable();
        let mut i = 0;
        while rest.peek().is_some() {
            if i == self.shards.len() {
                self.shards.push(Shard::default());
            }
            let shard = &mut self.shards[i];
            for (id, keys) in rest.by_ref().take(self.size - shard.listings.len()) {
                for (index, key) in keys.iter().enumerate() {
                    shard.routes.insert(
                        key.clone(),
                        Route {
                            id: id.clone(),
                            index,
                            since,
                        },
                    );
                }
                shard.listings.insert(
                    id,
                    Listing {
                        keys,
                        ..Listing::default()
                    },
                );
            }
            i += 1;
        }
        self.shards.retain(|s| !s.listings.is_empty());
        for s in &self.shards {
            if let Some((handle, _)) = &s.socket {
                handle.follow(s.routes.keys().cloned());
            }
        }
    }

    /// Called once a second, including when discovery first completes.
    pub(crate) fn ramp(&mut self) {
        if let Some(s) = self.shards.iter_mut().find(|s| s.socket.is_none()) {
            let (tx, rx) = mpsc::channel(512);
            let handle = (self.start)(tx);
            handle.follow(s.routes.keys().cloned());
            s.socket = Some((handle, rx));
        }
    }

    pub(crate) fn health(&self) -> (StreamState, usize, usize) {
        let live = self
            .shards
            .iter()
            .filter(|s| s.state == StreamState::Live)
            .count();
        let state = if self.shards.is_empty() {
            StreamState::Off
        } else if live == self.shards.len() {
            StreamState::Live
        } else {
            self.shards
                .iter()
                .find_map(|s| match &s.state {
                    StreamState::Down(_) => Some(s.state.clone()),
                    _ => None,
                })
                .unwrap_or(StreamState::Connecting)
        };
        (state, live, self.shards.len())
    }

    /// Poll fairly even when a single market has a continuous burst of updates.
    pub(crate) async fn recv(&mut self) -> Result<Option<Input>, VenueError> {
        poll_fn(|cx| {
            let len = self.shards.len();
            for n in 0..len {
                let i = (self.cursor + n) % len;
                let shard = &mut self.shards[i];
                let Some((_, rx)) = &mut shard.socket else {
                    continue;
                };
                if let Poll::Ready(event) = rx.poll_recv(cx) {
                    self.cursor = (i + 1) % len;
                    return Poll::Ready(match event {
                        Some(event) => Ok(shard.apply(self.venue, event)),
                        None => Err(VenueError::Invalid(format!(
                            "{} stream worker ended",
                            self.venue.name()
                        ))),
                    });
                }
            }
            Poll::Pending
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const PM: VenueId = VenueId::Polymarket;

    fn targets(range: std::ops::Range<usize>) -> Targets {
        range
            .map(|n| {
                (
                    format!("m{n:05}"),
                    vec![format!("yes{n}"), format!("no{n}")],
                )
            })
            .collect()
    }

    fn book(key: &str) -> StreamEvent<Ladder> {
        StreamEvent::Book {
            key: key.into(),
            book: Ladder::default(),
            received: Timestamp::now(),
            venue_time: None,
        }
    }

    #[test]
    fn eight_thousand_pairs_stay_pinned_when_membership_changes() {
        let mut pool = Pool::<Ladder>::new(PM, 100, |_| unreachable!());
        let mut dropped = vec![];
        pool.plan(targets(0..8000), &mut dropped);
        assert_eq!(pool.shards.len(), 80);
        assert!(pool.shards.iter().all(|s| s.routes.len() == 200));
        pool.plan(targets(1..8001), &mut dropped);
        assert_eq!(dropped, [ListingKey::new(PM, "m00000")]);
        assert!(pool.shards[0].routes.contains_key("yes8000"));
        for (i, s) in pool.shards.iter().enumerate() {
            for n in i * 100..(i + 1) * 100 {
                if n > 0 {
                    assert!(s.routes.contains_key(&format!("yes{n}")));
                    assert!(s.routes.contains_key(&format!("no{n}")));
                }
            }
        }
        pool.plan(Targets::new(), &mut dropped);
        assert!(pool.shards.is_empty());
    }

    #[test]
    fn a_drop_clears_only_its_own_halves() {
        let mut pool = Pool::<Ladder>::new(PM, 1, |_| unreachable!());
        pool.plan(targets(0..2), &mut vec![]);
        for (n, s) in pool.shards.iter_mut().enumerate() {
            assert!(s.apply(PM, book(&format!("yes{n}"))).is_none());
        }
        let down = pool.shards[0].apply(
            PM,
            StreamEvent::Down {
                reason: "lost".into(),
            },
        );
        assert!(matches!(down,Some(Input::ShardDown{listings,..}) if listings==["m00000"]));
        assert!(pool.shards[0].apply(PM, book("no0")).is_none());
        assert!(matches!(
            pool.shards[1].apply(PM, book("no1")),
            Some(Input::Book { .. })
        ));
        assert!(
            matches!(pool.shards[1].apply(PM,StreamEvent::Alive),Some(Input::ShardAlive{listings,..}) if listings==["m00001"])
        );
    }

    #[test]
    fn removed_and_readded_books_cannot_join_a_retired_half() {
        let mut pool = Pool::<Ladder>::new(PM, 2, |_| unreachable!());
        pool.plan(targets(0..2), &mut vec![]);
        pool.shards[0].apply(PM, book("yes0"));
        pool.plan(targets(1..3), &mut vec![]);
        assert!(pool.shards[0].apply(PM, book("no0")).is_none());
        pool.plan(targets(0..2), &mut vec![]);
        let old = StreamEvent::Book {
            key: "yes0".into(),
            book: Ladder::default(),
            received: Timestamp::UNIX_EPOCH,
            venue_time: None,
        };
        assert!(pool.shards[0].apply(PM, old).is_none());
        assert!(pool.shards[0].apply(PM, book("no0")).is_none());
        assert!(matches!(
            pool.shards[0].apply(PM, book("yes0")),
            Some(Input::Book { .. })
        ));
    }
}
