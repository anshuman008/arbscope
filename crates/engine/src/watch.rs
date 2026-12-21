//! Keeps the engine fed.
//!
//! Concurrent sources feed one event loop:
//!
//! - a **sweeper** that polls every pair's books in rounds, forever;
//! - a **rechecker** that gives anything newly opened a second look (live order terms, then
//!   both books again);
//! - **streams** that reprice selected pairs on each book change;
//! - a **rediscovery** timer that rebuilds the set of pairs, and between rebuilds follows
//!   recurring price windows, which are replaced by new markets every few minutes;
//! - a **window sweeper** that polls those short-lived pairs every few seconds.
//!
//! All state lives in the [`Engine`]. The loop here only stamps each input with the time it
//! arrived, records it, and hands it over, so a capture holds everything needed to replay the
//! run.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::latency::Latency;
use crate::pool::{Pool, Targets};
use arbscope_core::model::Ladder;
use arbscope_core::terms::MarketTerms;
use arbscope_venues::{
    BookSnapshot, VenueError, VenueId, limitless_stream, polymarket_stream, predict_stream,
};
use futures_util::StreamExt;
use jiff::Timestamp;
use tokio::sync::{mpsc, watch as latest};
use tokio::task::JoinSet;

use crate::engine::{
    CAPTURE_SCHEMA, CaptureHeader, Config, Engine, Event, Input, Observed, Stamped,
};
use crate::matcher::{Flag, Pair};
use crate::scan::{Funnel, Options, Scanner, window_closed};
use crate::store::{ListingKey, Millis};

/// Pairs fetched per round: one book request to each venue.
const PAIRS_PER_ROUND: usize = 50;
/// A sweep is not repeated sooner than this, however few pairs there are.
const MIN_SWEEP: Duration = Duration::from_secs(2);
/// How often pairs made from price windows are polled.
const WINDOW_POLL: Duration = Duration::from_secs(3);
/// Bounds on the wait before price windows are looked for again.
const WINDOW_REFRESH: (i64, i64) = (10, 60);
/// Second looks in progress at once.
const RECHECKS_AT_ONCE: usize = 4;
/// A second look not started within this long of being asked for is dropped.
const RECHECK_WAIT: Duration = Duration::from_secs(10);
/// Price windows open and close on multiples of this many seconds.
const WINDOW_GRID: i64 = 300;
/// How long after such a moment new windows may still be appearing.
const WINDOW_SETTLING: i64 = 60;

#[derive(Clone, Debug)]
pub struct WatchOptions {
    pub config: Config,
    /// Read at most this many Predict.fun markets when building the set of pairs.
    pub max_markets: usize,
    /// How often to rebuild the set of pairs.
    pub rediscover_every: Duration,
    /// Live streams for selected pairs. `None` polls only.
    pub streams: Option<StreamOptions>,
}

#[derive(Clone, Debug)]
pub struct StreamOptions {
    /// None selects all supported pairs, including ones without a polled price.
    pub pairs: Option<usize>,
    /// Listings per connection (a Polymarket listing needs two tokens).
    pub shard_size: usize,
    pub limitless_url: Option<String>,
    pub polymarket_url: String,
    pub predict_url: String,
    pub predict_api_key: Option<String>,
}

/// Where a run stands after a sweep.
#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct Status {
    pub sweep: u64,
    pub pairs: usize,
    /// Listings with a usable book, out of `2 × pairs` at most.
    pub live_books: usize,
    /// Of those, books kept current by a stream.
    pub streamed_books: usize,
    pub open: usize,
    pub revalidated: usize,
    pub sweep_took: Duration,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamState {
    /// Not in use for this run.
    #[default]
    Off,
    Connecting,
    Live,
    Down(String),
}

/// How the run itself is doing, as opposed to what it found.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct Health {
    /// Adapter timestamp to dequeue, in the same venue order as sockets.
    pub stream_queue: [Latency; 3],
    /// Monotonic engine apply time on streamed books only.
    pub stream_apply: Latency,
    /// Where every market went at the last discovery.
    pub funnel: Funnel,
    pub polymarket_stream: StreamState,
    pub predict_stream: StreamState,
    pub limitless_stream: StreamState,
    pub limitless_drops: u64,
    /// Connected and planned sockets, in Polymarket, Predict.fun, Limitless order.
    pub sockets: [(usize, usize); 3],
    pub targeted_pairs: usize,
    pub overflow_pairs: usize,
    /// Times each stream went down.
    pub polymarket_drops: u64,
    pub predict_drops: u64,
    /// Streamed books given up on (gaps, refused subscriptions) and read again.
    pub books_lost: u64,
    pub last_sweep: Option<Status>,
    /// Inputs applied to the engine so far.
    pub inputs: u64,
    /// Whether every input has been recorded, when a capture was asked for.
    pub capture_complete: bool,
}

pub trait Sink {
    fn events(&mut self, engine: &Engine, at: Millis, events: &[Event]);
    fn status(&mut self, status: Status);
    /// Called about once a second and after every sweep, for displays that show state rather
    /// than events.
    fn refresh(&mut self, _engine: &Engine, _at: Millis, _health: &Health) {}
}

/// Records every input, in order, so the run can be replayed.
pub struct Capture(Option<BufWriter<File>>);

impl Capture {
    pub fn disabled() -> Self {
        Self(None)
    }

    pub fn create(path: &Path, config: &Config) -> std::io::Result<Self> {
        let mut out = BufWriter::new(File::create(path)?);
        let header = CaptureHeader {
            arbscope: env!("CARGO_PKG_VERSION").to_string(),
            schema: CAPTURE_SCHEMA,
            config: config.clone(),
        };
        serde_json::to_writer(&mut out, &header)?;
        out.write_all(b"\n")?;
        Ok(Self(Some(out)))
    }

    /// Whether everything handed to `record` so far was written. A failed write or flush stops
    /// the capture for good: an incomplete capture must not look complete.
    pub fn complete(&self) -> bool {
        self.0.is_some()
    }

    fn record(&mut self, stamped: &Stamped) {
        let Some(out) = self.0.as_mut() else { return };
        let result = serde_json::to_writer(&mut *out, stamped)
            .map_err(std::io::Error::from)
            .and_then(|()| out.write_all(b"\n"));
        if let Err(e) = result {
            tracing::error!("capture write failed; the capture is incomplete from here: {e}");
            self.0 = None;
        }
    }

    pub fn flush(&mut self) {
        if let Some(out) = self.0.as_mut()
            && let Err(e) = out.flush()
        {
            tracing::error!("capture flush failed; the capture is incomplete from here: {e}");
            self.0 = None;
        }
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        self.flush();
    }
}

/// Everything the background tasks report.
enum Report {
    /// A full discovery. Venues named in `failed` could not be read: their pairs are
    /// missing from `pairs` and the ones in force are kept.
    Registry {
        pairs: Vec<Pair>,
        funnel: Funnel,
        failed: Vec<VenueId>,
    },
    /// The price-window pairs now listed, to replace the ones in force.
    Windows {
        pairs: Vec<Pair>,
        failed: Vec<VenueId>,
    },
    /// Books fetched together. They reach the engine as one input, each with its own age.
    Polled {
        generation: u64,
        books: Vec<(ListingKey, BookSnapshot)>,
    },
    Terms {
        generation: u64,
        listing: ListingKey,
        terms: Option<MarketTerms>,
        reason: Option<String>,
    },
    SweepDone {
        sweep: u64,
        pairs: usize,
        took: Duration,
    },
}

/// The pairs in force and which discovery produced them. Work done for an earlier set is
/// discarded when it reports back, so it cannot overwrite what a later discovery found.
type Generation = (u64, Arc<Vec<Pair>>);

fn polled(
    generation: u64,
    pairs: &[Pair],
    books: Vec<Option<(BookSnapshot, BookSnapshot)>>,
) -> Report {
    let mut out = Vec::new();
    for (pair, books) in pairs.iter().zip(books) {
        // A missing book is not reported: the old one simply ages out.
        let Some((book_a, book_b)) = books else {
            continue;
        };
        out.push((ListingKey::new(pair.a.venue, &pair.a.id), book_a));
        out.push((ListingKey::new(pair.b.venue, &pair.b.id), book_b));
    }
    Report::Polled {
        generation,
        books: out,
    }
}

/// The venues paired with Polymarket. Each is polled on its own cycle: their request budgets
/// are separate, so a venue that serves one book per request must not hold up the others.
const SWEPT: [VenueId; 4] = [
    VenueId::Predict,
    VenueId::Opinion,
    VenueId::Limitless,
    VenueId::World,
];

/// Pairs fetched together in one round of a venue that serves one book per request, so that
/// what is read reaches the engine while it is fresh.
const SINGLE_ROUND: usize = 8;

/// Polls every pair's books, venue by venue, round after round. The venues' request budgets
/// set the pace. A sweep is done each time every venue has been all the way through its
/// pairs since the last one, so its time is the slowest venue's.
async fn sweeper(
    scanner: Arc<Scanner>,
    pairs: latest::Receiver<Generation>,
    reports: mpsc::Sender<Report>,
) {
    let (cycles_tx, mut cycles) = mpsc::channel::<(usize, usize)>(SWEPT.len());
    let venues = futures_util::future::join_all(SWEPT.iter().enumerate().map(|(slot, &venue)| {
        sweep_venue(
            scanner.clone(),
            venue,
            slot,
            pairs.clone(),
            reports.clone(),
            cycles_tx.clone(),
        )
    }));
    drop(cycles_tx);
    let count = async {
        let mut started = Instant::now();
        // How many pairs each venue polled in its last finished cycle since the last sweep.
        let mut polled: [Option<usize>; SWEPT.len()] = [None; SWEPT.len()];
        let mut sweep = 0;
        while let Some((slot, pairs)) = cycles.recv().await {
            polled[slot] = Some(pairs);
            if polled.iter().any(Option::is_none) {
                continue;
            }
            sweep += 1;
            let done = Report::SweepDone {
                sweep,
                pairs: polled.iter().flatten().sum(),
                took: started.elapsed(),
            };
            if reports.send(done).await.is_err() {
                return;
            }
            started = Instant::now();
            polled = [None; SWEPT.len()];
        }
    };
    tokio::join!(venues, count);
}

/// One venue's cycle, over and over: its pairs' books, a round at a time.
async fn sweep_venue(
    scanner: Arc<Scanner>,
    venue: VenueId,
    slot: usize,
    pairs: latest::Receiver<Generation>,
    reports: mpsc::Sender<Report>,
    cycles: mpsc::Sender<(usize, usize)>,
) {
    let per_round = if venue == VenueId::Predict {
        PAIRS_PER_ROUND
    } else {
        SINGLE_ROUND
    };
    loop {
        let started = Instant::now();
        let mut done = 0;
        let total = loop {
            // Read afresh each round. When the pairs are replaced mid-cycle it carries on
            // from the same place in the new list: price windows replace it every few
            // minutes, and starting over each time would never reach the end. Price windows
            // themselves have their own, faster sweeper.
            let (generation, current) = pairs.borrow().clone();
            let mine: Vec<&Pair> = current
                .iter()
                .filter(|pair| pair.b.venue == venue && !is_window(pair))
                .collect();
            if done >= mine.len() {
                break mine.len();
            }
            let end = (done + per_round).min(mine.len());
            let round: Vec<Pair> = mine[done..end].iter().map(|&pair| pair.clone()).collect();
            done = end;
            let books = scanner.books(&round).await;
            if reports
                .send(polled(generation, &round, books))
                .await
                .is_err()
            {
                return;
            }
        };
        // Nothing or little to poll: wait rather than spin.
        let pause = if total == 0 {
            Duration::from_secs(5)
        } else {
            MIN_SWEEP.saturating_sub(started.elapsed())
        };
        tokio::time::sleep(pause).await;
        if cycles.send((slot, total)).await.is_err() {
            return;
        }
    }
}

/// Polls the pairs made from price windows on their own short cycle. They live for minutes
/// and a full sweep can take longer than that.
async fn window_sweeper(
    scanner: Arc<Scanner>,
    pairs: latest::Receiver<Generation>,
    reports: mpsc::Sender<Report>,
) {
    let mut every = tokio::time::interval(WINDOW_POLL);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        every.tick().await;
        let (generation, current) = pairs.borrow().clone();
        let windows: Vec<Pair> = current.iter().filter(|p| is_window(p)).cloned().collect();
        for round in windows.chunks(PAIRS_PER_ROUND) {
            if pairs.borrow().0 != generation {
                // Replaced meanwhile: what is fetched for the old set would be discarded.
                break;
            }
            let books = scanner.books(round).await;
            if reports
                .send(polled(generation, round, books))
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

/// Whether the pair was made by matching price windows. A reviewed or mirrored pair whose
/// market happens to be a window is not one of these and is never swapped out with them.
fn is_window(pair: &Pair) -> bool {
    pair.flags.contains(&Flag::Window)
}

/// What a pair was made on, for telling whether a refreshed one is the same pair.
fn made_on(pair: &Pair) -> impl PartialEq + use<> {
    (
        (pair.a.id.clone(), pair.b.venue, pair.b.id.clone()),
        pair.mapping,
        pair.a.settlement.rules_hash.clone(),
        pair.b.settlement.rules_hash.clone(),
        pair.terms_b.clone(),
        pair.b.window.clone(),
    )
}

/// The second look at a pair: both venues' live order terms, then both books again.
async fn rechecker(
    scanner: Arc<Scanner>,
    requests: mpsc::Receiver<(u64, Pair, Instant)>,
    reports: mpsc::Sender<Report>,
) {
    let requests = futures_util::stream::unfold(requests, |mut requests| async move {
        requests.recv().await.map(|request| (request, requests))
    });
    // Several at once: a gap lasts seconds, and one second look is three requests.
    let mut done = std::pin::pin!(
        requests
            .map(|(generation, pair, asked)| recheck(scanner.clone(), generation, pair, asked))
            .buffer_unordered(RECHECKS_AT_ONCE)
    );
    while let Some(out) = done.next().await {
        for report in out {
            if reports.send(report).await.is_err() {
                return;
            }
        }
    }
}

/// One second look: both venues' order terms together, then both books.
async fn recheck(
    scanner: Arc<Scanner>,
    generation: u64,
    pair: Pair,
    asked: Instant,
) -> Vec<Report> {
    // A request that waited this long is for a gap that has most likely gone. If it has
    // not, it is asked for again after the next sweep.
    if asked.elapsed() > RECHECK_WAIT {
        return Vec::new();
    }
    let mut out = Vec::new();
    // A failed request leaves the terms as they were, and the track unconfirmed: it is
    // asked again after the next sweep.
    let (a, b) = tokio::join!(
        scanner.polymarket.clob_market(&pair.a.id),
        scanner.fresh_terms_b(&pair)
    );
    match a {
        Ok(clob) => {
            let (terms, reason) = match clob.confirm(&pair.a) {
                Ok(terms) => (Some(terms), None),
                Err(why) => (None, Some(why)),
            };
            out.push(Report::Terms {
                generation,
                listing: ListingKey::new(VenueId::Polymarket, &pair.a.id),
                terms,
                reason,
            });
        }
        Err(e) => tracing::debug!("recheck: {e}"),
    }
    match b {
        Ok(fresh) => {
            let (terms, reason) = match fresh {
                Ok(terms) => (Some(terms), None),
                Err(why) => (None, Some(why)),
            };
            out.push(Report::Terms {
                generation,
                listing: ListingKey::new(pair.b.venue, &pair.b.id),
                terms,
                reason,
            });
        }
        Err(e) => tracing::debug!("recheck: {e}"),
    }
    let books = scanner.books(std::slice::from_ref(&pair)).await;
    out.push(polled(generation, std::slice::from_ref(&pair), books));
    out
}

/// Rebuilds the set of pairs every `every`. In between, looks for new price windows shortly
/// after the current ones close and reports them, to be swapped in for the old ones.
async fn rediscoverer(
    scanner: Arc<Scanner>,
    discovery: Options,
    every: Duration,
    pairs: latest::Receiver<Generation>,
    reports: mpsc::Sender<Report>,
) {
    let mut full_due = Instant::now() + every;
    loop {
        let until_full = full_due.saturating_duration_since(Instant::now());
        let wait = if scanner.follows_windows() {
            let now = Timestamp::now().as_second();
            let next_close = pairs
                .borrow()
                .1
                .iter()
                .filter(|pair| is_window(pair))
                .filter_map(|pair| pair.a.window.as_ref())
                .map(|w| w.closes)
                .min();
            // New windows are listed as the old ones close.
            let seconds = if now.rem_euclid(WINDOW_GRID) < WINDOW_SETTLING {
                // Venues list a new window up to a minute after the old one closes, each at
                // its own moment: keep looking until they have.
                WINDOW_REFRESH.0
            } else {
                next_close
                    .map_or(WINDOW_REFRESH.1, |close| close.saturating_sub(now) + 2)
                    .clamp(WINDOW_REFRESH.0, WINDOW_REFRESH.1)
            };
            until_full.min(Duration::from_secs(seconds.unsigned_abs()))
        } else {
            until_full
        };
        tokio::time::sleep(wait).await;

        let report = if Instant::now() >= full_due {
            full_due = Instant::now() + every;
            match scanner.discover(&discovery).await {
                Ok(found) => Report::Registry {
                    pairs: found.pairs,
                    funnel: found.funnel,
                    failed: found.failed,
                },
                Err(e) => {
                    tracing::warn!("rediscovery failed, keeping the current pairs: {e}");
                    continue;
                }
            }
        } else {
            let found = scanner.discover_windows(&discovery).await;
            Report::Windows {
                pairs: found.pairs,
                failed: found.failed,
            }
        };
        if reports.send(report).await.is_err() {
            return;
        }
    }
}

/// Bound fan-out even when the registry grows unexpectedly.
const MAX_SHARDS: usize = 128;
struct Streams {
    options: StreamOptions,
    pm: Pool<Ladder>,
    pf: Pool<[Ladder; 2]>,
    lm: Pool<[Ladder; 2]>,
}

impl Streams {
    fn new(options: StreamOptions) -> Self {
        let size = options.shard_size;
        let pm = options.polymarket_url.clone();
        let pf = options.predict_url.clone();
        let key = options.predict_api_key.clone().unwrap_or_default();
        let lm = options.limitless_url.clone().unwrap_or_default();
        Self {
            options,
            pm: Pool::new(VenueId::Polymarket, size, move |tx| {
                polymarket_stream::spawn(&pm, tx)
            }),
            pf: Pool::new(VenueId::Predict, size, move |tx| {
                predict_stream::spawn(&pf, &key, tx)
            }),
            lm: Pool::new(VenueId::Limitless, size, move |tx| {
                limitless_stream::spawn(&lm, tx)
            }),
        }
    }
    fn ramp(&mut self, health: &mut Health) {
        self.pm.ramp();
        self.pf.ramp();
        self.lm.ramp();
        let (pm, a, b) = self.pm.health();
        let (pf, c, d) = self.pf.health();
        let (lm, e, f) = self.lm.health();
        health.polymarket_stream = pm;
        health.predict_stream = pf;
        health.limitless_stream = lm;
        health.stream_queue = [
            self.pm.latency.clone(),
            self.pf.latency.clone(),
            self.lm.latency.clone(),
        ];
        health.sockets = [(a, b), (c, d), (e, f)];
    }
    async fn next(streams: &mut Option<Self>) -> Result<Option<Input>, VenueError> {
        let Some(s) = streams else {
            return std::future::pending().await;
        };
        tokio::select! {
            input=s.pm.recv()=>input,
            input=s.pf.recv()=>input,
            input=s.lm.recv()=>input,
        }
    }
}

struct Run<'a> {
    engine: Engine,
    capture: &'a mut Capture,
    sink: &'a mut dyn Sink,
    started: Instant,
    rechecks: mpsc::Sender<(u64, Pair, Instant)>,
    /// Which discovery the engine's pairs came from.
    generation: u64,
    /// When each listing of a price-window pair closes, in Unix seconds.
    closes: HashMap<ListingKey, i64>,
    /// Listings already told to the engine as closed.
    expired: HashSet<ListingKey>,
    health: Health,
    capturing: bool,
}

impl Run<'_> {
    fn now(&self) -> Millis {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn feed(&mut self, at: Millis, input: Input) {
        let stamped = Stamped { at, input };
        self.capture.record(&stamped);
        self.health.inputs += 1;
        self.health.capture_complete = !self.capturing || self.capture.complete();
        let start = matches!(&stamped.input, Input::Book { streamed: true, .. }).then(Instant::now);
        let events = self.engine.apply(at, stamped.input);
        if let Some(start) = start {
            self.health
                .stream_apply
                .record(i128::from(start.elapsed().as_nanos() as u64));
        }
        for event in &events {
            if let Event::Opened { track, .. } = event
                && let Some(pair) = self.engine.pair_of(track)
            {
                // A full queue drops the request; it is made again after the next sweep.
                let _ = self
                    .rechecks
                    .try_send((self.generation, pair.clone(), Instant::now()));
            }
        }
        if !events.is_empty() {
            self.sink.events(&self.engine, at, &events);
        }
    }

    /// Asks again for the second look at every track still waiting for one: the request may
    /// have been dropped, or one of its reads may have failed.
    fn recheck_unconfirmed(&mut self) {
        let mut asked = HashSet::new();
        for (id, track) in self.engine.tracks() {
            if track.revalidated || !asked.insert((&id.a, id.venue_b, &id.b)) {
                continue;
            }
            if let Some(pair) = self.engine.pair_of(id)
                && self
                    .rechecks
                    .try_send((self.generation, pair.clone(), Instant::now()))
                    .is_err()
            {
                break;
            }
        }
    }

    /// Puts a new set of pairs in force.
    fn install(
        &mut self,
        pairs: Vec<Pair>,
        published: &latest::Sender<Generation>,
        funnel: Option<Funnel>,
    ) {
        if let Some(funnel) = funnel {
            self.health.funnel = funnel;
        }
        self.health.funnel.paired = pairs.len();
        self.generation += 1;
        self.closes.clear();
        self.expired.clear();
        for pair in &pairs {
            let closes = [&pair.a, &pair.b]
                .iter()
                .filter_map(|l| l.window.as_ref())
                .map(|w| w.closes)
                .min();
            if let Some(closes) = closes.filter(|_| is_window(pair)) {
                for listing in [&pair.a, &pair.b] {
                    let key = ListingKey::new(listing.venue, &listing.id);
                    let at = self.closes.entry(key).or_insert(closes);
                    *at = (*at).min(closes);
                }
            }
        }
        let _ = published.send((self.generation, Arc::new(pairs.clone())));
        self.feed(self.now(), Input::Registry { pairs });
    }

    /// Pairs in force that the new discovery could not speak for, because their venue
    /// could not be read. A window that has closed is not kept.
    fn kept(&self, failed: &[VenueId], windows_only: bool) -> Vec<Pair> {
        let now = Timestamp::now().as_second();
        self.engine
            .pairs()
            .iter()
            .filter(|pair| failed.contains(&pair.b.venue))
            .filter(|pair| !windows_only || is_window(pair))
            .filter(|pair| !window_closed(pair, now))
            .cloned()
            .collect()
    }

    /// Tells the engine, once, about each price window that has closed: its books stop
    /// being offers at that moment, whatever their age. The moment enters the engine as an
    /// input, so a replay sees it at the same place.
    fn expire_windows(&mut self) {
        let now = Timestamp::now().as_second();
        let mut due: Vec<ListingKey> = self
            .closes
            .iter()
            .filter(|(key, closes)| **closes <= now && !self.expired.contains(*key))
            .map(|(key, _)| key.clone())
            .collect();
        due.sort();
        for listing in due {
            self.expired.insert(listing.clone());
            let reason = "price window closed".to_string();
            self.feed(self.now(), Input::Invalidate { listing, reason });
        }
    }

    /// Feeds books that were fetched together as one input, each with its age.
    fn polled(&mut self, books: Vec<(ListingKey, BookSnapshot)>) {
        self.expire_windows();
        let wall = Timestamp::now();
        let books: Vec<Observed> = books
            .into_iter()
            // A book of a closed window, fetched just before it closed, arrives too late.
            .filter(|(listing, _)| !self.expired.contains(listing))
            .map(|(listing, book)| {
                let age = wall.duration_since(book.received).as_millis();
                Observed {
                    listing,
                    age_ms: u64::try_from(age).unwrap_or_default(),
                    book,
                }
            })
            .collect();
        if books.is_empty() {
            return;
        }
        self.feed(self.now(), Input::Books { books });
    }

    fn streamed(&mut self, input: Input) {
        match &input {
            Input::ShardDown { venue, .. } => match venue {
                VenueId::Polymarket => self.health.polymarket_drops += 1,
                VenueId::Predict => self.health.predict_drops += 1,
                VenueId::Limitless => self.health.limitless_drops += 1,
                _ => {}
            },
            Input::Doubt { listing, .. } => {
                self.health.books_lost += 1;
                // A refused subscription must not invalidate a sound REST snapshot.
                if !self.engine.book(listing).is_some_and(|book| book.streamed) {
                    return;
                }
            }
            Input::Book { listing, .. } if self.expired.contains(listing) => return,
            _ => {}
        }
        self.feed(self.now(), input);
    }

    fn retarget(&mut self, streams: &mut Streams) {
        let options = &streams.options;
        let supported = |pair: &&Pair| match pair.b.venue {
            VenueId::Predict => options.predict_api_key.is_some(),
            VenueId::Limitless => options.limitless_url.is_some(),
            _ => false,
        };
        let pairs: Vec<_> = match options.pairs {
            Some(n) => self.engine.hottest(n, supported),
            None => self.engine.pairs().iter().filter(supported).collect(),
        };
        let mut pm = Targets::new();
        let mut pf = Targets::new();
        let mut lm = Targets::new();
        let capacity = options.shard_size.clamp(1, 100) * MAX_SHARDS;
        self.health.targeted_pairs = pairs.len().min(capacity);
        let overflow = pairs.len().saturating_sub(capacity);
        if overflow > 0 && overflow != self.health.overflow_pairs {
            tracing::warn!("{overflow} pairs exceed the socket budget and will only be polled");
        }
        self.health.overflow_pairs = overflow;
        for pair in pairs.into_iter().take(capacity) {
            pm.insert(
                pair.a.id.clone(),
                pair.a.book_keys.iter().take(2).cloned().collect(),
            );
            let other = if pair.b.venue == VenueId::Predict {
                &mut pf
            } else {
                &mut lm
            };
            other.insert(pair.b.id.clone(), vec![pair.b.id.clone()]);
        }
        let mut dropped = Vec::new();
        streams.pm.plan(pm, &mut dropped);
        streams.pf.plan(pf, &mut dropped);
        streams.lm.plan(lm, &mut dropped);
        dropped.sort();
        for listing in dropped {
            if self.engine.book(&listing).is_some_and(|book| book.streamed) {
                let reason = "no longer followed by stream".to_string();
                self.feed(self.now(), Input::Invalidate { listing, reason });
            }
        }
    }
}

/// Runs until the future is dropped. Fails only if the first discovery fails; later failures
/// are logged and the run carries on with what it has.
pub async fn watch(
    scanner: Arc<Scanner>,
    options: &WatchOptions,
    capture: &mut Capture,
    sink: &mut dyn Sink,
) -> Result<(), VenueError> {
    let discovery = Options {
        policy: options.config.policy,
        max_markets: options.max_markets,
        ..Options::default()
    };
    let found = scanner.discover(&discovery).await?;
    let pairs = found.pairs;

    let (reports_tx, mut reports) = mpsc::channel(64);
    let (rechecks_tx, rechecks_rx) = mpsc::channel(256);
    let (pairs_tx, pairs_rx) = latest::channel((0, Arc::new(pairs.clone())));
    // Dropping the set, on any way out, stops every task.
    let mut tasks = JoinSet::new();
    tasks.spawn(sweeper(
        scanner.clone(),
        pairs_rx.clone(),
        reports_tx.clone(),
    ));
    tasks.spawn(rechecker(scanner.clone(), rechecks_rx, reports_tx.clone()));
    tasks.spawn(window_sweeper(
        scanner.clone(),
        pairs_rx.clone(),
        reports_tx.clone(),
    ));
    tasks.spawn(rediscoverer(
        scanner.clone(),
        discovery,
        options.rediscover_every,
        pairs_rx.clone(),
        reports_tx,
    ));

    let mut streams = options.streams.clone().map(Streams::new);
    let capturing = capture.complete();
    let mut run = Run {
        engine: Engine::new(options.config.clone()),
        capture,
        sink,
        started: Instant::now(),
        rechecks: rechecks_tx,
        generation: 0,
        closes: HashMap::new(),
        expired: HashSet::new(),
        health: Health {
            funnel: found.funnel,
            capture_complete: true,
            ..Health::default()
        },
        capturing,
    };
    run.install(pairs, &pairs_tx, None);
    if let Some(s) = streams.as_mut() {
        run.retarget(s);
    }
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            report = reports.recv() => {
                let Some(report) = report else { return Ok(()) };
                match report {
                    Report::Registry { mut pairs, funnel, failed } => {
                        pairs.extend(run.kept(&failed, false));
                        run.install(pairs, &pairs_tx, Some(funnel));
                        if let Some(s)=streams.as_mut(){run.retarget(s);}
                    }
                    Report::Windows { pairs: mut windows, failed } => {
                        windows.extend(run.kept(&failed, true));
                        let current = run.engine.pairs();
                        let same = |x: &Pair, y: &Pair| made_on(x) == made_on(y);
                        let old: Vec<&Pair> =
                            current.iter().filter(|pair| is_window(pair)).collect();
                        let unchanged = old.len() == windows.len()
                            && windows.iter().all(|new| old.iter().any(|old| same(old, new)));
                        if !unchanged {
                            // Every other pair stays as the engine has it, order terms
                            // read since discovery included.
                            let mut pairs: Vec<Pair> = current
                                .iter()
                                .filter(|pair| !is_window(pair))
                                .cloned()
                                .collect();
                            pairs.extend(windows);
                            run.install(pairs, &pairs_tx, None);
                            if let Some(s)=streams.as_mut(){run.retarget(s);}
                        }
                    }
                    Report::Polled { generation, books } => {
                        if generation == run.generation {
                            run.polled(books);
                        }
                    }
                    Report::Terms { generation, listing, terms, reason } => {
                        if generation == run.generation {
                            run.feed(run.now(), Input::Terms { listing, terms, reason });
                        }
                    }
                    Report::SweepDone { sweep, pairs, took } => {
                        if let Some(streams) = streams.as_mut().filter(|s|s.options.pairs.is_some()) {
                            run.retarget(streams);
                        }
                        run.recheck_unconfirmed();
                        run.capture.flush();
                        run.health.capture_complete = !run.capturing || run.capture.complete();
                        let tracks = run.engine.tracks();
                        let status = Status {
                            sweep,
                            pairs,
                            live_books: run.engine.live_books(),
                            streamed_books: run.engine.streamed_books(),
                            open: tracks.len(),
                            revalidated: tracks.values().filter(|t| t.revalidated).count(),
                            sweep_took: took,
                        };
                        run.health.last_sweep = Some(status);
                        run.sink.status(status);
                        run.sink.refresh(&run.engine, run.now(), &run.health);
                    }
                }
            }
            input = Streams::next(&mut streams) => {
                if let Some(input)=input? {run.streamed(input);}
            }
            Some(ended) = tasks.join_next() => {
                // The background tasks run for as long as the watch does. One that ends has
                // failed, and carrying on without it would report a partial view as whole.
                let why = match ended {
                    Err(e) => e.to_string(),
                    Ok(()) => "ended early".to_string(),
                };
                return Err(VenueError::Invalid(format!("a background task stopped: {why}")));
            }
            _ = tick.tick() => {
                if let Some(s)=streams.as_mut(){s.ramp(&mut run.health);}
                run.expire_windows();
                run.feed(run.now(), Input::Tick);
                run.sink.refresh(&run.engine, run.now(), &run.health);
            }
        }
    }
}
