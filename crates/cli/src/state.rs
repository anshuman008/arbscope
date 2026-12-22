//! The live state as one JSON file, rewritten about once a second.
//!
//! This is what a display other than this terminal reads: a web page served as static files
//! beside it needs nothing else. The file is replaced whole, by rename, so a reader never
//! sees half of one. Nothing here feeds back into pricing.
//!
//! The disk is written from a thread of its own. The loop that prices books only builds the
//! document, so a slow disk delays the file and not the pricing.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use arbscope_core::settlement::Coupling;
use arbscope_core::sizing::{LegFill, LegId};
use arbscope_engine::engine::{Engine, Event, TrackId};
use arbscope_engine::matcher::{Flag, Pair};
use arbscope_engine::store::{ListingKey, Millis};
use arbscope_engine::watch::{Health, Sink, Status};
use arbscope_venues::{Listing, VenueId};
use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::Serialize;

/// Bumped whenever a field changes meaning or goes away.
const SCHEMA: u32 = 1;
/// The file is not rewritten more often than this.
const WRITE_EVERY_MS: Millis = 900;
const CLOSED_KEPT: usize = 200;
const NEAREST_KEPT: usize = 40;
/// Ask levels shown per leg.
const ASKS_KEPT: usize = 8;
/// One point of history per this long, and how many are kept (a day's worth).
const POINT_EVERY_MS: Millis = 60_000;
const POINTS_KEPT: usize = 1_440;
/// Lifetimes and returns kept per venue for the medians.
const SAMPLES_KEPT: usize = 5_000;

#[derive(Serialize)]
struct LegView {
    venue: VenueId,
    market: String,
    outcome: String,
    url: Option<String>,
    collateral: String,
    /// The worst price paid.
    limit_price: Decimal,
    shares: Decimal,
    spend: Decimal,
    fee: Decimal,
    fee_floor_applied: bool,
    levels: usize,
    /// `live` (kept current by a stream), `resyncing`, `polled` or `missing`.
    book: &'static str,
    /// How long ago the book was read, for a polled one.
    book_age_ms: Option<Millis>,
    /// Best asks of the outcome bought, as `[price, size]`.
    asks: Vec<[Decimal; 2]>,
    volume_24h: Option<Decimal>,
}

#[derive(Serialize)]
struct GapView {
    id: String,
    title: String,
    venue: VenueId,
    coupling: Coupling,
    flags: Vec<Flag>,
    /// Both order terms and both books were read again and it was still there.
    confirmed: bool,
    opened_at: Timestamp,
    open_ms: Millis,
    sets: Decimal,
    capital: Decimal,
    profit: Decimal,
    roi_pct: Decimal,
    fixed: Decimal,
    depth_limited_by: Option<LegId>,
    legs: [LegView; 2],
}

#[derive(Clone, Serialize)]
struct ClosedView {
    closed_at: Timestamp,
    title: String,
    venue: VenueId,
    flags: Vec<Flag>,
    confirmed: bool,
    open_ms: Millis,
    capital: Decimal,
    profit: Decimal,
    roi_pct: Decimal,
    reason: String,
}

#[derive(Serialize)]
struct NearView {
    title: String,
    venue: VenueId,
    flags: Vec<Flag>,
    /// `1 −` the cost of one set at the top of both books, fees included, in percent.
    /// Negative: not a gap.
    edge_pct: Decimal,
    urls: [Option<String>; 2],
}

/// What one venue's pairs have done since the run started.
#[derive(Default)]
struct Tally {
    opened: u64,
    confirmed: u64,
    closed: u64,
    lifetimes: VecDeque<Millis>,
    returns: VecDeque<Decimal>,
}

#[derive(Serialize)]
struct VenueView {
    venue: VenueId,
    name: &'static str,
    short: &'static str,
    /// Whether the venue's book is a firm offer or an indicative quote.
    firm_quotes: bool,
    pairs: usize,
    open: usize,
    open_confirmed: usize,
    opened: u64,
    confirmed: u64,
    closed: u64,
    median_open_ms: Option<Millis>,
    p90_open_ms: Option<Millis>,
    /// Median return at close, in percent.
    median_roi_pct: Option<Decimal>,
}

#[derive(Clone, Serialize)]
struct Point {
    at: Timestamp,
    open: usize,
    confirmed: usize,
    /// Opened and closed since the previous point.
    opened: u64,
    closed: u64,
    by_venue: BTreeMap<VenueId, usize>,
}

#[derive(Serialize)]
struct Settings {
    min_profit: Decimal,
    max_capital: Option<Decimal>,
    max_age_ms: Millis,
    max_skew_ms: Millis,
}

#[derive(Serialize)]
struct Document<'a> {
    schema: u32,
    arbscope: &'static str,
    generated_at: Timestamp,
    started_at: Timestamp,
    uptime_ms: Millis,
    settings: Settings,
    pairs: usize,
    open: usize,
    open_confirmed: usize,
    venues: Vec<VenueView>,
    gaps: Vec<GapView>,
    nearest: Vec<NearView>,
    closed: &'a VecDeque<ClosedView>,
    history: &'a VecDeque<Point>,
    health: &'a Health,
}

#[derive(Default)]
struct Pending {
    document: Option<Vec<u8>>,
    closed: bool,
    failed: bool,
}

#[derive(Default)]
struct Mailbox {
    pending: Mutex<Pending>,
    ready: Condvar,
}

/// One background write at a time, with one replaceable pending snapshot.
struct Writer {
    mailbox: Arc<Mailbox>,
    thread: Option<JoinHandle<()>>,
}

impl Writer {
    fn start(path: PathBuf) -> std::io::Result<Self> {
        Self::start_with(path, replace)
    }

    fn start_with(
        path: PathBuf,
        write_file: impl Fn(&Path, &[u8]) -> std::io::Result<()> + Send + 'static,
    ) -> std::io::Result<Self> {
        let mailbox = Arc::new(Mailbox::default());
        let worker = Arc::clone(&mailbox);
        let thread = std::thread::Builder::new()
            .name("state-file".into())
            .spawn(move || {
                loop {
                    let document = {
                        let pending = worker.pending.lock().unwrap();
                        let mut pending = worker
                            .ready
                            .wait_while(pending, |p| p.document.is_none() && !p.closed)
                            .unwrap();
                        let Some(document) = pending.document.take() else {
                            return;
                        };
                        document
                    };
                    if let Err(e) = write_file(&path, &document) {
                        let discarded = {
                            let mut pending = worker.pending.lock().unwrap();
                            pending.failed = true;
                            pending.document.take()
                        };
                        drop(discarded);
                        tracing::error!(
                            "state file {} could not be written, publishing stopped: {e}",
                            path.display()
                        );
                        return;
                    }
                }
            })?;
        Ok(Self {
            mailbox,
            thread: Some(thread),
        })
    }

    /// Replaces the pending snapshot. Returns false when the writer has failed.
    fn write(&self, document: Vec<u8>) -> bool {
        let replaced = {
            let mut pending = self.mailbox.pending.lock().unwrap();
            if pending.failed {
                return false;
            }
            pending.document.replace(document)
        };
        self.mailbox.ready.notify_one();
        drop(replaced);
        true
    }
}

impl Drop for Writer {
    /// On graceful shutdown, let the in-flight write and latest pending write finish.
    fn drop(&mut self) {
        self.mailbox.pending.lock().unwrap().closed = true;
        self.mailbox.ready.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Passes everything on to another sink and keeps the state file current.
pub struct Published<S> {
    inner: S,
    path: Option<PathBuf>,
    writer: Option<Writer>,
    started_at: Timestamp,
    written_at: Option<Millis>,
    closed: VecDeque<ClosedView>,
    tallies: BTreeMap<VenueId, Tally>,
    history: VecDeque<Point>,
    point_due: Millis,
    opened_since: u64,
    closed_since: u64,
}

impl<S> Published<S> {
    /// `path: None` publishes nothing.
    pub fn new(inner: S, path: Option<PathBuf>) -> Self {
        Self {
            inner,
            path,
            writer: None,
            started_at: Timestamp::now(),
            written_at: None,
            closed: VecDeque::new(),
            tallies: BTreeMap::new(),
            history: VecDeque::new(),
            point_due: 0,
            opened_since: 0,
            closed_since: 0,
        }
    }
}

impl<S> Published<S> {
    pub fn inner(&self) -> &S {
        &self.inner
    }
}

fn flags(pair: &Pair) -> Vec<Flag> {
    pair.flags.clone()
}

/// A venue's link, kept only if it is one a browser should follow.
fn link(listing: &Listing) -> Option<String> {
    listing
        .url
        .as_ref()
        .filter(|url| url.starts_with("https://"))
        .cloned()
}

fn percent(ratio: Decimal) -> Decimal {
    (ratio * Decimal::ONE_HUNDRED).round_dp(4)
}

fn roi_pct(profit: Decimal, capital: Decimal) -> Decimal {
    if capital.is_zero() {
        Decimal::ZERO
    } else {
        percent(profit / capital)
    }
}

fn leg(engine: &Engine, listing: &Listing, outcome: usize, fill: &LegFill, at: Millis) -> LegView {
    let live = engine.book(&ListingKey::new(listing.venue, &listing.id));
    let (book, book_age_ms) = match live {
        None => ("missing", None),
        Some(live) if live.doubted() => ("resyncing", None),
        Some(live) if live.streamed => ("live", None),
        Some(live) => ("polled", Some(at.saturating_sub(live.observed_at))),
    };
    let asks = live
        .map(|live| {
            live.book.asks[outcome]
                .levels()
                .iter()
                .take(ASKS_KEPT)
                .map(|level| [level.price.normalize(), level.size.round_dp(2)])
                .collect()
        })
        .unwrap_or_default();
    LegView {
        venue: listing.venue,
        market: listing.id.clone(),
        outcome: listing.outcomes[outcome].clone(),
        url: link(listing),
        collateral: String::new(),
        limit_price: fill.limit_price.normalize(),
        shares: fill.gross_shares.round_dp(4),
        spend: fill.spend.round_dp(4),
        fee: fill.fee.round_dp(4),
        fee_floor_applied: fill.fee_floor_applied,
        levels: fill.levels,
        book,
        book_age_ms,
        asks,
        volume_24h: listing.volume_24h.map(|v| v.round_dp(2)),
    }
}

fn gap(engine: &Engine, id: &TrackId, at: Millis, now: Timestamp) -> Option<GapView> {
    let track = engine.tracks().get(id)?;
    let pair = engine.pair_of(id)?;
    let sizing = &track.sizing;
    let open_ms = at.saturating_sub(track.opened_at);
    let mut legs = [
        leg(engine, &pair.a, id.buy_a, &sizing.leg_a, at),
        leg(engine, &pair.b, id.buy_b, &sizing.leg_b, at),
    ];
    legs[0].collateral.clone_from(&pair.terms_a.collateral);
    legs[1].collateral.clone_from(&pair.terms_b.collateral);
    Some(GapView {
        id: format!("{}:{}:{}:{}", id.venue_b.slug(), id.b, id.a, id.buy_a),
        title: pair.a.title.clone(),
        venue: pair.b.venue,
        coupling: pair.coupling,
        flags: flags(pair),
        confirmed: track.revalidated,
        opened_at: now
            .checked_sub(std::time::Duration::from_millis(open_ms))
            .unwrap_or(now),
        open_ms,
        sets: sizing.sets.round_dp(4),
        capital: sizing.capital.round_dp(4),
        profit: sizing.profit.round_dp(4),
        roi_pct: percent(sizing.roi()),
        fixed: sizing.fixed.round_dp(4),
        depth_limited_by: sizing.depth_limited_by,
        legs,
    })
}

/// The value below which `share` of the samples fall. `None` without samples.
fn quantile<T: Copy + Ord>(samples: &VecDeque<T>, share: f64) -> Option<T> {
    let mut sorted: Vec<T> = samples.iter().copied().collect();
    sorted.sort_unstable();
    let last = sorted.len().checked_sub(1)?;
    // Truncation is the intent: the index of the sample at or below the share.
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    let index = ((last as f64) * share) as usize;
    sorted.get(index.min(last)).copied()
}

fn keep<T>(samples: &mut VecDeque<T>, sample: T) {
    samples.push_back(sample);
    if samples.len() > SAMPLES_KEPT {
        samples.pop_front();
    }
}

impl<S> Published<S> {
    fn venues(&self, engine: &Engine) -> Vec<VenueView> {
        let mut pairs: BTreeMap<VenueId, usize> = BTreeMap::new();
        for pair in engine.pairs() {
            *pairs.entry(pair.b.venue).or_default() += 1;
        }
        let mut open: BTreeMap<VenueId, (usize, usize)> = BTreeMap::new();
        for (id, track) in engine.tracks() {
            let entry = open.entry(id.venue_b).or_default();
            entry.0 += 1;
            entry.1 += usize::from(track.revalidated);
        }
        let empty = Tally::default();
        let mut venues: Vec<VenueId> = pairs.keys().chain(self.tallies.keys()).copied().collect();
        venues.sort();
        venues.dedup();
        venues
            .into_iter()
            .map(|venue| {
                let tally = self.tallies.get(&venue).unwrap_or(&empty);
                let (open, open_confirmed) = open.get(&venue).copied().unwrap_or_default();
                VenueView {
                    venue,
                    name: venue.name(),
                    short: venue.short(),
                    firm_quotes: venue.firm_quotes(),
                    pairs: pairs.get(&venue).copied().unwrap_or_default(),
                    open,
                    open_confirmed,
                    opened: tally.opened,
                    confirmed: tally.confirmed,
                    closed: tally.closed,
                    median_open_ms: quantile(&tally.lifetimes, 0.5),
                    p90_open_ms: quantile(&tally.lifetimes, 0.9),
                    median_roi_pct: quantile(&tally.returns, 0.5),
                }
            })
            .collect()
    }

    fn point(&mut self, engine: &Engine, now: Timestamp) {
        let mut by_venue: BTreeMap<VenueId, usize> = BTreeMap::new();
        for id in engine.tracks().keys() {
            *by_venue.entry(id.venue_b).or_default() += 1;
        }
        self.history.push_back(Point {
            at: now,
            open: engine.tracks().len(),
            confirmed: engine.tracks().values().filter(|t| t.revalidated).count(),
            opened: std::mem::take(&mut self.opened_since),
            closed: std::mem::take(&mut self.closed_since),
            by_venue,
        });
        if self.history.len() > POINTS_KEPT {
            self.history.pop_front();
        }
    }

    fn write(&mut self, engine: &Engine, at: Millis, health: &Health, now: Timestamp) {
        let Some(path) = self.path.clone() else {
            return;
        };
        if self.writer.is_none() {
            match Writer::start(path.clone()) {
                Ok(writer) => self.writer = Some(writer),
                Err(e) => {
                    tracing::error!(
                        "state file {} has no writer, publishing stopped: {e}",
                        path.display()
                    );
                    self.path = None;
                    return;
                }
            }
        }
        let gaps: Vec<GapView> = engine
            .tracks()
            .keys()
            .filter_map(|id| gap(engine, id, at, now))
            .collect();
        let nearest = engine
            .nearest(NEAREST_KEPT)
            .into_iter()
            .map(|(pair, edge)| NearView {
                title: pair.a.title.clone(),
                venue: pair.b.venue,
                flags: flags(pair),
                edge_pct: percent(edge),
                urls: [link(&pair.a), link(&pair.b)],
            })
            .collect();
        let config = engine.config();
        let document = Document {
            schema: SCHEMA,
            arbscope: env!("CARGO_PKG_VERSION"),
            generated_at: now,
            started_at: self.started_at,
            uptime_ms: at,
            settings: Settings {
                min_profit: config.min_profit,
                max_capital: config.max_capital,
                max_age_ms: config.max_age_ms,
                max_skew_ms: config.max_skew_ms,
            },
            pairs: engine.pairs().len(),
            open: gaps.len(),
            open_confirmed: gaps.iter().filter(|gap| gap.confirmed).count(),
            venues: self.venues(engine),
            gaps,
            nearest,
            closed: &self.closed,
            history: &self.history,
            health,
        };
        let written = match serde_json::to_vec(&document) {
            Ok(bytes) => self.writer.as_ref().is_some_and(|w| w.write(bytes)),
            Err(e) => {
                tracing::error!(
                    "state file {} could not be built, publishing stopped: {e}",
                    path.display()
                );
                false
            }
        };
        if !written {
            self.path = None;
            self.writer = None;
        }
    }
}

/// Writes `document` beside `path` and renames it into place.
fn replace(path: &Path, document: &[u8]) -> std::io::Result<()> {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    let scratch = path.with_file_name(name);
    std::fs::write(&scratch, document)?;
    std::fs::rename(&scratch, path)
}

impl<S: Sink> Sink for Published<S> {
    fn events(&mut self, engine: &Engine, at: Millis, events: &[Event]) {
        if self.path.is_some() {
            for event in events {
                match event {
                    Event::Opened { track, .. } => {
                        self.tallies.entry(track.venue_b).or_default().opened += 1;
                        self.opened_since += 1;
                    }
                    Event::Revalidated { track, .. } => {
                        self.tallies.entry(track.venue_b).or_default().confirmed += 1;
                    }
                    Event::Changed { .. } => {}
                    Event::Closed {
                        track,
                        reason,
                        open_for_ms,
                        revalidated,
                        last,
                    } => {
                        let roi = roi_pct(last.profit, last.capital);
                        let tally = self.tallies.entry(track.venue_b).or_default();
                        tally.closed += 1;
                        keep(&mut tally.lifetimes, *open_for_ms);
                        keep(&mut tally.returns, roi);
                        self.closed_since += 1;
                        let pair = engine.pair_of(track);
                        self.closed.push_front(ClosedView {
                            closed_at: Timestamp::now(),
                            title: match pair {
                                Some(pair) => pair.a.title.clone(),
                                None => format!("{} market {}", track.venue_b.name(), track.b),
                            },
                            venue: track.venue_b,
                            flags: pair.map(flags).unwrap_or_default(),
                            confirmed: *revalidated,
                            open_ms: *open_for_ms,
                            capital: last.capital.round_dp(4),
                            profit: last.profit.round_dp(4),
                            roi_pct: roi,
                            reason: reason.clone(),
                        });
                        self.closed.truncate(CLOSED_KEPT);
                    }
                }
            }
        }
        self.inner.events(engine, at, events);
    }

    fn status(&mut self, status: Status) {
        self.inner.status(status);
    }

    fn refresh(&mut self, engine: &Engine, at: Millis, health: &Health) {
        if self.path.is_some() {
            let now = Timestamp::now();
            if at >= self.point_due {
                self.point_due = at + POINT_EVERY_MS;
                self.point(engine, now);
            }
            if self
                .written_at
                .is_none_or(|last| at >= last + WRITE_EVERY_MS)
            {
                self.written_at = Some(at);
                self.write(engine, at, health, now);
            }
        }
        self.inner.refresh(engine, at, health);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quantile_is_a_sample_at_or_below_the_share() {
        let samples: VecDeque<u64> = [5, 1, 4, 2, 3].into_iter().collect();
        assert_eq!(quantile(&samples, 0.5), Some(3));
        assert_eq!(quantile(&samples, 0.9), Some(4));
        assert_eq!(quantile(&samples, 1.0), Some(5));
        assert_eq!(quantile(&VecDeque::<u64>::new(), 0.5), None);
    }

    #[test]
    fn the_file_is_replaced_whole() {
        let dir = std::env::temp_dir().join(format!("arbscope-state-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        replace(&path, br#"{"n":1}"#).unwrap();
        replace(&path, br#"{"n":2}"#).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), r#"{"n":2}"#);
        assert!(!dir.join("state.json.tmp").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_writer_finishes_what_it_was_given_before_it_stops() {
        let dir = std::env::temp_dir().join(format!("arbscope-writer-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        let writer = Writer::start(path.clone()).unwrap();
        assert!(writer.write(br#"{"n":1}"#.to_vec()));
        drop(writer);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), r#"{"n":1}"#);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_busy_writer_drains_only_the_latest_pending_snapshot() {
        let dir = std::env::temp_dir().join(format!("arbscope-busy-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        let (started, writing) = std::sync::mpsc::channel();
        let (resume, resume_write) = std::sync::mpsc::channel();
        let (written, writes) = std::sync::mpsc::channel();
        let writer = Writer::start_with(path.clone(), move |path, document| {
            if document == b"1" {
                started.send(()).unwrap();
                resume_write.recv().unwrap();
            }
            replace(path, document)?;
            written.send(document.to_vec()).unwrap();
            Ok(())
        })
        .unwrap();

        let first = writer.write(b"1".to_vec());
        let busy = writing
            .recv_timeout(std::time::Duration::from_secs(2))
            .is_ok();
        let second = writer.write(b"2".to_vec());
        let third = writer.write(b"3".to_vec());
        let _ = resume.send(());
        drop(writer);

        assert!(first && busy && second && third);
        assert_eq!(writes.into_iter().collect::<Vec<_>>(), [b"1", b"3"]);
        assert_eq!(std::fs::read(&path).unwrap(), b"3");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_writer_that_cannot_write_says_so() {
        let dir = std::env::temp_dir().join(format!("arbscope-nowhere-{}", std::process::id()));
        let writer = Writer::start(dir.join("missing").join("state.json")).unwrap();
        // The first document is always accepted; the failure shows once it has been tried.
        assert!(writer.write(b"{}".to_vec()));
        let failed = (0..200).any(|_| {
            std::thread::sleep(std::time::Duration::from_millis(5));
            !writer.write(b"{}".to_vec())
        });
        assert!(failed);
    }
}
