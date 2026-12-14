//! What a venue's live stream reports, and the handle that steers it.

use std::collections::BTreeSet;
use std::time::Duration;

use jiff::Timestamp;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

/// Reconnect waits double from one second up to this.
pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// `Alive` is reported at most this often.
const ALIVE_EVERY: Duration = Duration::from_secs(2);

/// `B` is the venue's unit of book: one token's asks on Polymarket, a whole market's on
/// Predict.fun. `key` is the matching identifier (token id, market id).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamEvent<B> {
    /// Connected and subscribed. Books follow.
    Up,
    /// The connection ended. Every book it delivered is void.
    Down { reason: String },
    /// Frames are arriving: the books delivered so far are current.
    Alive,
    Book {
        key: String,
        book: B,
        venue_time: Option<Timestamp>,
        received: Timestamp,
    },
    /// This one book can no longer be vouched for (a gap, a failed subscription).
    Lost { key: String, reason: String },
}

/// Steers a running stream. Dropping it stops the stream.
pub struct StreamHandle {
    wanted: watch::Sender<BTreeSet<String>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

/// Dropping the handle stops the stream wherever it is: connecting, writing or backing off.
impl Drop for StreamHandle {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl StreamHandle {
    pub(crate) fn new() -> (Self, watch::Receiver<BTreeSet<String>>) {
        let (wanted, rx) = watch::channel(BTreeSet::new());
        (Self { wanted, task: None }, rx)
    }

    /// Runs the stream's task for as long as the handle lives.
    pub(crate) fn run(mut self, stream: impl Future<Output = ()> + Send + 'static) -> Self {
        self.task = Some(tokio::spawn(stream));
        self
    }

    /// Replaces the set of keys to follow. The stream subscribes and unsubscribes the
    /// difference.
    pub fn follow(&self, keys: impl IntoIterator<Item = String>) {
        let next: BTreeSet<String> = keys.into_iter().collect();
        self.wanted.send_if_modified(|current| {
            let changed = *current != next;
            if changed {
                *current = next;
            }
            changed
        });
    }
}

/// Sends events to the consumer and rations `Alive`.
pub(crate) struct Outbox<B> {
    tx: mpsc::Sender<StreamEvent<B>>,
    last_alive: Option<Instant>,
}

/// The consumer is gone: the stream should stop.
pub(crate) struct Closed;

impl<B> Outbox<B> {
    pub(crate) fn new(tx: mpsc::Sender<StreamEvent<B>>) -> Self {
        Self {
            tx,
            last_alive: None,
        }
    }

    pub(crate) async fn send(&mut self, event: StreamEvent<B>) -> Result<(), Closed> {
        self.tx.send(event).await.map_err(|_| Closed)
    }

    /// Call on every frame received.
    pub(crate) async fn alive(&mut self) -> Result<(), Closed> {
        let now = Instant::now();
        if self
            .last_alive
            .is_none_or(|at| now.duration_since(at) >= ALIVE_EVERY)
        {
            self.last_alive = Some(now);
            self.send(StreamEvent::Alive).await?;
        }
        Ok(())
    }
}

/// How a session ended.
pub(crate) enum End {
    /// The handle or the consumer was dropped.
    Stop,
    /// The server asked for a reconnect; do it at once.
    Reconnect,
    Failed(String),
}

/// Runs sessions until told to stop, reporting `Down` between them and backing off after
/// failures. `session` is one connection's whole life.
pub(crate) async fn supervise<B, F>(
    name: &'static str,
    mut wanted: watch::Receiver<BTreeSet<String>>,
    mut out: Outbox<B>,
    mut session: impl FnMut(watch::Receiver<BTreeSet<String>>, Outbox<B>) -> F,
) where
    F: Future<Output = (End, Outbox<B>)>,
{
    let mut backoff = Duration::from_secs(1);
    loop {
        // Nothing to follow: stay disconnected.
        while wanted.borrow().is_empty() {
            if wanted.changed().await.is_err() {
                return;
            }
        }
        let started = Instant::now();
        let (end, returned) = session(wanted.clone(), out).await;
        out = returned;
        let (reason, immediate) = match end {
            End::Stop => return,
            End::Reconnect => ("server asked to reconnect".to_string(), true),
            End::Failed(reason) => (reason, false),
        };
        tracing::warn!("{name} stream: {reason}");
        if out.send(StreamEvent::Down { reason }).await.is_err() {
            return;
        }
        if immediate {
            backoff = Duration::from_secs(1);
            continue;
        }
        tokio::time::sleep(backoff).await;
        backoff = if started.elapsed() > Duration::from_secs(60) {
            Duration::from_secs(1)
        } else {
            (backoff * 2).min(MAX_BACKOFF)
        };
    }
}
