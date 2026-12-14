//! Polymarket's market WebSocket: a live local copy of each followed token's book.
//!
//! The feed sends a full `book` per token on subscribing and `price_change` deltas after.
//! Three things keep the local copy honest:
//!
//! - **Sequencing.** Changes carry an `(epoch, seq)` cursor (the snapshot sent on subscribing
//!   does not; the first sequenced change after it sets the cursor). A gap or a new epoch
//!   drops that token's book and resubscribes it; deltas are ignored until its fresh `book`
//!   arrives. Rules: docs.polymarket.com/nex/market-feed-sequencing.
//! - **Top-of-book check.** Trades consume resting levels without a delta for them. Every
//!   delta carries the venue's best bid and ask after the change: local levels better than
//!   those were traded away and are trimmed, and a book that still disagrees is resubscribed.
//! - **Periodic refresh.** A partial fill can leave a level's size overstated with the top
//!   unchanged, so each token is resubscribed every 30 s for a fresh `book`.
//!
//! A token whose book is dropped is reported `Lost` until the fresh one arrives.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use arbscope_core::model::{Ladder, Level};
use futures_util::{SinkExt, StreamExt};
use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

use crate::de::Num;
use crate::stream::{Closed, End, Outbox, StreamEvent, StreamHandle, supervise};

pub const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const PING_EVERY: Duration = Duration::from_secs(10);
/// Nothing received (not even a PONG) for this long: the connection is dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(30);
const REFRESH_EVERY: Duration = Duration::from_secs(30);
/// Tokens resubscribed per refresh check, so refreshes are spread out.
const REFRESH_BATCH: usize = 8;
const REFRESH_CHECK: Duration = Duration::from_secs(1);
/// Tokens named per subscribe message.
const SUBSCRIBE_CHUNK: usize = 200;
/// A full book must follow a (re)subscription within this long, or the token's book is given
/// up: an old book must not keep being served while its replacement never comes.
const SNAPSHOT_DEADLINE: Duration = Duration::from_secs(5);
/// Most price levels kept per side of one token's book. Prices have at most three decimals,
/// so a real book cannot have more than 999.
const MAX_LEVELS: usize = 2_000;

/// Starts the stream. Events for followed tokens arrive on `events`; each `Book` is one
/// token's asks.
pub fn spawn(url: &str, events: mpsc::Sender<StreamEvent<Ladder>>) -> StreamHandle {
    let (handle, wanted) = StreamHandle::new();
    let url = url.to_string();
    handle.run(async move {
        supervise("Polymarket", wanted, Outbox::new(events), |wanted, out| {
            let url = url.clone();
            async move {
                let mut out = out;
                let end = session(&url, wanted, &mut out).await;
                (end, out)
            }
        })
        .await;
    })
}

#[derive(Debug, Default, Clone, PartialEq)]
struct LocalBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    epoch: String,
    seq: u64,
    venue_time: Option<Timestamp>,
}

impl LocalBook {
    /// Whether the local best bid and ask equal the venue's. Absent values are not checked;
    /// the venue reports an empty side as `0` (bids) or `1` (asks).
    fn matches_top(&self, bid: Option<Decimal>, ask: Option<Decimal>) -> bool {
        let ours_bid = self
            .bids
            .keys()
            .next_back()
            .copied()
            .unwrap_or(Decimal::ZERO);
        let ours_ask = self.asks.keys().next().copied().unwrap_or(Decimal::ONE);
        bid.is_none_or(|b| b == ours_bid) && ask.is_none_or(|a| a == ours_ask)
    }

    /// Drops levels better than the venue's top: they were traded away.
    fn trim_to(&mut self, bid: Option<Decimal>, ask: Option<Decimal>) {
        if let Some(bid) = bid {
            self.bids.retain(|price, _| *price <= bid);
        }
        if let Some(ask) = ask {
            self.asks.retain(|price, _| *price >= ask);
        }
    }

    fn ladder(&self) -> Option<Ladder> {
        let levels = self
            .asks
            .iter()
            .map(|(&price, &size)| Level { price, size })
            .collect();
        Ladder::new(levels).ok()
    }
}

#[derive(Deserialize)]
struct WireLevel {
    price: Num,
    size: Num,
}

#[derive(Deserialize)]
struct BookMsg {
    asset_id: String,
    #[serde(default)]
    bids: Vec<WireLevel>,
    #[serde(default)]
    asks: Vec<WireLevel>,
    #[serde(default)]
    epoch: Option<String>,
    #[serde(default)]
    seq: Option<u64>,
}

#[derive(Deserialize)]
struct PriceChangeMsg {
    #[serde(default)]
    price_changes: Vec<Change>,
}

#[derive(Deserialize)]
struct Change {
    asset_id: String,
    price: Num,
    /// New aggregate size at this price; 0 removes the level.
    size: Num,
    /// `BUY` changes a bid, `SELL` an ask.
    side: String,
    /// The venue's best bid and ask for this token after the change.
    #[serde(default)]
    best_bid: Option<Num>,
    #[serde(default)]
    best_ask: Option<Num>,
    #[serde(default)]
    epoch: Option<String>,
    #[serde(default)]
    seq: Option<u64>,
}

/// What one frame did.
#[derive(Debug, Default, PartialEq)]
struct Applied {
    /// Tokens whose book changed or was confirmed, in order.
    updated: BTreeSet<String>,
    /// Tokens whose book was dropped and must be resubscribed, with the reason.
    lost: BTreeMap<String, &'static str>,
    /// Tokens for which a full book arrived.
    snapshots: BTreeSet<String>,
    /// An update could not be read, so there is no telling which books it changed.
    unreadable: bool,
}

/// Applies one text frame (an event or an array of events) to the local books.
fn apply_text(books: &mut HashMap<String, LocalBook>, text: &str) -> Applied {
    let mut out = Applied::default();
    let Ok(value) = serde_json::from_str::<Value>(text) else {
        tracing::debug!("Polymarket stream: unparsable frame");
        return out;
    };
    let events = match value {
        Value::Array(items) => items,
        other => vec![other],
    };
    for event in events {
        let kind = event.get("event_type").and_then(Value::as_str);
        let venue_time = event
            .get("timestamp")
            .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok()))
            .and_then(|ms| Timestamp::from_millisecond(ms).ok());
        match kind {
            Some("book") => {
                let Ok(msg) = serde_json::from_value::<BookMsg>(event) else {
                    out.unreadable = true;
                    continue;
                };
                out.snapshots.insert(msg.asset_id.clone());
                if let Some(token) = apply_book(books, msg, venue_time) {
                    out.lost.remove(&token);
                    out.updated.insert(token);
                }
            }
            Some("price_change") => {
                let Ok(msg) = serde_json::from_value::<PriceChangeMsg>(event) else {
                    out.unreadable = true;
                    continue;
                };
                // The venue's top after this message, per token (the last entry wins).
                let mut tops: HashMap<String, (Option<Decimal>, Option<Decimal>)> = HashMap::new();
                for change in msg.price_changes {
                    // A duplicate delta must not trim the book or count as news.
                    if let Some(book) = books.get(&change.asset_id)
                        && !book.epoch.is_empty()
                        && change.epoch.as_ref() == Some(&book.epoch)
                        && change.seq.is_some_and(|seq| seq <= book.seq)
                    {
                        continue;
                    }
                    let top = (change.best_bid.map(|n| n.0), change.best_ask.map(|n| n.0));
                    tops.insert(change.asset_id.clone(), top);
                    if let Some(token) = apply_change(books, change) {
                        out.updated.remove(&token);
                        out.lost.insert(token, "sequence gap");
                    }
                }
                for (token, (bid, ask)) in tops {
                    let Some(book) = books.get_mut(&token) else {
                        continue;
                    };
                    book.venue_time = venue_time;
                    if !book.matches_top(bid, ask) {
                        book.trim_to(bid, ask);
                    }
                    if book.matches_top(bid, ask) {
                        out.updated.insert(token);
                    } else {
                        books.remove(&token);
                        out.updated.remove(&token);
                        out.lost
                            .insert(token, "book disagrees with the venue's best prices");
                    }
                }
            }
            _ => {}
        }
    }
    out
}

/// A `book` replaces the local one unless it is older (same epoch, lower seq). Returns the
/// token when it was applied.
fn apply_book(
    books: &mut HashMap<String, LocalBook>,
    msg: BookMsg,
    venue_time: Option<Timestamp>,
) -> Option<String> {
    let epoch = msg.epoch.unwrap_or_default();
    let seq = msg.seq.unwrap_or_default();
    if let Some(current) = books.get(&msg.asset_id)
        && !epoch.is_empty()
        && epoch == current.epoch
        && seq < current.seq
    {
        return None;
    }
    let side = |levels: Vec<WireLevel>| {
        levels
            .into_iter()
            .filter(|l| l.size.0 > Decimal::ZERO)
            .map(|l| (l.price.0, l.size.0))
            .collect::<BTreeMap<_, _>>()
    };
    books.insert(
        msg.asset_id.clone(),
        LocalBook {
            bids: side(msg.bids),
            asks: side(msg.asks),
            epoch,
            seq,
            venue_time,
        },
    );
    Some(msg.asset_id)
}

/// Applies one level change. Returns the token if its sequence broke, in which case its book
/// is dropped so further deltas are ignored until a fresh `book` arrives.
fn apply_change(books: &mut HashMap<String, LocalBook>, change: Change) -> Option<String> {
    let book = books.get_mut(&change.asset_id)?;
    let side = change.side.to_ascii_uppercase();
    // A change that cannot be placed (half a cursor, an unknown side) leaves the book in an
    // unknown state.
    if change.epoch.is_some() != change.seq.is_some() || !matches!(side.as_str(), "BUY" | "SELL") {
        books.remove(&change.asset_id);
        return Some(change.asset_id);
    }
    let epoch = change.epoch.unwrap_or_default();
    let seq = change.seq.unwrap_or_default();
    match (book.epoch.is_empty(), epoch.is_empty()) {
        // Neither is sequenced: apply as it comes.
        (true, true) => {}
        // The book came from the subscribe snapshot, which is unsequenced: the first
        // sequenced change sets the cursor.
        (true, false) => {
            book.epoch = epoch;
            book.seq = seq;
        }
        // A sequenced book must not take unsequenced changes.
        (false, true) => {
            books.remove(&change.asset_id);
            return Some(change.asset_id);
        }
        (false, false) => {
            if epoch != book.epoch || seq > book.seq + 1 {
                books.remove(&change.asset_id);
                return Some(change.asset_id);
            }
            if seq <= book.seq {
                return None;
            }
            book.seq = seq;
        }
    }
    let levels = if side == "BUY" {
        &mut book.bids
    } else {
        &mut book.asks
    };
    if change.size.0.is_zero() {
        levels.remove(&change.price.0);
    } else {
        levels.insert(change.price.0, change.size.0);
    }
    if levels.len() > MAX_LEVELS {
        books.remove(&change.asset_id);
        return Some(change.asset_id);
    }
    None
}

fn operation(op: &str, tokens: &[String]) -> Message {
    Message::text(serde_json::json!({ "operation": op, "assets_ids": tokens }).to_string())
}

async fn session(
    url: &str,
    mut wanted: watch::Receiver<BTreeSet<String>>,
    out: &mut Outbox<Ladder>,
) -> End {
    match run_session(url, &mut wanted, out).await {
        Ok(end) => end,
        Err(Stop::Closed) => End::Stop,
        Err(Stop::Failed(reason)) => End::Failed(reason),
    }
}

enum Stop {
    Closed,
    Failed(String),
}

impl From<Closed> for Stop {
    fn from(_: Closed) -> Self {
        Stop::Closed
    }
}

fn failed(what: &str) -> impl Fn(tokio_tungstenite::tungstenite::Error) -> Stop + '_ {
    move |e| Stop::Failed(crate::http::presentable(&format!("{what}: {e}")))
}

async fn run_session(
    url: &str,
    wanted: &mut watch::Receiver<BTreeSet<String>>,
    out: &mut Outbox<Ladder>,
) -> Result<End, Stop> {
    let (ws, _) = tokio_tungstenite::connect_async(url)
        .await
        .map_err(failed("connect"))?;
    let (mut tx, mut rx) = ws.split();
    let mut subscribed = wanted.borrow_and_update().clone();
    let all: Vec<String> = subscribed.iter().cloned().collect();
    let mut chunks = all.chunks(SUBSCRIBE_CHUNK);
    let first = chunks.next().unwrap_or_default();
    tx.send(Message::text(
        serde_json::json!({ "assets_ids": first, "type": "market" }).to_string(),
    ))
    .await
    .map_err(failed("subscribe"))?;
    for chunk in chunks {
        tx.send(operation("subscribe", chunk))
            .await
            .map_err(failed("subscribe"))?;
    }
    out.send(StreamEvent::Up).await?;

    let mut books: HashMap<String, LocalBook> = HashMap::new();
    // When each token's last full `book` was asked for.
    let mut asked: HashMap<String, Instant> = subscribed
        .iter()
        .map(|t| (t.clone(), Instant::now()))
        .collect();
    // Tokens whose full `book` has been asked for and has not arrived yet.
    let mut awaiting: HashMap<String, Instant> = asked.clone();
    let mut last_frame = Instant::now();
    let mut ping = tokio::time::interval(PING_EVERY);
    let mut refresh = tokio::time::interval(REFRESH_CHECK);
    loop {
        tokio::select! {
            frame = rx.next() => {
                let frame = match frame {
                    Some(Ok(frame)) => frame,
                    Some(Err(e)) => return Err(Stop::Failed(format!("read: {e}"))),
                    None => return Err(Stop::Failed("closed by server".into())),
                };
                last_frame = Instant::now();
                let text = match frame {
                    Message::Text(text) => text,
                    Message::Close(_) => return Err(Stop::Failed("closed by server".into())),
                    _ => continue,
                };
                out.alive().await?;
                if text.as_str() == "PONG" {
                    continue;
                }
                let mut applied = apply_text(&mut books, text.as_str());
                if applied.unreadable {
                    // Start again from fresh books rather than guess what was missed.
                    return Err(Stop::Failed("unreadable update".into()));
                }
                // Nothing is kept for a token that was not asked for.
                books.retain(|token, _| subscribed.contains(token));
                applied.updated.retain(|token| subscribed.contains(token));
                applied.lost.retain(|token, _| subscribed.contains(token));
                for token in &applied.snapshots {
                    awaiting.remove(token);
                }
                let received = Timestamp::now();
                for token in applied.updated {
                    let Some(book) = books.get(&token) else { continue };
                    let event = match book.ladder() {
                        Some(ladder) => StreamEvent::Book {
                            key: token,
                            book: ladder,
                            venue_time: book.venue_time,
                            received,
                        },
                        None => StreamEvent::Lost { key: token, reason: "invalid book".into() },
                    };
                    out.send(event).await?;
                }
                for (token, reason) in applied.lost {
                    out.send(StreamEvent::Lost { key: token.clone(), reason: reason.into() }).await?;
                    let one = [token];
                    for op in ["unsubscribe", "subscribe"] {
                        tx.send(operation(op, &one)).await.map_err(failed("resubscribe"))?;
                    }
                    asked.insert(one[0].clone(), Instant::now());
                    awaiting.insert(one[0].clone(), Instant::now());
                }
            }
            _ = ping.tick() => {
                if last_frame.elapsed() > SILENCE_LIMIT {
                    return Err(Stop::Failed(format!("no frames for {}s", last_frame.elapsed().as_secs())));
                }
                tx.send(Message::text("PING")).await.map_err(failed("ping"))?;
            }
            _ = refresh.tick() => {
                // A book asked for and not delivered in time: whatever is held for the token
                // is given up. The periodic refresh below asks again.
                let overdue: Vec<String> = awaiting
                    .iter()
                    .filter(|(_, at)| at.elapsed() >= SNAPSHOT_DEADLINE)
                    .map(|(token, _)| token.clone())
                    .collect();
                for token in overdue {
                    awaiting.remove(&token);
                    books.remove(&token);
                    let reason = "no book after subscribing".into();
                    out.send(StreamEvent::Lost { key: token, reason }).await?;
                }
                // Oldest first. The current book keeps being served until the fresh one lands
                // or its deadline passes.
                let mut due: Vec<(Instant, String)> = asked
                    .iter()
                    .filter(|(_, at)| at.elapsed() >= REFRESH_EVERY)
                    .map(|(token, at)| (*at, token.clone()))
                    .collect();
                due.sort();
                due.truncate(REFRESH_BATCH);
                if !due.is_empty() {
                    let tokens: Vec<String> = due.into_iter().map(|(_, token)| token).collect();
                    for op in ["unsubscribe", "subscribe"] {
                        tx.send(operation(op, &tokens)).await.map_err(failed("refresh"))?;
                    }
                    for token in tokens {
                        asked.insert(token.clone(), Instant::now());
                        awaiting.insert(token, Instant::now());
                    }
                }
            }
            changed = wanted.changed() => {
                if changed.is_err() {
                    return Ok(End::Stop);
                }
                let next = wanted.borrow_and_update().clone();
                let removed: Vec<String> = subscribed.difference(&next).cloned().collect();
                let added: Vec<String> = next.difference(&subscribed).cloned().collect();
                for token in &removed {
                    books.remove(token);
                    asked.remove(token);
                    awaiting.remove(token);
                }
                for chunk in removed.chunks(SUBSCRIBE_CHUNK) {
                    tx.send(operation("unsubscribe", chunk)).await.map_err(failed("unsubscribe"))?;
                }
                for chunk in added.chunks(SUBSCRIBE_CHUNK) {
                    tx.send(operation("subscribe", chunk)).await.map_err(failed("subscribe"))?;
                }
                for token in added {
                    asked.insert(token.clone(), Instant::now());
                    awaiting.insert(token, Instant::now());
                }
                subscribed = next;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn asks(books: &HashMap<String, LocalBook>, token: &str) -> Vec<(Decimal, Decimal)> {
        books[token].asks.iter().map(|(p, s)| (*p, *s)).collect()
    }

    const SNAPSHOT: &str = r#"[
        {"event_type":"book","asset_id":"Y","market":"0x1","bids":[{"price":"0.47","size":"1250"}],
         "asks":[{"price":"0.53","size":"400"},{"price":"0.51","size":"220"}],"hash":"h","timestamp":"1"},
        {"event_type":"book","asset_id":"N","market":"0x1","bids":[{"price":"0.49","size":"220"}],
         "asks":[{"price":"0.53","size":"1250"}],"hash":"h","timestamp":"1"}]"#;

    fn book(token: &str, epoch: &str, seq: u64, ask: &str) -> String {
        format!(
            r#"{{"event_type":"book","asset_id":"{token}","bids":[],"asks":[{{"price":"{ask}","size":"5"}}],"epoch":"{epoch}","seq":{seq}}}"#
        )
    }

    fn change(token: &str, epoch: &str, seq: u64, price: &str) -> String {
        format!(
            r#"{{"event_type":"price_change","price_changes":[{{"asset_id":"{token}","price":"{price}","size":"7","side":"SELL","epoch":"{epoch}","seq":{seq}}}]}}"#
        )
    }

    #[test]
    fn snapshot_then_deltas() {
        let mut books = HashMap::new();
        let applied = apply_text(&mut books, SNAPSHOT);
        assert_eq!(applied.updated.len(), 2);
        assert_eq!(
            asks(&books, "Y"),
            [(dec!(0.51), dec!(220)), (dec!(0.53), dec!(400))]
        );
        let delta = r#"{"event_type":"price_change","market":"0x1","timestamp":"2","price_changes":[
            {"asset_id":"Y","price":"0.51","size":"0","side":"SELL","best_bid":"0.47","best_ask":"0.53"},
            {"asset_id":"Y","price":"0.50","size":"10","side":"SELL","best_bid":"0.47","best_ask":"0.50"},
            {"asset_id":"N","price":"0.49","size":"300","side":"BUY"},
            {"asset_id":"OTHER","price":"0.1","size":"1","side":"BUY"}]}"#;
        let applied = apply_text(&mut books, delta);
        assert!(applied.lost.is_empty());
        assert_eq!(applied.updated.iter().collect::<Vec<_>>(), ["N", "Y"]);
        assert_eq!(
            asks(&books, "Y"),
            [(dec!(0.50), dec!(10)), (dec!(0.53), dec!(400))]
        );
        assert_eq!(books["N"].bids[&dec!(0.49)], dec!(300));
        // Deltas for tokens without a book are dropped.
        assert!(!books.contains_key("OTHER"));
        assert_eq!(
            books["Y"].ladder().unwrap().best().unwrap().price,
            dec!(0.50)
        );
    }

    #[test]
    fn an_update_that_cannot_be_placed_is_never_guessed_at() {
        let mut books = HashMap::new();
        let first = apply_text(&mut books, &book("A", "e1", 5, "0.60"));
        assert!(first.snapshots.contains("A") && !first.unreadable);
        // An unknown side drops the book rather than being taken for an ask.
        let odd = change("A", "e1", 6, "0.59").replace("SELL", "HOLD");
        assert_eq!(apply_text(&mut books, &odd).lost.len(), 1);
        assert!(!books.contains_key("A"));
        // So does a cursor with an epoch and no sequence number.
        apply_text(&mut books, &book("A", "e1", 5, "0.60"));
        let half = change("A", "e1", 6, "0.59").replace(r#","seq":6"#, "");
        assert_eq!(apply_text(&mut books, &half).lost.len(), 1);
        // An update that does not decode at all says nothing about which books it touched.
        apply_text(&mut books, &book("A", "e1", 5, "0.60"));
        let broken = change("A", "e1", 6, "0.59").replace(r#""size":"7""#, r#""size":"many""#);
        assert!(apply_text(&mut books, &broken).unreadable);
        assert!(apply_text(&mut books, r#"{"event_type":"book","bids":[]}"#).unreadable);
        // Other event types are not this module's business.
        assert_eq!(
            apply_text(
                &mut books,
                r#"{"event_type":"last_trade_price","price":"x"}"#
            ),
            Applied::default()
        );
    }

    #[test]
    fn a_sequence_gap_or_new_epoch_drops_the_book_until_a_fresh_one() {
        let mut books = HashMap::new();
        apply_text(&mut books, &book("A", "e1", 5, "0.60"));
        // In order, then a duplicate, then a gap.
        assert!(
            apply_text(&mut books, &change("A", "e1", 6, "0.59"))
                .lost
                .is_empty()
        );
        let duplicate = apply_text(&mut books, &change("A", "e1", 6, "0.58"));
        assert!(duplicate.updated.is_empty() && duplicate.lost.is_empty());
        assert_eq!(asks(&books, "A").len(), 2);
        let gap = apply_text(&mut books, &change("A", "e1", 8, "0.57"));
        assert_eq!(gap.lost.get("A"), Some(&"sequence gap"));
        assert!(!books.contains_key("A"));
        // Deltas are ignored while there is no book.
        assert_eq!(
            apply_text(&mut books, &change("A", "e1", 9, "0.56")),
            Applied::default()
        );
        // A fresh book restores it; an older one in the same epoch is refused.
        assert!(
            apply_text(&mut books, &book("A", "e1", 9, "0.55"))
                .updated
                .contains("A")
        );
        assert!(
            apply_text(&mut books, &book("A", "e1", 3, "0.99"))
                .updated
                .is_empty()
        );
        assert_eq!(asks(&books, "A"), [(dec!(0.55), dec!(5))]);
        // A new epoch on a delta is a gap too.
        assert_eq!(
            apply_text(&mut books, &change("A", "e2", 1, "0.50"))
                .lost
                .len(),
            1
        );
    }

    #[test]
    fn levels_traded_away_are_trimmed_and_real_drift_drops_the_book() {
        let mut books = HashMap::new();
        apply_text(&mut books, SNAPSHOT);
        // The venue says the best ask is now 0.53: our 0.51 was traded away.
        let trade = r#"{"event_type":"price_change","price_changes":[
            {"asset_id":"Y","price":"0.60","size":"9","side":"SELL","best_bid":"0.47","best_ask":"0.53"}]}"#;
        let applied = apply_text(&mut books, trade);
        assert!(applied.updated.contains("Y") && applied.lost.is_empty());
        assert_eq!(
            asks(&books, "Y"),
            [(dec!(0.53), dec!(400)), (dec!(0.60), dec!(9))]
        );
        // The venue shows a better ask than anything we hold: trimming cannot explain it.
        let drift = r#"{"event_type":"price_change","price_changes":[
            {"asset_id":"Y","price":"0.70","size":"1","side":"SELL","best_bid":"0.47","best_ask":"0.52"}]}"#;
        let applied = apply_text(&mut books, drift);
        assert_eq!(applied.lost.len(), 1);
        assert!(applied.updated.is_empty() && !books.contains_key("Y"));
    }
}
