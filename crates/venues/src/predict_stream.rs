//! Predict.fun's market WebSocket: the whole book of each followed market, after every change.
//!
//! Each message replaces the local copy, so there is nothing to sequence; an older book (by
//! the venue's update time) never replaces a newer one. The server sends a heartbeat that must
//! be echoed and a `system` notice before it shuts down. The connection must negotiate
//! permessage-deflate. Subscriptions do not survive a reconnect.

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use arbscope_core::model::Ladder;
use futures_util::{SinkExt, StreamExt};
use jiff::Timestamp;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::predict::RawBook;
use crate::stream::{Closed, End, Outbox, StreamEvent, StreamHandle, supervise};

pub const WS_URL: &str = "wss://ws.predict.fun/ws";
/// The server heartbeats every 15 s; this long without a frame means the connection is dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(40);
/// A subscribe request must be answered within this long.
const ACK_LIMIT: Duration = Duration::from_secs(30);
const TOPIC: &str = "predictOrderbook";

/// Starts the stream. Events for followed market ids arrive on `events`; each `Book` is both
/// outcomes' asks, indexed like the listing's outcomes.
pub fn spawn(
    url: &str,
    api_key: &str,
    events: mpsc::Sender<StreamEvent<[Ladder; 2]>>,
) -> StreamHandle {
    let (handle, wanted) = StreamHandle::new();
    let (url, key) = (url.to_string(), api_key.trim().to_string());
    handle.run(async move {
        supervise("Predict.fun", wanted, Outbox::new(events), |wanted, out| {
            let (url, key) = (url.clone(), key.clone());
            async move {
                let mut out = out;
                // The key goes to the venue's own stream, or to a stand-in on this machine.
                if !crate::http::may_receive_key(&url, WS_URL) {
                    let why = format!("refusing to send the Predict.fun API key to {url}");
                    return (End::Failed(why), out);
                }
                crate::http::keep_secret(&key);
                let end = match session(&url, &key, wanted, &mut out).await {
                    Ok(end) => end,
                    Err(Stop::Closed) => End::Stop,
                    Err(Stop::Failed(reason)) => End::Failed(reason),
                };
                (end, out)
            }
        })
        .await;
    })
}

#[derive(Debug, PartialEq)]
enum Incoming {
    /// Echo `data` back.
    Heartbeat(Value),
    /// The server is about to drop the connection.
    Reconnect,
    Response {
        request_id: i64,
        success: bool,
        error: Option<String>,
    },
    Book {
        market: String,
        data: Value,
    },
    Other,
}

fn parse(text: &str) -> Option<Incoming> {
    let v: Value = serde_json::from_str(text).ok()?;
    Some(match v.get("type").and_then(Value::as_str) {
        Some("R") => Incoming::Response {
            request_id: v.get("requestId").and_then(Value::as_i64).unwrap_or(-1),
            success: v.get("success").and_then(Value::as_bool).unwrap_or(false),
            error: v
                .pointer("/error/code")
                .and_then(Value::as_str)
                .map(str::to_string),
        },
        Some("M") => {
            let topic = v.get("topic").and_then(Value::as_str).unwrap_or_default();
            let data = v.get("data").cloned().unwrap_or(Value::Null);
            match (topic, topic.split_once('/')) {
                ("heartbeat", _) => Incoming::Heartbeat(data),
                ("system", _) => Incoming::Reconnect,
                (_, Some((TOPIC, market))) if !data.is_null() => Incoming::Book {
                    market: market.to_string(),
                    data,
                },
                _ => Incoming::Other,
            }
        }
        _ => Incoming::Other,
    })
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

fn failed<E: std::fmt::Display>(what: &str) -> impl Fn(E) -> Stop + '_ {
    move |e| Stop::Failed(crate::http::presentable(&format!("{what}: {e}")))
}

fn request(id: i64, method: &str, market: &str) -> yawc::Frame {
    let topic = format!("{TOPIC}/{market}");
    yawc::Frame::text(
        serde_json::json!({ "method": method, "requestId": id, "params": [topic] }).to_string(),
    )
}

async fn session(
    url: &str,
    key: &str,
    mut wanted: watch::Receiver<BTreeSet<String>>,
    out: &mut Outbox<[Ladder; 2]>,
) -> Result<End, Stop> {
    let url = url.parse().map_err(failed("stream address"))?;
    let ws = yawc::WebSocket::connect(url)
        .with_options(
            yawc::Options::default()
                .with_balanced_compression()
                .with_utf8()
                .with_max_payload_read(32 << 20),
        )
        .with_request(yawc::HttpRequestBuilder::new().header("x-api-key", key))
        .await
        .map_err(failed("connect"))?;
    let (mut tx, mut rx) = ws.split();
    let mut next_id: i64 = 1;
    // Subscribe requests the server has not answered yet, and when each was made.
    let mut pending: HashMap<i64, (String, Instant)> = HashMap::new();
    // The venue's update time of the last book applied, per market.
    let mut latest: HashMap<String, i64> = HashMap::new();
    let mut subscribed = wanted.borrow_and_update().clone();
    for market in &subscribed {
        pending.insert(next_id, (market.clone(), Instant::now()));
        tx.send(request(next_id, "subscribe", market))
            .await
            .map_err(failed("subscribe"))?;
        next_id += 1;
    }
    out.send(StreamEvent::Up).await?;
    let mut last_frame = Instant::now();
    let mut check = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            frame = rx.next() => {
                let Some(frame) = frame else {
                    return Err(Stop::Failed("closed by server".into()));
                };
                let text = match frame.opcode() {
                    yawc::OpCode::Text => frame.as_str().to_string(),
                    yawc::OpCode::Close => return Err(Stop::Failed("closed by server".into())),
                    _ => continue,
                };
                last_frame = Instant::now();
                out.alive().await?;
                match parse(&text) {
                    Some(Incoming::Heartbeat(data)) => {
                        let echo = serde_json::json!({ "method": "heartbeat", "data": data });
                        tx.send(yawc::Frame::text(echo.to_string())).await.map_err(failed("heartbeat"))?;
                    }
                    Some(Incoming::Reconnect) => return Ok(End::Reconnect),
                    Some(Incoming::Response { request_id, success, error }) => {
                        if let Some((market, _)) = pending.remove(&request_id)
                            && !success
                        {
                            let code = error.unwrap_or_else(|| "unknown".into());
                            let code = crate::http::presentable(&code);
                            out.send(StreamEvent::Lost {
                                key: market,
                                reason: format!("subscription refused ({code})"),
                            })
                            .await?;
                        }
                    }
                    Some(Incoming::Book { market, data }) => {
                        if !subscribed.contains(&market) {
                            continue;
                        }
                        let received = Timestamp::now();
                        let book = serde_json::from_value::<RawBook>(data)
                            .ok()
                            .filter(|raw| raw.market_id.to_string() == market);
                        let Some(raw) = book else {
                            out.send(StreamEvent::Lost { key: market, reason: "unreadable book".into() }).await?;
                            continue;
                        };
                        let updated = raw.update_timestamp_ms.unwrap_or_default();
                        if latest.get(&market).is_some_and(|seen| updated < *seen) {
                            continue;
                        }
                        latest.insert(market.clone(), updated);
                        let event = match raw.snapshot(received) {
                            Ok(snapshot) => StreamEvent::Book {
                                key: market,
                                book: snapshot.asks,
                                venue_time: snapshot.venue_time,
                                received,
                            },
                            Err(e) => StreamEvent::Lost { key: market, reason: e.to_string() },
                        };
                        out.send(event).await?;
                    }
                    Some(Incoming::Other) | None => {}
                }
            }
            _ = check.tick() => {
                if last_frame.elapsed() > SILENCE_LIMIT {
                    return Err(Stop::Failed(format!("no frames for {}s", last_frame.elapsed().as_secs())));
                }
                // A server that keeps the connection up but stops answering is not serving
                // the subscriptions asked of it.
                if pending.values().any(|(_, at)| at.elapsed() > ACK_LIMIT) {
                    return Err(Stop::Failed("subscriptions not acknowledged".into()));
                }
            }
            changed = wanted.changed() => {
                if changed.is_err() {
                    return Ok(End::Stop);
                }
                let next = wanted.borrow_and_update().clone();
                for market in subscribed.difference(&next) {
                    latest.remove(market);
                    pending.retain(|_, (asked, _)| asked != market);
                    tx.send(request(next_id, "unsubscribe", market)).await.map_err(failed("unsubscribe"))?;
                    next_id += 1;
                }
                for market in next.difference(&subscribed) {
                    pending.insert(next_id, (market.clone(), Instant::now()));
                    tx.send(request(next_id, "subscribe", market)).await.map_err(failed("subscribe"))?;
                    next_id += 1;
                }
                subscribed = next;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_books_and_control_messages() {
        let book = r#"{"type":"M","topic":"predictOrderbook/123","data":{"version":1,"marketId":123,
            "updateTimestampMs":1736696400000,"asks":[[0.62,1500],[0.63,800]],"bids":[[0.61,2000]],
            "settlementsPending":{"asks":[[0.62,310]],"bids":[]}}}"#;
        let Some(Incoming::Book { market, data }) = parse(book) else {
            panic!("expected a book");
        };
        assert_eq!(market, "123");
        let raw: RawBook = serde_json::from_value(data).unwrap();
        let snapshot = raw.snapshot(Timestamp::now()).unwrap();
        // Pending settlements are already off the book and change nothing.
        assert_eq!(snapshot.asks[0].levels().len(), 2);
        assert_eq!(snapshot.asks[1].levels().len(), 1);

        assert_eq!(
            parse(r#"{"type":"M","topic":"heartbeat","data":1736696400000}"#),
            Some(Incoming::Heartbeat(serde_json::json!(1736696400000i64)))
        );
        assert_eq!(
            parse(r#"{"type":"M","topic":"system","data":{"event":"reconnect","graceMs":7431}}"#),
            Some(Incoming::Reconnect)
        );
        assert_eq!(
            parse(
                r#"{"type":"R","requestId":7,"success":false,"error":{"code":"subscription_limit_exceeded"}}"#
            ),
            Some(Incoming::Response {
                request_id: 7,
                success: false,
                error: Some("subscription_limit_exceeded".into())
            })
        );
        assert_eq!(
            parse(r#"{"type":"M","topic":"predictMarketStatus/9","data":{"status":"RESOLVED"}}"#),
            Some(Incoming::Other)
        );
        assert_eq!(parse("not json"), None);
    }
}
