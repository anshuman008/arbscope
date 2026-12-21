//! Limitless's public market stream: the whole book of each followed market, after every
//! change. No key is sent.
//!
//! The stream is Socket.IO (Engine.IO 4, WebSocket transport only) on the `/markets`
//! namespace. One `subscribe_market_prices` names every market wanted: it replaces the
//! subscription before it, and the server answers with a full book for each market named.
//! There is no unsubscribe. Each `orderbookUpdate` replaces the local copy, so there is
//! nothing to sequence; `version` restarts when the venue's publisher changes (a book read
//! from its database carries 0), so books are ordered by the venue's timestamp first. The
//! server pings and expects a pong. Subscriptions do not survive a reconnect, and the venue
//! drops every connection after 24 hours.

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use arbscope_core::model::Ladder;
use futures_util::{SinkExt, StreamExt};
use jiff::{SignedDuration, Timestamp};
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

use crate::limitless::RawBook;
use crate::stream::{Closed, End, Outbox, StreamEvent, StreamHandle, supervise};

pub const WS_URL: &str = "wss://ws.limitless.exchange";
const PATH: &str = "/socket.io/?EIO=4&transport=websocket";
const NAMESPACE: &str = "/markets";
/// The server must open the session and admit the namespace within this long.
const JOIN_LIMIT: Duration = Duration::from_secs(15);
/// The server's ping interval when it does not state one.
const PING_EVERY: Duration = Duration::from_secs(25);
/// This long past a due ping without a frame means the connection is dead.
const PING_GRACE: Duration = Duration::from_secs(15);
/// A market named in a subscription must get its book within this long. The acknowledgement
/// echoes every name asked for, known or not, so only the book says a market was joined.
const SNAPSHOT_LIMIT: Duration = Duration::from_secs(30);
/// A book this much older than the one held is not a late frame: the venue's clock or
/// publisher changed, and the session starts again from fresh books.
const BACKWARDS_LIMIT: SignedDuration = SignedDuration::from_secs(10);
/// The server refuses frames over a megabyte.
const MAX_SUBSCRIBE: usize = 900_000;

/// Starts the stream. Events for followed market slugs arrive on `events`; each `Book` is
/// both outcomes' asks, indexed like the listing's outcomes.
pub fn spawn(url: &str, events: mpsc::Sender<StreamEvent<[Ladder; 2]>>) -> StreamHandle {
    let (handle, wanted) = StreamHandle::new();
    let url = format!("{}{PATH}", url.trim_end_matches('/'));
    handle.run(async move {
        supervise("Limitless", wanted, Outbox::new(events), |wanted, out| {
            let url = url.clone();
            async move {
                let mut out = out;
                let end = match session(&url, wanted, &mut out).await {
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
    /// The transport is open. Join the namespace.
    Open {
        ping_every: Option<Duration>,
    },
    /// Answer with a pong.
    Ping,
    /// The namespace admitted the connection.
    Joined,
    /// The namespace refused the connection, or the server ended it.
    Ended(String),
    Book {
        market: String,
        orderbook: Value,
        version: i64,
        time: Timestamp,
    },
    /// A book for `market` that cannot be placed in time.
    Unreadable {
        market: String,
    },
    /// The subscription was rejected: nothing is joined.
    Refused(String),
    /// The gateway failed handling a request.
    Exception(String),
    Other,
}

fn message(payload: &Value) -> String {
    let text = payload.get("message").and_then(Value::as_str);
    crate::http::presentable(text.unwrap_or("no reason given"))
}

fn parse(text: &str) -> Incoming {
    let Some(kind) = text.chars().next() else {
        return Incoming::Other;
    };
    let rest = &text[kind.len_utf8()..];
    match kind {
        '0' => Incoming::Open {
            ping_every: serde_json::from_str::<Value>(rest)
                .ok()
                .and_then(|v| v.get("pingInterval").and_then(Value::as_u64))
                .map(Duration::from_millis),
        },
        '1' => Incoming::Ended("closed by server".into()),
        '2' => Incoming::Ping,
        '4' => parse_packet(rest),
        _ => Incoming::Other,
    }
}

/// A Socket.IO packet: a type digit, the namespace and a comma, an optional acknowledgement
/// number, then JSON.
fn parse_packet(text: &str) -> Incoming {
    let Some(kind) = text.chars().next() else {
        return Incoming::Other;
    };
    let rest = &text[kind.len_utf8()..];
    let Some(rest) = rest
        .strip_prefix(NAMESPACE)
        .and_then(|r| r.strip_prefix(','))
    else {
        return Incoming::Other;
    };
    let body = rest.trim_start_matches(|c: char| c.is_ascii_digit());
    let json = || serde_json::from_str::<Value>(body).unwrap_or(Value::Null);
    match kind {
        '0' => Incoming::Joined,
        '1' => Incoming::Ended("closed by server".into()),
        '4' => Incoming::Ended(format!("refused ({})", message(&json()))),
        '2' => {
            let event = json();
            if !event.is_array() {
                return Incoming::Exception("malformed market event".into());
            }
            parse_event(&event)
        }
        _ => Incoming::Other,
    }
}

fn parse_event(event: &Value) -> Incoming {
    let payload = event.get(1).unwrap_or(&Value::Null);
    match event.get(0).and_then(Value::as_str) {
        Some("orderbookUpdate") => {
            let Some(market) = payload.get("marketSlug").and_then(Value::as_str) else {
                return Incoming::Exception("book without market slug".into());
            };
            let market = market.to_string();
            let time = match payload.get("timestamp") {
                Some(Value::String(text)) => text.parse::<Timestamp>().ok(),
                Some(Value::Number(ms)) => ms
                    .as_i64()
                    .and_then(|ms| Timestamp::from_millisecond(ms).ok()),
                _ => None,
            };
            match (payload.get("orderbook"), time) {
                (Some(orderbook), Some(time)) if orderbook.is_object() => Incoming::Book {
                    market,
                    orderbook: orderbook.clone(),
                    version: payload.get("version").and_then(Value::as_i64).unwrap_or(0),
                    time,
                },
                _ => Incoming::Unreadable { market },
            }
        }
        Some("error") => Incoming::Refused(message(payload)),
        Some("exception") => Incoming::Exception(message(payload)),
        _ => Incoming::Other,
    }
}

#[derive(Debug, PartialEq)]
enum Order {
    Apply,
    /// A frame that arrived late: the book held is newer.
    Late,
    /// Too old to be a late frame.
    Backwards,
}

/// Where a book stamped (`time`, `version`) stands against the one `held`.
fn order(held: Option<(Timestamp, i64)>, time: Timestamp, version: i64) -> Order {
    match held {
        None => Order::Apply,
        Some((at, v)) if time > at || (time == at && version >= v) => Order::Apply,
        Some((at, _)) if at.duration_since(time) > BACKWARDS_LIMIT => Order::Backwards,
        Some(_) => Order::Late,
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

/// The one subscription: every market wanted.
fn subscribe(markets: &BTreeSet<String>) -> Result<Message, Stop> {
    let event = serde_json::json!(["subscribe_market_prices", { "marketSlugs": markets }]);
    let frame = format!("42{NAMESPACE},{event}");
    if frame.len() > MAX_SUBSCRIBE {
        return Err(Stop::Failed("too many markets for one subscription".into()));
    }
    Ok(Message::text(frame))
}

async fn session(
    url: &str,
    mut wanted: watch::Receiver<BTreeSet<String>>,
    out: &mut Outbox<[Ladder; 2]>,
) -> Result<End, Stop> {
    let (ws, _) = tokio_tungstenite::connect_async(url)
        .await
        .map_err(failed("connect"))?;
    let (mut tx, mut rx) = ws.split();

    // Open the transport and join the namespace before anything is asked for.
    let deadline = Instant::now() + JOIN_LIMIT;
    let mut ping_every = PING_EVERY;
    loop {
        let frame = match tokio::time::timeout_at(deadline, rx.next()).await {
            Err(_) => return Err(Stop::Failed("the server did not open the stream".into())),
            Ok(None) => return Err(Stop::Failed("closed by server".into())),
            Ok(Some(frame)) => frame.map_err(failed("read"))?,
        };
        let Message::Text(text) = frame else {
            continue;
        };
        match parse(text.as_str()) {
            Incoming::Open { ping_every: stated } => {
                ping_every = stated.unwrap_or(PING_EVERY).min(PING_EVERY * 2);
                tx.send(Message::text(format!("40{NAMESPACE},")))
                    .await
                    .map_err(failed("join"))?;
            }
            Incoming::Ping => tx.send(Message::text("3")).await.map_err(failed("pong"))?,
            Incoming::Joined => break,
            Incoming::Ended(reason) => return Err(Stop::Failed(reason)),
            _ => {}
        }
    }
    let silence_limit = ping_every + PING_GRACE;

    let mut subscribed = wanted.borrow_and_update().clone();
    if subscribed.is_empty() {
        return Ok(End::Stop);
    }
    tx.send(subscribe(&subscribed)?)
        .await
        .map_err(failed("subscribe"))?;
    out.send(StreamEvent::Up).await?;
    // Markets named in the last subscription whose book has not arrived, and since when.
    let mut awaiting: HashMap<String, Instant> = subscribed
        .iter()
        .map(|m| (m.clone(), Instant::now()))
        .collect();
    // The venue's time and version of the last book applied, per market.
    let mut latest: HashMap<String, (Timestamp, i64)> = HashMap::new();
    let mut last_frame = Instant::now();
    let mut check = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            frame = rx.next() => {
                let frame = match frame {
                    Some(Ok(frame)) => frame,
                    Some(Err(e)) => return Err(failed("read")(e)),
                    None => return Err(Stop::Failed("closed by server".into())),
                };
                last_frame = Instant::now();
                let text = match frame {
                    Message::Text(text) => text,
                    Message::Close(_) => return Err(Stop::Failed("closed by server".into())),
                    _ => continue,
                };
                out.alive().await?;
                match parse(text.as_str()) {
                    Incoming::Ping => tx.send(Message::text("3")).await.map_err(failed("pong"))?,
                    Incoming::Ended(reason) => return Err(Stop::Failed(reason)),
                    Incoming::Exception(reason) => {
                        return Err(Stop::Failed(format!("server error ({reason})")));
                    }
                    Incoming::Refused(reason) => {
                        // The subscription replaced the one before it and was not taken:
                        // no market is being served.
                        awaiting.clear();
                        latest.clear();
                        for market in &subscribed {
                            out.send(StreamEvent::Lost {
                                key: market.clone(),
                                reason: format!("subscription refused ({reason})"),
                            })
                            .await?;
                        }
                    }
                    Incoming::Unreadable { market } => {
                        if subscribed.contains(&market) {
                            awaiting.remove(&market);
                            latest.remove(&market);
                            out.send(StreamEvent::Lost { key: market, reason: "unreadable book".into() }).await?;
                        }
                    }
                    Incoming::Book { market, orderbook, version, time } => {
                        if !subscribed.contains(&market) {
                            continue;
                        }
                        awaiting.remove(&market);
                        match order(latest.get(&market).copied(), time, version) {
                            Order::Apply => {}
                            Order::Late => continue,
                            Order::Backwards => {
                                return Err(Stop::Failed("a book's time went backwards".into()));
                            }
                        }
                        let received = Timestamp::now();
                        let snapshot = serde_json::from_value::<RawBook>(orderbook)
                            .map_err(|_| "unreadable book".to_string())
                            .and_then(|raw| raw.snapshot(received).map_err(|e| e.to_string()));
                        let event = match snapshot {
                            Ok(snapshot) => {
                                latest.insert(market.clone(), (time, version));
                                StreamEvent::Book {
                                    key: market,
                                    book: snapshot.asks,
                                    venue_time: Some(time),
                                    received,
                                }
                            }
                            Err(reason) => {
                                latest.remove(&market);
                                StreamEvent::Lost { key: market, reason }
                            }
                        };
                        out.send(event).await?;
                    }
                    Incoming::Open { .. } | Incoming::Joined | Incoming::Other => {}
                }
            }
            _ = check.tick() => {
                if last_frame.elapsed() > silence_limit {
                    return Err(Stop::Failed(format!("no frames for {}s", last_frame.elapsed().as_secs())));
                }
                // A market asked for and given no book (unknown, resolved, or dropped by the
                // server): whatever is held for it is given up.
                let overdue: Vec<String> = awaiting
                    .iter()
                    .filter(|(_, at)| at.elapsed() >= SNAPSHOT_LIMIT)
                    .map(|(market, _)| market.clone())
                    .collect();
                for market in overdue {
                    awaiting.remove(&market);
                    latest.remove(&market);
                    out.send(StreamEvent::Lost { key: market, reason: "no book after subscribing".into() }).await?;
                }
            }
            changed = wanted.changed() => {
                if changed.is_err() {
                    return Ok(End::Stop);
                }
                let next = wanted.borrow_and_update().clone();
                if next.is_empty() {
                    // There is no unsubscribe: leaving is done by disconnecting.
                    return Ok(End::Reconnect);
                }
                tx.send(subscribe(&next)?).await.map_err(failed("subscribe"))?;
                // The server sends a fresh book for every market named, kept ones included.
                latest.retain(|market, _| next.contains(market));
                awaiting = next.iter().map(|m| (m.clone(), Instant::now())).collect();
                subscribed = next;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arbscope_core::model::Level;
    use rust_decimal_macros::dec;
    use tokio::net::TcpListener;

    // Frames as the venue sent them on 2026-12-21, trimmed.
    const OPEN: &str = r#"0{"sid":"jAiD","upgrades":[],"pingInterval":25000,"pingTimeout":60000,"maxPayload":1000000}"#;
    const JOINED: &str = r#"40/markets,{"sid":"r0Q8"}"#;
    const ACK: &str = r#"42/markets,["system",{"message":"Successfully subscribed to market price updates","markets":["eth-5m","no-such-market"]}]"#;
    const BOOK: &str = r#"42/markets,["orderbookUpdate",{"marketSlug":"eth-5m","orderbook":{"bids":[{"price":0.048,"size":3090000,"side":"BUY"}],"asks":[{"price":0.282,"size":3090000,"side":"SELL"}],"tokenId":"6317","adjustedMidpoint":0.5,"midpoint":0.165,"maxSpread":"0.065","minSize":"50000000"},"version":0,"timestamp":"2026-12-21T21:58:59.109Z"}]"#;

    fn at(text: &str) -> Timestamp {
        text.parse().unwrap()
    }

    #[test]
    fn parses_books_and_control_frames() {
        assert_eq!(
            parse(OPEN),
            Incoming::Open {
                ping_every: Some(Duration::from_secs(25))
            }
        );
        assert_eq!(parse("2"), Incoming::Ping);
        assert_eq!(parse(JOINED), Incoming::Joined);
        assert_eq!(parse(ACK), Incoming::Other);
        let Incoming::Book {
            market,
            orderbook,
            version,
            time,
        } = parse(BOOK)
        else {
            panic!("expected a book");
        };
        assert_eq!((market.as_str(), version), ("eth-5m", 0));
        assert_eq!(time, at("2026-12-21T21:58:59.109Z"));
        let raw: RawBook = serde_json::from_value(orderbook).unwrap();
        let book = raw.snapshot(Timestamp::now()).unwrap();
        let level = |price, size| Some(Level { price, size });
        assert_eq!(book.asks[0].best(), level(dec!(0.282), dec!(3.09)));
        assert_eq!(book.asks[1].best(), level(dec!(0.952), dec!(3.09)));

        assert_eq!(
            parse(r#"42/markets,["orderbookUpdate",{"marketSlug":"eth-5m","orderbook":{}}]"#),
            Incoming::Unreadable {
                market: "eth-5m".into()
            }
        );
        assert_eq!(
            parse(r#"42/markets,["error",{"message":"All requested markets are resolved"}]"#),
            Incoming::Refused("All requested markets are resolved".into())
        );
        assert_eq!(
            parse(r#"42/markets,["exception",{"status":"error","message":"boom"}]"#),
            Incoming::Exception("boom".into())
        );
        assert_eq!(
            parse(r#"44/markets,{"message":"Invalid namespace"}"#),
            Incoming::Ended("refused (Invalid namespace)".into())
        );
        assert_eq!(
            parse("41/markets,"),
            Incoming::Ended("closed by server".into())
        );
        // Another namespace's events, and anything that is not a packet, are ignored.
        assert_eq!(
            parse(r#"42["orderbookUpdate",{"marketSlug":"eth-5m"}]"#),
            Incoming::Other
        );
        assert!(matches!(
            parse("42/markets,not json"),
            Incoming::Exception(_)
        ));
        assert_eq!(parse(""), Incoming::Other);
    }

    #[test]
    fn books_are_ordered_by_venue_time_then_version() {
        let held = Some((at("2026-12-21T21:59:00Z"), 57));
        assert_eq!(order(None, at("2026-12-21T21:59:00Z"), 0), Order::Apply);
        // A fresh book read from the database carries version 0.
        assert_eq!(order(held, at("2026-12-21T21:59:01Z"), 0), Order::Apply);
        assert_eq!(order(held, at("2026-12-21T21:59:00Z"), 58), Order::Apply);
        assert_eq!(order(held, at("2026-12-21T21:59:00Z"), 56), Order::Late);
        assert_eq!(order(held, at("2026-12-21T21:58:59Z"), 58), Order::Late);
        assert_eq!(
            order(held, at("2026-12-21T21:58:00Z"), 58),
            Order::Backwards
        );
    }

    #[test]
    fn one_subscription_names_every_market() {
        let markets: BTreeSet<String> = ["b".to_string(), "a".to_string()].into();
        let Ok(Message::Text(frame)) = subscribe(&markets) else {
            panic!("expected a frame");
        };
        assert_eq!(
            frame.as_str(),
            r#"42/markets,["subscribe_market_prices",{"marketSlugs":["a","b"]}]"#
        );
        let many: BTreeSet<String> = (0..40_000)
            .map(|i| format!("market-slug-{i:020}"))
            .collect();
        assert!(subscribe(&many).is_err());
    }

    /// The next event that is not `Alive`.
    async fn next(
        events: &mut mpsc::Receiver<StreamEvent<[Ladder; 2]>>,
    ) -> StreamEvent<[Ladder; 2]> {
        loop {
            let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
                .await
                .expect("an event in time")
                .expect("the stream is running");
            if event != StreamEvent::Alive {
                return event;
            }
        }
    }

    #[tokio::test]
    async fn a_session_joins_subscribes_answers_pings_and_resubscribes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let mut seen = Vec::new();
            ws.send(Message::text(OPEN)).await.unwrap();
            for reply in [JOINED, "2", BOOK, ""] {
                let Some(Ok(Message::Text(got))) = ws.next().await else {
                    break;
                };
                seen.push(got.as_str().to_string());
                if !reply.is_empty() {
                    ws.send(Message::text(reply)).await.unwrap();
                }
            }
            // An older book for a market that was dropped, then the server goes away.
            ws.send(Message::text(BOOK)).await.unwrap();
            ws.send(Message::text("41/markets,")).await.unwrap();
            seen
        });

        let (tx, mut events) = mpsc::channel(64);
        let handle = spawn(&url, tx);
        handle.follow(["eth-5m".to_string(), "no-such-market".to_string()]);
        assert_eq!(next(&mut events).await, StreamEvent::Up);
        let StreamEvent::Book {
            key,
            book,
            venue_time,
            ..
        } = next(&mut events).await
        else {
            panic!("expected a book");
        };
        assert_eq!(key, "eth-5m");
        assert_eq!(book[0].best().map(|l| l.price), Some(dec!(0.282)));
        assert_eq!(venue_time, Some(at("2026-12-21T21:58:59.109Z")));

        handle.follow(["btc-5m".to_string()]);
        assert_eq!(
            next(&mut events).await,
            StreamEvent::Down {
                reason: "closed by server".into()
            }
        );
        assert_eq!(
            server.await.unwrap(),
            [
                "40/markets,",
                r#"42/markets,["subscribe_market_prices",{"marketSlugs":["eth-5m","no-such-market"]}]"#,
                "3",
                r#"42/markets,["subscribe_market_prices",{"marketSlugs":["btc-5m"]}]"#,
            ]
        );
    }
}
