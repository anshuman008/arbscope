# Streaming more than one connection

The watch keeps one pricing engine and one capture writer. Socket workers deliver
market data only. The engine indexes pairs by listing and reprices the affected pairs
when a book changes. REST sweeps continue for reconciliation, fallback and order terms.

## Selection and limits

Numeric selection preserves the Predict.fun ranking after each sweep. In all mode,
discovery supplies the complete set of eligible pairs immediately, including pairs
without a usable quote. Changes to the registry or recurring windows update the set.
The budget is 128 × the configured listings per socket (1 through 100) in selection order.
Extra pairs stay in the scanner. A shared listing needs just one subscription per venue.

A socket starts on each venue at most once per one-second ramp tick. An existing
socket reconnects independently using the venue supervisor. The two Polymarket tokens
of a condition share one socket. The 100-listing ceiling keeps the existing 200-token
subscription chunk and 8-token per second snapshot rotation within reach of its 30-second
target. It is an application limit. Venue policies may require smaller subscriptions.
Check venue allowances and local file descriptor limits before increasing coverage.

| Venue | Input and recovery |
| --- | --- |
| [Polymarket](https://docs.polymarket.com/api-reference/wss/market) | Initial books and updates for both token IDs. Rebuild a missing half before joining it with the other. |
| [Predict.fun](https://dev.predict.fun/websocket/requests/subscribe) | One topic per market. An acknowledgement can precede the first book or have no cached snapshot. |
| [Limitless](venues/limitless.md) | Public Socket.IO full snapshots by slug. Each change replaces the previous book. |
| [Opinion](https://docs.opinion.trade/developer-guide/opinion-websocket/market-channels) | The documented depth diff lacks a sequence for joining REST snapshots and detecting missed updates. Keep polling. |
| [World](venues/world.md) | Indicative quotes with separate age checks. Keep polling. |

## Failure isolation

A listing stays on its socket while selected. New listings fill vacancies in sorted order.
Dropping an empty socket cancels its worker and discards its inbox. Each inbox holds
at most 512 events. Receivers rotate within a venue. Removed keys and pre-assignment
books are ignored. A book queued for over two seconds puts the listing in doubt.
The consumer discards its stale half. A failed subscription cannot invalidate a
healthy REST-only book.

Heartbeats and disconnects carry sorted listing IDs into the engine. Only those streamed
books get a deadline extension or enter reconnect grace. Grace cannot open or confirm
a result. A heartbeat cannot restore a doubtful book. The next valid snapshot can.
The expiry heap periodically compacts superseded deadlines. The new inputs are recorded
in schema 5. Replay still accepts schema 4 with venue-wide events.

## Measuring a run

Start with a smaller numeric selection and log health with `--log`. After ramp-up,
compare requested pairs, sockets up, streamed book count, loss count, reconnects,
sweep duration, CPU, memory and capture growth. Test a quiet period and a busy one.
The planner test covers 8,000 synthetic listings. It does not measure network latency,
venue acceptance, or sustained throughput. No speed or fill guarantee follows from
the subscription count.
