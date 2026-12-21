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

A live socket can have a silent subscription. A heartbeat no longer extends any
listing's age budget in watch. Each listing needs a book update or an accepted
REST observation within `--max-age-s` (default 90). Quiet books can expire if
polling falls behind. A disconnect puts only the affected listings into reconnect
grace. Grace cannot open or confirm a result. Replay preserves the old heartbeat
semantics for existing schema 4 and 5 captures.

Watch checks each complementary direction independently before sizing. If either
ladder is empty or the two cheapest asks already cost at least one dollar, there
is no positive margin under the supported non-negative fee models. All other
directions still use full decimal depth, fees, increments and capital limits.
Revisit this bound before introducing rebates or payouts above one dollar.

## Measuring a run

Start with a smaller numeric selection and log health with `--log`. After ramp-up,
compare requested pairs, sockets up, streamed book count, loss count, reconnects,
sweep duration, CPU, memory and capture growth. Test a quiet period and a busy one.
The planner test covers 8,000 synthetic listings. It does not measure network latency,
venue acceptance, or sustained throughput. No speed or fill guarantee follows from
the subscription count.


## Reading latency

The state file and health log contain cumulative fixed-size histograms summarized
in microseconds. Percentiles are inclusive upper bounds in powers of two. Maxima
round up to a microsecond. Empty series have null percentiles. For a controlled
comparison use separate processes with the same settings and build profile.

- `health.stream_queue` follows the socket order (Polymarket, Predict.fun,
  Limitless). The clock starts at the adapter's local book timestamp and ends
  when the pool handles the update, before combining outcome halves. It includes
  delayed updates rejected by the two-second guard. Negative wall-clock deltas
  count as clock errors and are excluded. This omits network transit, time in
  kernel buffers, and any parsing before the timestamp.
- `health.stream_apply` times the engine's handling of each complete streamed
  book with a monotonic clock. It includes expiry work and repricing. It excludes
  capture, output, REST confirmation, order submission and venue matching.

Do not sum percentiles across populations. These measurements do not establish
end-to-end trading latency. For a deterministic sizing comparison run
`cargo test --release -p arbscope-engine watch_sizing_benchmark -- --ignored --nocapture`.
It alternates both implementations on identical 40- and 20-level synthetic books
with a positive raw spread on one direction in 5% of cases.
