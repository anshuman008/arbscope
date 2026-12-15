# arbscope — design

Status: draft 2 (2026-12-15). Incorporates the external design review in
`docs/reviews/2026-12-15-design-review.md`. `arbscope` is a placeholder name.

## 1. What it is

A free, open-source, read-only terminal scanner for cross-venue price
discrepancies between prediction markets that can be traded from a wallet. It
answers one question honestly:

> How much profit could a taker have locked in right now, at what size, after
> the venues' fees and order rules, on markets whose settlement is coupled?

It is a measurement instrument, not a trading bot. It never holds a private key
and never sends an order.

### What a result means (and does not mean)

Every reported profit is a **conditional locked-in profit**. It holds only if:

1. both legs fill at the observed books (simultaneous fills are not guaranteed);
2. both markets settle on the same decision (see settlement coupling, §3);
3. each venue's collateral is worth $1 (`par assumed`, §5).

The tool never uses the phrase "risk-free". Each of the three assumptions is
attached to every result in the UI and in the JSON output.

### Why it should exist

Findings from an earlier private prototype by the same author:

- Displayed price gaps are not capturable edge: 22,128 signals in 24 hours, 249
  that could be filled and hedged.
- A commercial scanner sized a stale 21-share order as a $100 trade, and its
  similarity matching paired "released **by** March 31" with "released
  **after** March" and a Polymarket-token market with a Base-token market.
- Exact matching over 2,310 Predict.fun × Polymarket pairs found $27.73 of
  edge in total on the same day.

The product is therefore defined by four capabilities:

1. **Settlement compatibility** — eligibility is evidence about how two
   listings settle, not about how similar their titles are.
2. **Delivered-share accounting** — fees taken in shares reduce the hedge size.
3. **Constrained sizing** — profit at the true optimum under fee floors, order
   minimums and increments.
4. **Trustworthy book lifecycle** — a result disappears the moment its data can
   no longer be vouched for.

### Goals

- G1. Never display a profit that the observed books, fees and order rules do
  not support.
- G2. Stale data, unverified matches, unknown fees and thin size are explicit
  states with machine-readable reasons.
- G3. Sub-second reaction on streamed venues; measured, displayed coverage on
  polled venues (no promised freshness that the rate limit cannot deliver).
- G4. One self-contained binary per supported platform; keyless where the venue
  allows it; `doctor` reports which venue combinations are usable.
- G5. Adding a venue is one adapter plus fixtures.

### Non-goals (v1)

- Order execution, signing, wallets, custody, bridging.
- Venues that require identity verification to trade, and sportsbooks.
- A hosted service or redistribution of venue data.
- Latency arbitrage against on-chain market makers (measured: not capturable).
- Automated candidate discovery (fuzzy or LLM matching). Deferred; see §3.
- Portfolio totals across opportunities that share liquidity (§7).

## 2. Venues

| Venue | Chain / collateral | Data access | Stream | Counterpart evidence | Release |
|---|---|---|---|---|---|
| Polymarket (intl.) | Polygon / pUSD | public REST + WS | yes (NEX cursors) | anchor | v1 |
| Predict.fun | BNB / USDT | REST (batch books ≤100) + WS (needs permessage-deflate), self-serve key | yes | publishes `polymarketConditionIds` | v1 |
| Opinion | BNB / USDT | keyless REST (throttled); authenticated WS exists | REST in v1 | categorical children mirror Polymarket | v1 |
| Limitless | Base / USDC | public REST + Socket.IO | REST for now | publishes `externalProvider` / `externalSlug`; price windows | built |
| World.xyz | Solana / CASH | gated key; one indicative quote per outcome | n/a | price windows; registry for the rest | built |

Venues are described by their documented access requirements. The tool does not
promise that any venue is available in the user's jurisdiction.

## 3. Domain model

```
Proposition                 grouping only: one real-world question
 └─ Listing (1..n)          the question on one venue
      venue, market id, outcome instruments
      SettlementSpec        how this listing pays out
      MarketTerms           fees, order rules (versioned, expiring)
MatchEdge (Listing, Listing)  eligibility lives here, per unordered pair
      relation, outcome mapping, evidence, status
```

### SettlementSpec (per listing)

`structure` (`Binary`, `CategoricalChild { event }`, `NegRisk`, `Other`),
`outcomes` with payout vectors, `resolution_authority`, `underlying_question_id`
when the venue exposes one, `data_source`, `observation_deadline`,
`trading_close`, `invalid_policy` (e.g. 50/50), `rules_raw_hash`,
`rules_canonical_hash`, `canonicalization_version`.

v1 admits `Binary` and individually verified `CategoricalChild` listings.
`NegRisk` and anything with a mutable "Other" outcome are ineligible until
explicitly supported.

### MatchEdge (per unordered pair of listings)

Eligibility is a relation between two listings. It is never inferred
transitively: verified A↔B and A↔C say nothing about B↔C, and a `Rejected`
edge overrides any grouping.

| Coupling | Meaning | Eligible |
|---|---|---|
| `SharedDecision` | Both listings settle from the same underlying decision (same question/condition identifier and the same resolution authority reads it) | yes |
| `EquivalentRules` | Independently administered, rules verified equivalent by a reviewer | yes, displayed with a **resolution risk** marker |
| `Candidate` | Proposed, not reviewed | no |
| `Rejected` | Reviewed, different | never |

A venue publishing a counterpart identifier plus identical rules text is
evidence for `EquivalentRules`, not automatically for `SharedDecision`: the
venue may still resolve through its own resolver. Each adapter documents which
coupling its mirrors actually provide; when unknown, the weaker claim is used.

Every eligible edge additionally requires: both listings trading; supported
structures; an explicit outcome mapping (which outcome of A equals which of B —
never positional, never from a similarity score); observation deadlines equal;
trading closes within a tolerance; rules hashes unchanged since verification.
Any change suspends the edge (`Suspended { reason }`) until re-verified.

### Rules hashing

Hash a versioned canonical **structured** record (question text, rules text,
outcome labels, parent-event rules, clarifications, dates with time zones,
source URLs), not a stripped description. Canonicalisation preserves case,
punctuation, numbers and links; it only normalises line endings and
insignificant whitespace. Raw and canonical hashes are both stored. Missing or
empty rules make a listing ineligible.

### Registry

`registry/*.toml`, reviewed by pull request: listing pair, coupling, outcome
mapping, both canonical hashes, canonicalisation version, reviewer, date,
evidence URLs, note. `arbscope verify <a> <b>` prints both structured records
side by side with a diff to make review fast.

## 4. Architecture

```
 discovery (slow) ─► Registry: listings, MatchEdges, reverse index listing→edges
                         │ admitted instrument set (coverage computed up front)
 per-venue supervised task group
   stream task ──┐  typed MarketEvent { BookSnapshot | BookDelta | Invalidate |
   scheduler ────┼─►        TermsUpdate | StatusChange | SessionReset }
   HTTP workers ─┘                      │ bounded channel
                              ┌─────────▼─────────┐
                              │ BookStore         │ per-listing state machine
                              │ Uninitialised →   │ Synchronising → Live → Invalid
                              │ versions, expiry  │ deadline heap
                              └─────────┬─────────┘
                                        │ dirty listing ids (drained atomically)
                              ┌─────────▼─────────┐
                              │ Evaluator (pure)  │ gates → sizing optimiser
                              └─────────┬─────────┘
                              ┌─────────▼─────────┐
                              │ Tracker           │ observed → revalidated → closed
                              └──────┬───────┬────┘
                                   TUI    event log (JSONL, also the capture)
```

### Crates

| Crate | Contents | Depends on |
|---|---|---|
| `arbscope-core` | model, settlement and match types, fee accounting, sizing optimiser. Pure, no I/O, no async, no clock, `#![forbid(unsafe_code)]` | `rust_decimal`, `serde` |
| `arbscope-venues` | adapters that turn venue APIs into typed `MarketEvent`s and catalog records; HTTP client, rate budgets, WS clients | core |
| `arbscope-engine` | registry, BookStore, scheduler, evaluator loop, tracker, event log, replay, injected clock | core, venues |
| `arbscope` (bin) | CLI, config, TUI | engine |

Adapters emit events; only the engine owns state. Capabilities are added to the
adapter interface when an implemented venue needs them, not before.

### Adapter interface (v1 shape)

```rust
pub trait Venue: Send + Sync {
    fn id(&self) -> VenueId;
    fn budgets(&self) -> &[RouteBudget];          // per route class: rate, window, batch size
    async fn catalog(&self, cursor: Option<Cursor>) -> Result<CatalogPage>;
    async fn terms(&self, market: &MarketId) -> Result<MarketTerms>;
    /// Batch snapshot. One result per requested market; omitted markets are errors.
    async fn books(&self, markets: &[MarketRef]) -> Vec<(MarketRef, Result<BookSnapshot>)>;
    /// Optional stream. Emits typed events tagged with a session generation.
    fn stream(&self) -> Option<Box<dyn BookStream>>;
}
```

`BookRepresentation` is a market-level enum:

- `IndependentOutcomes` — each outcome has its own ask ladder.
- `ComplementaryBinary` — one book; a YES bid at `p` for `q` shares is a NO ask
  at `1 − p` for the same `q`. Derived and directly reported copies of the same
  liquidity are never combined. A failed cross-check **invalidates** the
  listing until reconciled.
- `QuoteOnly` — RFQ venues (not v1).

### BookStore and lifecycle

- Keyed by venue-qualified listing. Holds an immutable `Arc<BookSnapshot>` with
  a monotonically increasing version; readers never clone ladders.
- Per-listing state machine `Uninitialised → Synchronising → Live → Invalid`.
  Recovery is venue-specific:
  - Polymarket: follow the documented `(epoch, seq)` cursor rules; on gap or
    hash mismatch unsubscribe/resubscribe; discard deltas while synchronising;
    clear cursors on reconnect. REST is used only for independent drift checks,
    never installed over a live stream.
  - Predict.fun: full-book messages replace state; messages from a previous
    session generation are discarded.
- Every snapshot records request start and response receipt (REST) or session
  generation and receipt (stream), plus the venue timestamp for lag and anomaly
  detection only. Freshness uses the local monotonic clock.
- **Expiry is scheduled, not event-driven.** A deadline heap invalidates a
  book when it exceeds its age budget even if nothing arrives. Disconnect,
  sequence gap, failed subscription, expired terms, market close and registry
  removal invalidate immediately.
- Dirty listing ids are drained atomically; evaluation runs outside locks and
  re-queues if a version changed meanwhile. Evaluation identity includes
  registry and terms generations.
- A "revalidated unchanged" observation (successful re-fetch returning the same
  book) extends the deadline and counts as a new observation.

### Scheduling under rate limits

Polling capacity is computed at admission from real route budgets, batch sizes
and a reserve for recovery and re-checks. The engine reports `fresh`, `stale`,
`over_budget` and `untracked` listing counts separately; it never implies
coverage it cannot deliver (2,310 single-book Predict.fun listings at 500
requests/minute would take 277 s per sweep — batching and streaming are
required, and anything beyond budget is shown as such).

Within budget: priority = f(closeness of last net edge to zero, book
volatility, time since last observation), with `429`/`Retry-After` handled by
AIMD on the bucket. `scan` fetches the two legs of each edge in coordinated
batches so a pair's books are observed close together.

### Evaluator

Gates, in order, each with a machine-readable rejection reason:
`edge eligible` → `both listings Live` → `terms known and unexpired` →
`fee provenance not Unknown` → `skew ≤ max_skew` → sizing.

Sizing is defined as an optimisation, not a walk:

```
maximise over q ∈ Q:   payout(q) − S_A(q) − S_B(q) − F_A(q) − F_B(q) − K
```

- `q` is the number of complete sets **delivered** on both legs.
- Per level, gross shares `g` bought at price `p` deliver `g · k(p)` shares,
  where `k(p) ≤ 1` is the fee model's delivery factor (share-denominated fees).
  Ladders are converted to delivered units before walking; spend `S` is
  collateral paid; `F` is the cash fee with order-level floor
  `max(curve(q), floor)` for `q > 0`.
- `payout(q)` is the minimum payout across settlement states; any unbalanced
  residual is valued at zero.
- `K` is the sum of fixed per-order costs; `Q` is `{0}` ∪ quantities satisfying
  both legs' minimum notional/size, size increments and the notional cap.

With non-decreasing delivered unit cost per ladder, `S` and `curve` are convex
piecewise-linear, so the objective is concave on `q > 0` and its maximum lies
at a breakpoint: a level boundary of either ladder (in delivered units), a
fee-floor crossing, or a constraint bound. The optimiser evaluates the
objective at every breakpoint and at the feasible bounds, then compares with
`q = 0`. Evaluating a breakpoint always yields an achievable profit, so the
result is never overstated even if a venue's fee model violates the convexity
assumption (it could then be understated; a test asserts convexity per model).

Rounding is always against the user: delivered quantities round down to the
venue's increment, fees round up. Display thresholds (`min_profit`) are applied
after optimisation, never inside it.

**Result states**: `Opportunity`, `Unprofitable`, `BelowMinimum`, `OneSided`,
`Stale`, `Ineligible { reason }`, `Halted`. ROI is profit over total capital
committed and is the primary ratio. An annualised figure is shown only when an
estimated redemption time is known and more than a day away, labelled as an
estimate; there is no fallback horizon.

### Tracker

One track per (edge, direction). An opportunity is `observed` when first seen
and `revalidated` only after **each leg has been independently re-observed**
(a new snapshot version or a revalidated-unchanged fetch) within a bounded
interval while the edge stayed eligible. Evaluator invocations, heartbeats and
unrelated updates do not count. On polled venues a new `observed` opportunity
triggers a prioritised re-check. A stale or invalid transition removes the
opportunity immediately and resets its confirmation state. Neither state says
anything about fill probability.

## 5. Fees, terms and valuation

`MarketTerms { fee: FeeModel, fee_provenance, min_notional, min_size,
size_increment, tick, collateral_decimals, fixed_cost, taker_delay, version,
expires_at }`.

`fee_provenance`: `Exact` (parameters read from the venue for this market),
`ConservativeBound` (published ceiling), `Unknown` (listing ineligible). There
are no default fee assumptions.

| Venue | Cash fee per gross share | Delivery factor | Order rules to model |
|---|---|---|---|
| Polymarket | `rate × (p(1−p))^exp`, rounded to 5 dp | 1 | market-specific min size and tick |
| Predict.fun | 0 | `1 − rate × min(p, 1−p) / p` | 1 USDT minimum; contract-level round down |
| Opinion | `rate × p × p(1−p)` (≤1% of notional), $0.25 floor | 1 | $5 minimum order; floor scope (per order vs per match) verified before aggregation |
| Limitless (collateral fee module) | `rate × p(1−p)`, rate 5% | 1 | no published minimum ($1 assumed); taker delay per market |
| Limitless (legacy) | 0 | `0.97` (documented 3% maximum, bound) | as above |
| World | 0 (no protocol fee; makers quote their margin) | 1 | whole contracts; quote is indicative |

Markets with a taker delay are excluded from the default view.

**Valuation mode**: `par assumed` (default) reports profit in nominal
collateral units with the assumption attached; a `conservative USD` mode with
bounded collateral valuations is a later addition. Redemption and transfer
costs are not modelled and are stated as such.

Numeric safety: `rust_decimal` with checked arithmetic and explicit rounding
directions; native integer units are decoded before normalisation; prices,
sizes, scales, fee parameters, exponents and ladder depth are bounds-checked.
Malformed financial data is rejected, never repaired.

## 6. Reliability and operations

- One supervised task group per venue with separate stream, scheduler and
  bounded HTTP workers; evaluation and disk writes run elsewhere.
- Overflow policy is explicit: a dropped delta invalidates its book; a dropped
  log event marks the capture incomplete; a dropped redundant full snapshot is
  safe.
- Deadlines on every request; idempotent GETs retry with jittered backoff on
  transport errors and 5xx; never on 4xx except 429.
- Health per venue: state, latency p50/p95, error and 429 rate, session
  generation, subscription coverage, oldest valid book, coverage counts; engine
  health: evaluator lag, dirty-set depth, dropped events.
- Logs via `tracing` to a rotating file with restrictive permissions and a disk
  quota; secrets redacted from URLs, headers and nested errors.
- **Event log and replay.** The engine's input is a single ordered event
  stream (configuration, registry and schema versions; terms and status
  changes; accepted book versions with relative monotonic timestamps;
  disconnects, invalidations, recoveries; evaluation boundaries; capture-loss
  markers). The clock is injected, so `arbscope replay` runs the same engine
  against virtual time and reproduces opportunity timelines exactly. Captures
  stay local by default.
- Terminal restored on panic and on SIGINT/SIGTERM.

## 7. Interface

```
arbscope scan   [--venues ...] [--min-profit 0.25] [--json] [--offline DIR]
arbscope watch  [--capture DIR]
arbscope pairs  [--status eligible|candidate|suspended|rejected]
arbscope verify <listing> <listing>
arbscope replay <DIR> [--speed 10]
arbscope doctor
```

Config: `arbscope.toml`, strictly validated (unknown fields and unsafe
thresholds are errors), with environment overrides. Keys only from the
environment; a venue without a required key is reported as disabled.

TUI, 100 columns:

```
 arbscope  ● PM live  ● PF live  ◐ OP poll 82% fresh        3 revalidated · best $5.43 · par assumed
┌ Opportunities ───────────────────────────────────────────────────────────────────────────────┐
│ Proposition               Buy             Sets  Capital  Profit   ROI  Conf    Open  Books   │
│ Mark Kelly Dem nom 2028   OP:NO + PM:YES  20.5   $14.81   $5.43 36.0%  reval    4m   2s/0s ⚠ │
└───────────────────────────────────────────────────────────────────────────────────────────────┘
┌ Detail ──────────────────────────── coupling: EquivalentRules ⚠ resolution risk · fees: bound ┐
│ limiting depth: OP 20.5 sets · fee floor $0.25 paid · min order ok · skew 2.0s                 │
│ OP NO asks  70.0¢×21 │ 99.0¢×388            PM YES asks  2.2¢×525 │ 2.3¢×18,102               │
└───────────────────────────────────────────────────────────────────────────────────────────────┘
 [1] Opportunities  [2] Rejected-why  [3] Health   ↑↓ select  s sort  / filter  q
```

- The header shows the count and the best single opportunity. There is **no
  summed profit**: opportunities that share a book's liquidity are not
  additive.
- Opportunity duration, each book's age, skew, limiting depth, confirmation
  state and eligibility are separate columns/fields, never one "age".
- All venue-supplied text is sanitised before rendering (control characters,
  ANSI/OSC sequences, bidirectional overrides).

JSONL: versioned records with decimal strings, UTC timestamps, stable listing
ids, evidence versions, and machine-readable rejection reasons.

## 8. Security, legal and project hygiene

- Read-only by construction: no signing code or wallet crates; CI bans them.
- Credentials only from the environment, sent only to an allow-list of origins,
  redirects not followed with credentials, never logged or captured.
- Input limits: HTTP body size, decompressed WS frame size, JSON depth, ladder
  depth, capture record size.
- Supply chain: `cargo deny`, `cargo audit`, secret scanning, pinned toolchain,
  committed lockfile, `--locked --all-features` builds, release checksums.
- `docs/venues/<venue>.md` per venue: API terms, geographic restrictions,
  attribution, storage and redistribution position, review date. Public
  fixtures are synthetic or minimal and attributable; captures are not
  published.
- License MIT OR Apache-2.0; README disclaimer (not financial advice; fills,
  settlement and collateral assumptions; user is responsible for venue terms
  and local law).
- Fresh repository history; nothing imported from the private repo's history,
  execution code, keys, hosts or strategy parameters.

## 9. Testing

| Layer | Method |
|---|---|
| Fee accounting | each venue's published examples (e.g. Predict.fun: 100 @ $0.50, 2% → 98 delivered) |
| Sizing | independent small-rational reference implementation; regressions for gross vs delivered depth, fee-floor crossings, rounding, infeasible minimums, partial final levels; property tests (never profit when no state pays more than cost; result ≥ any single breakpoint; concavity per fee model) |
| Settlement / matching | inverted outcomes, changed parent rules, asymmetric invalid payouts, "by/after" near-duplicates, non-transitive edges, rejected-overrides |
| Decoders | fixtures incl. malformed and empty books; decoder fuzzing |
| Lifecycle | paused-time tests: staleness with no messages, late REST after stream, reconnect generations, duplicate/missing/reordered updates, registry removal while live, scheduler overload |
| Engine | replay with asserted timelines |
| End to end | `scan --offline` snapshot tests |

CI on pull requests is deterministic (fmt, clippy `-D warnings`, tests, deny,
audit, secret scan, MSRV). Live venue checks run on a schedule from the main
branch only, without exposing credentials to forks.

## 10. Reuse from the prototype

Adapted, not copied blindly: `model.rs`, venue decoders (`polymarket`,
`predict`, `opinion`), the Polymarket and Predict.fun feeds (the Predict.fun
client keeps `yawc` for permessage-deflate), formatting helpers.

Rewritten: `edge.rs` (gross-quantity walk is wrong for share-denominated fees
and fee floors), `fees.rs` (cash fee and delivery factor separated; no
defaults), `pairs.rs` matching (positional outcome mapping and hub-and-spoke
replaced by `SettlementSpec` + `MatchEdge`), the tracker (it ignored stale
evaluations).

Nothing else was carried over.

## 11. Milestones

| # | Deliverable | Exit criterion |
|---|---|---|
| M0 | Workspace, CI, `core`: settlement and match types, fee accounting, constrained sizing optimiser | independent reference tests pass |
| M1 | Polymarket + Predict.fun REST adapters, exact matcher, budgeted scheduler, `scan`, `pairs`, `verify`, minimal event log | every displayed result has inspectable evidence and coherent books; discovery funnel reported with rejection reasons |
| M2 | Injected clock, replay, Polymarket + Predict.fun streams, BookStore lifecycle, tracker | deterministic timelines; recovery tests pass |
| M3 | TUI, health, Opinion adapter, verified registry | 24-hour soak with measured coverage and bounded evaluator lag |
| M4 | Docs, per-venue compatibility notes, security review, release pipeline | public beta |
| Later | candidate discovery, Limitless stream, conservative-USD valuation, shared-depth portfolio totals, price-outlier label | per-feature acceptance tests |

### Status (2026-12-15)

M0 to M4 are built. What differs from the plan above, and what is still open:

- **M3 exit.** The soak was run as three shorter runs on one small server (2 cores, 1.8 GB),
  not as one 24-hour run. No run had a gap of more than 150 seconds between health records.
  - *Polymarket × Predict.fun and Opinion, first build, 7.6 hours.* 7,204 to 7,254 pairs; a
    full sweep took 39 s (median), 41 s (90th percentile), 70 s at worst. 291 Predict.fun
    gaps, 275 confirmed, median life 11 minutes, median edge 0.15% (90th percentile 0.59%);
    3 Opinion gaps, all confirmed. This run found three defects, so its gap counts and
    lives are not clean measurements: most rediscoveries failed with HTTP 429 (two request
    budgets against one venue limit), three stream drops closed 125 gaps that had not gone
    away, and resident memory grew from 169 MB to 499 MB.
  - *The same venues after the fixes, 1.8 hours.* One request budget: no HTTP 429, all seven
    rediscoveries succeeded. Reconnect grace: Predict.fun asked for a reconnect twice and no
    gap closed because of it; all 56 closes were "no longer profitable". Sweep 41 s (median),
    45 s (90th percentile), 71 s at worst. Memory now moves between about 226 MB at rest and
    375 MB while a rediscovery holds both venues' listings, and the resting level at the end
    was where it had been an hour earlier.
  - *Polymarket × Limitless and World, 8.75 hours.* 29 to 33 pairs, sweep 6.5 s, no
    warnings, memory flat at 76 MB. World: 11,075 gaps, 4,421 confirmed (40%), median life
    3.0 s (90th percentile 8.5 s), median edge 2.0%. These are a maker's indicative quotes,
    not resting orders, and the largest figures (one of $425 profit) are quotes that were
    never tested. Limitless: 95 gaps, median life 3.2 s, one confirmed: a gap there is
    usually gone before the second look finishes.

  - *All five venues together, final build, 2 hours.* 8,097 to 8,173 pairs, about 16,000
    books in use. Each venue is polled on its own cycle; a sweep (every venue through all
    its pairs) took 66 s (median), 72 s at worst. No warnings, no HTTP 429, no stream drop;
    memory between 266 and 425 MB. World 2,433 gaps (910 confirmed), Predict.fun 33 (29
    confirmed), Limitless 21 (none confirmed, median life 2.9 s).

  What the runs leave open: nothing ran for 24 hours. Gap counts overstate how many distinct chances
  there were: a maker on Polymarket posts a level and pulls it again within 200 ms, over and
  over, and each appearance is a gap of its own (checked against a capture; the polled book
  agreed with the stream). Confirmed gaps are the better count. A rediscovery of
  16,000 Predict.fun listings takes about 8 of every 16 minutes under the single budget.
- **Polling per venue.** The first version polled every pair in one queue. With a few
  hundred Limitless pairs, each a request of its own, one pass took 170 s, longer than a
  book may be used for, and books expired between passes. Each venue now goes round its
  own pairs at the pace of its own request budget.
- **Limitless outcomes.** Most Limitless mirrors are an event's outcomes listed under the
  event's heading, so their titles never equal Polymarket's questions. They pair when the
  rules are identical and Polymarket's question contains Limitless's name for the outcome
  (`Listing::outcome_name`). With that, and a link whose label is its own target written
  once (canonicalisation 3), Limitless went from 33 pairs to 328; 52 events were checked by
  eye. See `docs/venues/limitless.md`.
- **Allocator.** The binary uses mimalloc. With the system allocator on Linux, each
  rediscovery left about 50 MB more resident memory behind (four in a row, no levelling
  off); no code path was found holding the old pairs.
- **Configuration.** There is no `arbscope.toml`. Flags and environment variables cover
  everything the commands need; a file would be a second way to say the same things.
- **Health.** The health view shows stream state and drops, books re-read, sweep time, books
  in use, inputs applied and capture completeness. Per-venue latency percentiles and 429
  rates (section 6) are not collected.
- **Logging.** `--log` writes events and a health record each minute to a file you name.
  There is no rotating log file or disk quota (section 6); captures are large and opt-in.
- **Resync grace.** Not in the original design: a streamed book whose stream missed an update
  stays in use for at most two seconds while a fresh one is fetched, frozen. Added because
  the live Polymarket feed has gaps often enough that closing on each one made the tracker
  measure the feed, not the market.
- **Reconnect grace.** The same idea for a whole stream: when a venue's stream goes down, its
  streamed books stay in use for at most ten seconds, frozen, and those the stream has not
  delivered again by then are dropped. Added after the first soak, where three stream drops
  in six hours (one reconnect asked for by Predict.fun, two Polymarket disconnects) caused
  125 of 268 gap closes. A gap whose book is not delivered again in time still closes, with
  the stream's reason.
- **Confirmation.** Stricter than decision 3 below: both venues' order terms must also have
  been read again.
- **Code review.** See `docs/reviews/2026-12-15-code-review.md`.
- **Limitless and World** were planned for later and are built. They brought three additions
  to the design:
  - *A third pair source, the price window.* A listing may carry
    `PriceWindow { feed, opens, closes }`, filled in by its adapter only from structured
    venue data and only after the venue's rule is checked to be "close at least open".
    `matcher::pair_window` pairs two listings whose windows are equal. Titles and rules
    texts are not compared (each venue words the window its own way); both rules hashes are
    still recorded, the coupling is `EquivalentRules`, and the pair carries `Flag::Window`.
    Limitless nominates its counterpart by slug; World's is looked up by the slug Polymarket
    derives from the window. Either way the slug only finds a candidate.
  - *Short-lived pairs.* Window markets live 5 to 15 minutes. The watch looks for new
    windows shortly after the current ones close, swaps them into the pair set without a
    full rediscovery, and polls them every 3 seconds on their own cycle. A sweep now
    carries on from its place when the pair set is replaced instead of starting over.
    When a window closes the watch feeds the engine an `Invalidate` for its listings, so
    the close is part of the capture; books of a closed window are neither fetched nor
    accepted.
  - *Indicative prices.* World publishes a maker's last quote, not resting orders. Pairs
    with a World leg carry `Flag::Indicative`; the quote enters the engine as a one-level
    ladder like any other book.
  All pairs still have Polymarket on one side: World × Limitless is not compared directly.
  This work had its own review: `docs/reviews/2026-12-15-venue-review.md`.

Known limits, stated here so nobody has to find them:

- Order quantities are not rounded to each venue's size increment, and Polymarket's
  five-decimal fee rounding is not applied. Both errors are far below the smallest
  reportable profit, but arbscope's quantities are not order tickets.
- Opinion's per-market fee rate is not public; the published ceiling is used, and one $0.25
  minimum is assumed per order.
- Collateral (USDC, USDT, USDB, CASH) is counted at 1.00.
- Limitless publishes no minimum order (one dollar is assumed) and its older markets' fee
  only as a table (the 3% ceiling is used). Most Limitless mirrors are outcome markets of a
  group whose title is not Polymarket's question; they are left out unless reviewed.
- A World price is a quote. How often a crossed quote would really have filled is not
  something arbscope can tell.
- Matching accepts only pairs with identical rules text and identically worded questions.
  Roughly a fifth of Predict.fun's mirrors are left out for outcome labels that cannot be
  lined up by name; they are counted, not guessed.

## 12. Decisions on the former open questions

1. Limitless legacy fees: conservative bound (3% share deduction across the
   range), labelled; revisit when the adapter is built.
2. Candidate matching: the `Candidate` state, registry workflow and `verify`
   ship in v1; automated discovery and its tab are deferred.
3. Confirmation: two independent observations of each leg within a bounded
   interval; first sighting shown as `observed`, with a prioritised re-check.
4. Concurrency: per-venue task groups, shared BookStore, one incremental
   evaluator with a listing→edge index; shard only if measured evaluator lag
   exceeds the freshness budget.
