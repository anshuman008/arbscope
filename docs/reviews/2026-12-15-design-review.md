# Design review — arbscope

**Verdict: revise before implementation.** The architecture is broadly sound, and the project is achievable by one person. The biggest problems are in the definition of a valid arbitrage, the sizing algorithm, and the consistency of live market data. All three can produce convincing false positives even when every API response is decoded correctly.

I reviewed `docs/DESIGN.md`, the relevant read-only predecessor source, and current venue documentation. I did not inspect execution code, read `.env` files, modify files, or run builds.

## Critical

### C1. Identical rules and counterpart IDs do not prove identical payouts
**§§1, 3 — Match evidence and complete-set assumptions**

The central guarantee is too strong. Two contracts with identical descriptions can resolve differently because they have different resolution authorities, dispute mechanisms, emergency powers, or invalid-market policies.

Predict explicitly supports multiple resolution providers and direct emergency resolution. Polymarket supports 50/50 resolutions and subsequent rule clarifications. [Predict resolution](https://dev.predict.fun/concepts/resolution) · [Polymarket resolution](https://docs.polymarket.com/concepts/resolution.md)

Consider buying YES at $0.40 and NO at $0.45.

| Resolution | Payout | Profit before fees |
|---|---:|---:|
| Both resolve YES | $1.00 | $0.15 |
| Both resolve NO | $1.00 | $0.15 |
| First resolves NO, second resolves YES | $0.00 | −$0.85 |
| First resolves NO, second resolves 50/50 | $0.50 | −$0.35 |

Matching descriptions cannot eliminate the last two cases.

**Change:** Define a settlement compatibility record containing the resolution authority, underlying question identifier where available, authoritative data source, observation window, tie handling, cancellation policy, invalid payouts and dispute mechanism.

Distinguish three claims in the data model:

- Identical contract specifications.
- Shared underlying resolution decision.
- Independently administered resolution with equivalent rules.

Only the second provides strong evidence of settlement coupling. Label the third explicitly as resolution risk. Replace “risk-free edge” throughout with **conditional locked-in profit assuming simultaneous fills, equivalent settlement and collateral parity**.

### C2. The predecessor's share-fee sizing is wrong
**§§4, 5, 10 — Depth walk and reuse**

The design acknowledges delivered quantity, but the proposed reuse of the prototype's `edge.rs` is dangerous. Its `evaluate()` walks gross quantities while `fees.rs` converts Predict's fee into a cost per delivered share. Those quantities are inconsistent.

Predict's documented example is 100 shares bought at $0.50 with a 2% fee. The buyer spends $50 and receives 98 shares. [Predict fee calculation](https://dev.predict.fun/trading/fees)

With an opposing book offering 100 shares at $0.49:

- Gross depth is 100 on each venue.
- The maximum balanced hedge is **98 sets**.
- Its cost is $50 + $48.02 = $98.02.
- Its profit is **−$0.02**.

The predecessor can walk 100 sets even though the required Predict liquidity does not exist.

**Change:** Represent each consumed level with gross shares, delivered shares, collateral spent, collateral fee and share fee. For a gross quantity \(q\),

\[
d=q\left(1-\frac{r\min(p,1-p)}p\right)
\]

Walk in delivered units, consuming gross depth at the corresponding conversion factor. Apply venue rounding before calculating guaranteed payout. Never charge a share fee again as a cash fee.

For any unequal delivered quantities, use the minimum guaranteed payout across settlement states. Give residual exposure zero guaranteed value.

### C3. The greedy optimality claim is false with order-level minimum fees
**§§4, 5, 9 — Evaluator and property tests**

Monotonic per-share marginal cost is sufficient for the continuous, separable version of the problem. The actual proposed fee models violate those assumptions.

For example, use Opinion at $0.50, a 4% curve coefficient, and the $0.25 minimum fee. The opposing venue has zero fees.

| Depth | Opinion | Opposing price | Gross marginal edge |
|---|---:|---:|---:|
| First 10 | $0.500 | $0.460 | $0.040 |
| Next 10 | $0.500 | $0.496 | $0.004 |

Opinion's nominal marginal fee is $0.005 per share. The proposed walk stops at 10 because the second level appears unprofitable.

Actual profit:

- 10 sets → $0.40 − $0.25 = **$0.15**
- 20 sets → $0.44 − $0.25 = **$0.19**

The minimum fee has already been paid. Additional shares remain profitable.

A positive `min_edge` also conflicts with the stated profit-maximising objective, since it deliberately skips positive marginal profit.

**Change:** Define the objective explicitly:

\[
\max_{q\in Q}\left[\operatorname{guaranteedPayout}(q)
-C_A(q)-C_B(q)-F_A(q)-F_B(q)-K\right]
\]

Include zero as a feasible choice. Use a linear depth walk to construct cumulative costs, then evaluate relevant depth boundaries, fee-floor crossings, feasible minimums, cap boundaries and adjacent representable quantities. Handle rounding discontinuities explicitly or use a conservative bound.

Keep the simpler greedy path only for fee models satisfying its assumptions. Apply display thresholds after optimisation.

### C4. Match evidence cannot safely live solely on listings
**§3 — Any-to-any evaluation**

A verified A↔B match and a verified A↔C match do not automatically establish an equally trustworthy B↔C match.

Examples include different tolerated deadlines, different fallback resolvers, contradictory polarity mappings, and pair-specific reviewer exceptions. A rejected B↔C relationship could reappear through the shared proposition.

The predecessor's `pairs.rs` also takes `pmm.tokens(0)` after comparing descriptions and checking outcome count. It does not establish semantic equivalence of the first outcomes.

**Change:** Keep propositions for grouping, but represent eligibility as a relation between listings.

- Canonicalise each listing's outcome mapping against the proposition.
- Require direct evidence or a demonstrably equivalent common settlement specification.
- Make `Rejected` override inferred relationships.
- Detect contradictory mappings and quarantine the affected relationships.
- Require the same eligibility checks for `Verified` and `Exact`.

Use unordered listing pairs with exactly two economic directions. The current wording about every ordered pair in both directions risks duplicates.

### C5. The freshness gate can leave expired opportunities live indefinitely
**§§4, 6 — BookStore, evaluator and tracker**

The evaluator is driven by instrument changes. If both books stop updating, no evaluation necessarily occurs when they expire.

Receive-time skew also does not establish simultaneous observation. A slow HTTP response can arrive immediately alongside a fresh stream update while representing a substantially older book.

The predecessor's `scanner.rs` tracker explicitly ignores stale evaluations. Reusing that behaviour would preserve invalid opportunities.

**Change:**

- Schedule expiration independently of book updates using a deadline heap or timer wheel.
- Invalidate on disconnect, sequence gap, failed subscription, expired terms, market closure and registry removal.
- Record HTTP request start and response receipt, stream session generation and source timestamps.
- Distinguish an unchanged but continuously validated book from an unobserved book.
- Use venue timestamps for lag and anomaly detection with clock-offset bounds. Never blindly substitute them for local monotonic time.

A stale transition must immediately remove the opportunity from totals and reset confirmation state.

## High

### H1. Binary instruments are insufficient evidence of binary settlement
**§§2–3 — Market eligibility**

A categorical child market can expose YES and NO tokens while inheriting settlement behaviour from a larger event. Negative-risk markets, mutable “Other” outcomes, placeholders, cancellations and alternative payout vectors need explicit treatment.

A 50/50 outcome is safe when both legs pay 0.5 under the same condition. It becomes dangerous when the other venue resolves differently.

**Change:** Add a `SettlementSpec` containing event identity, child identity, outcome mapping, market structure, negative-risk flags, payout vectors and fallback policies. Initially exclude unsupported structures. Admit categorical children individually once their equivalence is established.

### H2. Rules hashing is too lossy and incomplete
**§3 — Registry integrity**

HTML stripping can discard the URL identifying an authoritative source. Unicode folding and case folding can alter identifiers, symbols and URLs. A description hash also misses changes to question text, dates, outcome labels, parent-event rules and clarifications.

Polymarket specifically publishes additional context after markets open. [Market clarifications](https://docs.polymarket.com/market-data/market-details.md#market-clarifications)

**Change:** Hash a versioned, canonical structured representation. Preserve meaningful links, punctuation, numerical precision, case-sensitive identifiers and timezone information. Store raw and canonical hashes.

On any material change, suspend eligibility until the complete specification is revalidated. Reject missing or empty rules. Include reviewer identity, evidence URLs, review date and normalisation version in registry entries.

Separate trading close from the underlying event's observation deadline. A tolerance is reasonable for trading close, dangerous for observation time.

### H3. The streaming dependency selection is already incompatible with Predict
**§§2, 4, 10 — Venue adapters**

Predict requires WebSocket compression negotiation. Its documentation explicitly identifies `tokio-tungstenite` as unsupported and recommends compression-capable alternatives including `yawc`. The predecessor's `src/predict_sim/pf_feed.rs` already addresses this. [Predict WebSocket requirements](https://dev.predict.fun/websocket)

Opinion also has an authenticated WebSocket API supporting order-book changes. The venue table's “no” is incorrect. [Opinion WebSocket documentation](https://docs.opinion.trade/developer-guide/opinion-websocket/overview)

**Change:** Use a compression-capable client for Predict. Document Opinion as keyless REST with optional authenticated streaming. Keep Opinion streaming deferred if necessary.

Include actual handshake, compression, subscription acknowledgement and heartbeat tests before implementing the TUI.

### H4. REST resync can overwrite newer stream state
**§4 — Streams and BookStore**

Atomic book replacement prevents torn reads. It does not prevent a late REST snapshot from overwriting a newer stream update.

Polymarket's NEX protocol introduces per-asset `(epoch, seq)` cursors, cached unsequenced subscription snapshots, and specified recovery through unsubscribe/resubscribe. Its documentation explicitly warns against fetching a REST book on hash mismatch. [Polymarket market feed sequencing](https://docs.polymarket.com/nex/market-feed-sequencing)

**Change:** Give each instrument a single authoritative state machine:

`Uninitialised → Synchronising → Live → Invalid`

Implement venue-specific recovery. For Polymarket, follow the documented cursor rules, discard deltas during resync and clear cursors on reconnect. For Predict, replace full books and discard prior-session messages.

Use REST for independent drift checks where appropriate. Never install an incomparable snapshot over an active stream without a defined synchronisation barrier.

### H5. The polling freshness guarantee is mathematically impossible at unrestricted scale
**§§2, 4, 11 — Scheduling**

At 500 single-book requests/minute, 2,310 Predict listings require at least **277 seconds** for one complete sweep. At 15 requests/second, 10,000 Opinion listings require at least **667 seconds**. Both exclude retries and other requests.

Priority scheduling cannot guarantee a maximum age when demand exceeds capacity.

Predict supports batches of up to 100 order books, and its rate limits vary by route and key generation. The trait declares `batch_books` without providing a batch operation. [Predict batch books](https://dev.predict.fun/api/markets/get-orderbooks-for-multiple-markets) · [Predict rate limits](https://dev.predict.fun/resources/rate-limits) · [Opinion API limits](https://docs.opinion.trade/developer-guide/opinion-open-api/overview)

**Change:**

- Add `books(&[MarketRef])` with per-market results and explicit handling of omitted markets.
- Model actual route budgets, shared quotas, reset windows, batch sizes and subscription limits.
- Reserve capacity for recovery and confirmation.
- Compute achievable coverage during admission.
- Expose `untracked`, `over_budget`, `stale` and `fresh` counts separately.

For `scan`, fetch complementary books in coordinated batches. A sequential catalog-wide sweep is not a simultaneous snapshot.

### H6. Order constraints and fee provenance are underspecified
**§§4–5 — MarketTerms**

`min_order_notional`, `min_order_size` and `tick` are insufficient. The engine needs quantity increments, collateral precision, applicable order type, minimum basis, fee rounding scope, taker delay, terms version and expiry.

Current published examples include:

| Venue | Required treatment |
|---|---|
| Predict | 1 USDT minimum, buy fees deducted in shares, contract-level rounding down |
| Opinion | $5 minimum order, $0.25 minimum fee, up to 1% of notional |
| Polymarket | Market-specific minimum size and tick, five-decimal fee rounding |
| Limitless | Distinguish legacy outcome-token fees from newer collateral fees |

Sources: [Predict limits](https://docs.predict.fun/the-basics/predict-fees-and-limits) · [Opinion fees](https://docs.opinion.trade/trade-on-opinion.trade/fees) · [Polymarket fees](https://docs.polymarket.com/trading/fees) · [Polymarket market details](https://docs.polymarket.com/market-data/market-details.md) · [Limitless fees](https://docs.limitless.exchange/user-guide/fees.md)

The published Opinion coefficient is a defensible ceiling. Verify whether its minimum applies across the entire order or individual matches before relying on aggregation.

**Change:** Introduce `Exact`, `ConservativeBound` and `Unknown` fee provenance. Unknown fees or constraints make a listing ineligible. Remove fallback fee assumptions inherited from `pairs.rs`, including `DEFAULT_PM_FEE`.

Delayed matching should be excluded from the default instantaneous-opportunity view.

### H7. Mirrored-book derivation needs a stronger contract
**§§2, 4 — Venue capabilities**

A YES bid at \(p\) implies a NO ask at \(1-p\) only where the matching mechanism actually provides that complementary liquidity.

Economic complementarity alone does not establish executable liquidity. Independent books, different collateral units and different size conventions can break the conversion.

Predict explicitly documents its YES-indexed book convention. [Predict order-book semantics](https://dev.predict.fun/concepts/order-book)

**Change:** Make book representation a market-level enum, such as `IndependentOutcomes`, `ComplementaryBinary` and `QuoteOnly`.

For complementary books, preserve gross share quantity, transform price exactly, reverse ordering as necessary and calculate fees on the acquired outcome. Never combine derived and directly reported copies of the same liquidity.

On a material cross-check failure, invalidate the affected representation until reconciled. A warning in the health display is insufficient.

### H8. Header profit totals double-count shared liquidity
**§§3, 7 — Any-to-any opportunities**

Suppose A offers 100 YES shares and both B and C offer profitable NO complements for those same 100 shares. Both pair evaluations are independently valid. Their combined profit is unavailable because each consumes A's entire book.

The header's `$31.40` therefore has no clear portfolio interpretation.

**Change:** Remove aggregate dollar profit from v1 or label it explicitly as a non-additive sum of independent opportunities. Show the best opportunity and count instead.

A globally feasible portfolio total requires shared-depth allocation across opportunities. Defer that optimisation.

### H9. Collateral parity undermines the dollar guarantee
**§§1, 5, 7 — Capital and profit**

A hedge paying one USDT in one outcome and one pUSD in another has different dollar payoffs whenever their valuations diverge. A 30-basis-point discrepancy can erase a 20-basis-point displayed edge.

Fixed gas constants also omit variable redemption, transfer and other conditional costs.

**Change:** Introduce an explicit valuation mode:

- **Par assumed** — theoretical profit in nominal collateral units.
- **Conservative USD** — bounded collateral valuations and applicable costs.

Default to the first for simplicity, with the assumption attached to each result and JSON record. Do not describe it as guaranteed USD profit after every cost.

### H10. Capture/replay cannot reproduce the proposed engine
**§§6, 9, 11 — Reproducibility**

Decoded books and catalog pages alone cannot reconstruct fee changes, registry changes, connection failures, stale transitions, timer ordering, coalesced evaluations or confirmation counts.

Accelerated replay also produces different results if the engine consults real time.

**Change:** Inject a clock and record an ordered event stream containing:

- Initial configuration, registry, schema and implementation version.
- Market terms and status transitions.
- Accepted book versions and relative monotonic timestamps.
- Disconnects, invalidations, recovery and evaluation boundaries.
- Explicit capture-loss markers.

Replay against virtual time. Record evaluation boundaries if coalescing affects the output.

Implement this before the streaming engine's soak tests.

## Medium

### M1. Confirmations currently measure evaluator activity
**§4 — Tracker**

Two evaluations can observe the same pair of books, or two updates from A against one stale observation from B. Coalescing also makes confirmation counts dependent on CPU load.

**Change:** Track observation identities for both legs. Require an independent re-observation of each leg, continued eligibility and a bounded confirmation interval. An unchanged successful REST fetch can count. A heartbeat, timer tick or unrelated book change cannot.

Distinguish `observed` from `revalidated`. Neither establishes fill probability.

### M2. BookStore and change notifications need explicit consistency semantics
**§4 — Concurrency**

The domain says a `Book` contains both outcome ladders, while storage is keyed by instrument. This invites duplicate state, particularly for mirrored books.

A watch-style dirty set can also lose updates when a producer inserts while the evaluator clears it.

**Change:** Use a venue-qualified listing key with immutable book snapshots, separate per-side observation metadata where needed, and monotonically increasing versions.

Maintain a reverse index from listing to affected propositions. Drain dirty IDs atomically, evaluate outside locks and requeue if versions changed during evaluation. Include registry and terms generations in evaluation identity.

Avoid cloning entire ladders on every evaluator read.

### M3. Venue task isolation is incomplete
**§§4, 6 — Runtime**

A single task handling network reads, decoding, retries, resync and publication can starve heartbeats during a large catalog refresh or reconnect storm. A blocked capture sink can indirectly stall every venue.

**Change:** Use one supervised task group per venue containing separate stream, scheduler and bounded HTTP workers. Keep evaluation and disk writes outside network tasks.

Define explicit overflow behaviour. Dropping a delta invalidates its book. Dropping a capture event marks the capture incomplete. Dropping a redundant full snapshot is generally safe.

Add health metrics for evaluator lag, dirty-set depth, dropped events, subscription coverage and oldest valid book.

### M4. Annualising to market close is misleading
**§4 — Outputs**

Trading close is not necessarily resolution, finality or redemption time. Disputes can materially extend capital lockup. Annualisation also becomes absurd near expiry.

**Change:** Report ROI as the primary metric:

\[
ROI=\frac{\text{net profit}}{\text{total capital committed}}
\]

If displayed, use simple estimated annualised ROI based on the later estimated redemption time, disclose the holding-period assumption and suppress it when the horizon is unknown or extremely short.

Do not inherit the predecessor's fabricated 365-day fallback for missing dates.

### M5. Decimal arithmetic needs defensive bounds
**§§3, 5, 9 — Numeric correctness**

`rust_decimal` is a reasonable choice, but finite precision does not eliminate overflow or rounding. Predict uses wei-denominated quantities. Untrusted prices, quantities and exponents can cause invalid arithmetic or excessive computation.

**Change:** Validate positive sizes, valid prices, supported scales, fee parameter bounds, exponent limits and maximum ladder depth. Use checked arithmetic and explicit rounding directions. Decode native units before normalisation.

Reject malformed financial data rather than silently repairing it into a potentially profitable book.

### M6. Security controls omit untrusted text and credential leakage paths
**§§6–8 — Open-source security**

Venue titles, descriptions, registry entries and replay captures are untrusted input. Terminal escape sequences can manipulate the display or clipboard. API credentials can leak through WebSocket URLs, redirect handling, error chains and tracing.

**Change:**

- Sanitize terminal control characters, ANSI/OSC sequences and misleading bidirectional text.
- Limit decompressed frame sizes, HTTP bodies, JSON depth and capture records.
- Restrict credentialed requests to approved origins and redact URLs, headers and nested errors.
- Use restrictive capture/log permissions, rotation and disk quotas.
- Validate configuration strictly, including unknown fields and unsafe threshold values.
- Restore the terminal on panic as well as graceful shutdown.

Environment-only credentials are useful but insufficient by themselves.

### M7. The legal and data-use plan is unfinished
**§8 — Public launch**

Public API availability does not itself establish permission to redistribute recorded responses, publish market descriptions as fixtures or provide downloadable captures.

The “no-KYC” positioning also conflates account onboarding, API access and jurisdictional eligibility.

**Change:** Maintain a small per-venue compatibility document covering API access terms, geographic restrictions, attribution, permitted storage, redistribution and review date. Use synthetic or appropriately licensed fixtures in the public repository. Keep captures local by default.

Describe venues by documented access requirements. Avoid promising universal wallet-only eligibility.

This is a launch-review recommendation. I have not established redistribution rights for every venue.

### M8. The current tests leave the highest-risk failures uncovered
**§9 — Testing and CI**

The listed properties are good but insufficient. A brute-force reference using the same fee implementation can reproduce the same bug.

**Change:** Add independent small-integer or rational reference calculations and regression tests for:

- Gross versus delivered share depth.
- Fee-floor and rounding discontinuities.
- Infeasible minimums, quantity increments and partial final levels.
- Inverted labels, changed parent rules and asymmetric invalid payouts.
- Duplicate, missing and reordered stream updates.
- Late REST responses and reconnect generations.
- Staleness with no incoming messages.
- Registry removal while opportunities are live.
- Shared-depth double counting.
- Scheduler overload and rate-limit recovery.

Use paused Tokio time for lifecycle tests. Add decoder fuzzing, dependency checks, secret scanning and locked all-feature builds in CI. Run live checks separately from deterministic pull-request tests, without exposing credentials to untrusted contributions.

### M9. The milestone sequence delays foundational correctness
**§11 — Delivery plan**

M1 promises a scanner before the scheduler, freshness model and BookStore exist. M5 introduces reproducibility after most of the system is already implemented.

The 2,310-pair count is also a weak acceptance criterion. A stricter matcher should legitimately produce fewer eligible pairs.

**Change:** Reorder delivery.

| Milestone | Deliverable | Exit criterion |
|---|---|---|
| M0 | Settlement model, fee accounting, constrained sizing | Independent reference tests pass |
| M1 | PM + Predict REST, exact matcher, bounded scheduler, CLI, minimal capture | Every eligible result has inspectable evidence and coherent books |
| M2 | Replay, virtual clock, PM + Predict streams, lifecycle tracker | Deterministic timelines and recovery tests |
| M3 | TUI, health, Opinion, verified registry | 24-hour soak with measured coverage and bounded lag |
| M4 | Documentation, security review, release pipeline | Public beta |
| Later | Limitless, candidate discovery, World | Independent adapter-specific acceptance tests |

Track the discovery funnel from raw counterpart references through every rejection reason. Treat 2,310 as a historical discovery benchmark.

## Low

### L1. The stale-order detector overstates what can be inferred
**§4 — Tracker**

A small outlying level can reflect illiquidity, new information, divergent settlement expectations or an incorrect match. Two venues do not establish a meaningful independent consensus.

**Change:** Rename it `price outlier`, require sufficient independent reference venues and defer it until the core scanner is stable.

### L2. The interface conflates several different concepts
**§§4, 7 — TUI and JSON**

`Age` could mean book age or opportunity lifetime. `NearMiss` is undefined for a book with positive marginal edge but negative total profit. The thinner leg is not necessarily the highest-risk leg.

**Change:** Separate data quality, match eligibility, profitability and observation confidence. Display opportunity duration, both book ages, skew, limiting depth and net profit independently.

Use decimal strings in JSON, UTC timestamps, stable listing IDs, evidence versions and machine-readable rejection reasons.

### L3. Some operational goals are unnecessarily absolute
**§§1, 7–9 — Packaging**

“One static binary” is platform-dependent. “Zero required keys” cannot provide the initial PM × Predict scanner because Predict mainnet requires a key. `scan --offline` appears in tests without being specified in the CLI.

**Change:** Promise a self-contained binary per supported platform and keyless operation where supported. Make `doctor` explain which actual venue combinations are usable. Align the offline CLI and tests.

### L4. The four-crate split is adequate, but avoid further abstraction
**§4 — Workspace**

The current split is reasonable. A generic venue framework supporting RFQs, Socket.IO, streaming and batch APIs before two adapters work would consume substantial development time.

**Change:** Keep the four crates. Add only capabilities required by implemented venues. Have adapters emit typed market-data events rather than directly mutating engine-owned storage.

## Keep as is

- Read-only scope with no signing, custody or order execution.
- Pure pricing core separated from networking and presentation.
- Explicit polarity and conservative match eligibility.
- Separate candidate visibility with exclusion from opportunity totals.
- Per-market fee and constraint discovery.
- Immutable book snapshots and coalesced evaluation.
- Monotonic internal timing and structured health reporting.
- Versioned JSONL as the initial integration interface.
- Fixture-based testing, property testing and deterministic replay.
- Fresh public repository history and dependency auditing.

## Answers to §12

| Question | Recommendation |
|---|---|
| **1. Limitless legacy fees** | Use a conservative bound **and label it**. A rounded-up step function is valid only if the documented curve guarantees the assumed behaviour between samples and table rounding is accounted for. Otherwise use the documented 3% maximum share deduction across the entire range, or exclude legacy markets from opportunity totals. [Limitless fee schedule](https://docs.limitless.exchange/user-guide/fees.md) |
| **2. Candidate matching** | Defer automated candidate discovery and its TUI tab. Ship the `Candidate` state, manual registry workflow and `verify` command. Establish settlement review quality before expanding discovery. |
| **3. Two confirmations** | Keep two independent observations as the initial default, with both legs revalidated and a bounded observation interval. Two evaluator invocations are insufficient. On slow polling venues, show the initial observation immediately as provisional and schedule a prioritised recheck. |
| **4. Concurrency at 10k listings** | Keep supervised per-venue task groups, a shared BookStore and one incremental evaluator initially. Index affected propositions and benchmark realistic burst traffic. Shard evaluation by proposition only when measured evaluation latency exceeds the freshness budget. Ten thousand listings alone do not justify sharding. |

**Bottom line:** Ship PM × Predict × Opinion first. Spend the engineering budget on settlement compatibility, delivered-share accounting, constrained optimisation and trustworthy book lifecycles. Those four capabilities are the product's strongest differentiators and the hardest defects to fix after users start trusting its numbers.