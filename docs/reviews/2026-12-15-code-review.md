# Code review, 2026-12-15

An independent pre-release review of the implementation (all four crates, read-only, static).
It made 31 findings. This records what was done about each. "Fixed" means a code change with
a regression test unless noted.

## Profit correctness

| # | Finding | Outcome |
|---|---|---|
| 1 | Identical rules text can describe different questions when the rules defer to the title | **Fixed.** A mirrored pair must also word the question the same way (`titles_differ`). On the live set this left out 28 of about 7,500 pairs, among them a placeholder outcome that had been renamed on one venue only. |
| 2 | The canonicaliser treated `X < 10 or X > 20` as an HTML tag and deleted it | **Fixed.** Only known HTML tags are markup. Canonicalisation version 2; registry regenerated. |
| 3 | A registry entry did not pin which outcome of an event was reviewed | **Fixed.** Entries record both titles; returned market and event ids are checked against those asked for. |
| 4 | Order quantities are not rounded to each venue's increment | **Accepted, documented.** The error is under one increment per leg. arbscope reports gaps; it does not build orders. Listed under known limits in `DESIGN.md`. |
| 5 | Polymarket's five-decimal fee rounding is not applied | **Accepted, documented.** At most $0.00001 an order, a thousandth of the smallest reportable profit. |
| 6 | The capital-cap solver could miss a small trade on a very deep book | **Fixed.** |
| 7 | With a set increment, the grid point above a breakpoint was not tried | **Fixed** (the option is not used by the commands, but the library was wrong). |
| 8 | `scan` could "confirm" a result in the opposite direction | **Fixed.** The second look prices the direction seen first. |
| 9 | The live view rounded depth up and quantities to two decimals | **Fixed.** Depth is rounded down; the exact quantity is shown. |

## Engine and freshness

| # | Finding | Outcome |
|---|---|---|
| 10 | Polled books were all stamped with the time their batch was handed over | **Fixed.** Each book carries its age; skew and expiry run from when it was observed. A batch is one input. |
| 11 | Books too far apart left an existing result untouched | **Fixed.** Such books cannot open, change or confirm a result, but they close one if they show no profit. |
| 12 | A book past its deadline could be revived by its replacement | **Fixed.** Deadlines are settled before each input. |
| 13 | A resync could lengthen a book's life and still publish changes | **Fixed.** The grace period never extends a deadline; a book being resynced is frozen and marked `sync` in the live view. |
| 14 | A polled snapshot could end a resync | **Fixed.** Only the stream's own fresh book makes a book streamed again. |
| 15 | Replacing the pair set kept tracks whose outcome mapping had changed | **Fixed.** Those close, and every pair is priced again. |
| 16 | Confirmation did not require the venues' live order terms | **Fixed.** A result is confirmed only after both venues' terms and both books have been read again. Unconfirmed results are asked about again after every sweep. |
| 17 | Work started before a rediscovery could report after it | **Fixed.** Reports carry the generation of the pair set they were made for; stale ones are dropped. Not unit-tested (task timing); covered by the live runs. |
| 18 | A refresh could leave the old book in use if no new one came | **Fixed.** A full book must follow a subscription within five seconds. |
| 19 | Unreadable stream updates were skipped | **Fixed.** An update that cannot be decoded restarts the session; an unknown side or half a cursor drops that book. |
| 20 | An update to one Polymarket token counts as a new observation of the other | **Not changed.** Both tokens of a market share one sequence counter. An in-sequence message for either proves nothing was missed for the other, which is what "observed again" means for a streamed book. |
| 21 | No time limit between the two observations that confirm a result | **Not changed.** Confirmation happens at a moment when both current books are coherent (within the skew limit, or kept current by a stream) and both are newer than at opening. An older pair of observations is never used. |

## Security

| # | Finding | Outcome |
|---|---|---|
| 22 | API keys could follow a redirect, or go to an overridden endpoint | **Fixed.** Redirects are not followed. A key is sent only to its venue's origin, or to this machine for tests. |
| 23 | Error messages could carry a key | **Fixed.** `.env` errors no longer quote the file; keys are redacted from every venue error. Keys can still be given as command-line flags, which other local users may see in the process list: prefer the environment. |
| 24 | Some output paths printed venue text unsanitised | **Fixed** at the source: adapters make every listing's text safe once, and error text likewise. |
| 25 | A hostile bid price could overflow | **Fixed.** |
| 26 | `replay` read unbounded lines and trusted the terms in a capture | **Fixed.** Records are bounded; terms are validated by the engine wherever they come from; time may not run backwards. |
| 27 | Stream state could grow for tokens never asked for | **Fixed.** Bounded per token and per side. |
| 28 | A failed capture flush still looked complete; a damaged middle line looked like a clean end | **Fixed.** |

## Concurrency

| # | Finding | Outcome |
|---|---|---|
| 29 | A background task that stopped went unnoticed | **Fixed.** `watch` ends with an error. |
| 30 | Stream tasks could outlive the watch | **Fixed.** Dropping the handle aborts the task. |
| 31 | Unanswered subscriptions accumulated | **Fixed.** Unanswered for 30 seconds means reconnect. |

## After the fixes

- 100 tests pass; `clippy -D warnings`, `cargo deny check` and the 1.88 build are clean.
- Live: a full scan paired and priced 7,208 markets and confirmed 39 results; a five-minute
  `watch` opened 44 results and confirmed all 44 under the stricter rule; `replay` of its
  capture reproduced the event stream byte for byte.
