# Review of the Limitless and World work, 2026-12-15

An independent review of the code that added Limitless, World and price-window matching
(static, read-only). It made 18 findings and advised against releasing the window matching
until the first five were dealt with. This records what was done about each. "Fixed" means a
code change with a regression test unless noted.

## Matching

| # | Finding | Outcome |
|---|---|---|
| 1 | A price window was recognised from separate phrases ("greater than or equal", `resolve to "Up"`), which a rule with the outcomes the other way round also contains | **Fixed.** Each venue's rule must now follow its known template from the first word: outcome, comparison, closing reading and opening reading in one sentence, with only a date or a name between the fixed parts. Limitless's sentence must name the stream its structured data names; Polymarket's rules must cite its resolution source. |
| 2 | World's secondary rules (how the readings are averaged) were not checked beyond a `60` | **Fixed.** They must be present and be the known text word for word: the same source, averaged over the 60 seconds *ending* at each time. |
| 5 | The second look accepted any tradable market the venue returned | **Fixed.** The market read again must have the same id, rules hash, outcome names and price window as the one the pair was made on. This now applies to Predict.fun too. Titles are not compared at this step: Limitless gives an outcome market's group title only in its list. |
| 13 | A pair in the registry that is also found automatically was priced twice | **Fixed.** Pairs are unique by Polymarket market, venue and venue market; the reviewed one is kept. |
| 15 | A Polymarket time with a fraction of a second was cut to the second | **Fixed.** Such a market is not a window. |
| 17 | `verify limitless:…` ignored `--no-limitless`, and could call a window pair eligible against a market Limitless does not name | **Fixed.** No test (command wiring). |

## Lifecycle

| # | Finding | Outcome |
|---|---|---|
| 3 | A window's books stayed usable after it closed, for as long as their age allowed | **Fixed.** When a window closes the watch feeds the engine an `Invalidate` for both its listings, so the moment is in the capture and a replay sees it. Books fetched before the close and arriving after are dropped, `books()` checks the close again after its requests return, and discovery no longer pairs a window a venue is still listing after it closed. Verified live: 34 such inputs at a 05:45 close, replay byte-identical. |
| 6 | Swapping windows removed any pair whose Polymarket market is a window, including reviewed and Predict.fun pairs | **Fixed.** Only pairs carrying the `WIN` flag are swapped. |
| 7 | A window swap compared ids only, and re-published an old copy of every other pair, undoing order terms read since | **Fixed.** A refreshed window pair is the same pair only if its ids, outcome mapping, both rules hashes, the venue's order terms and the window are unchanged. On a swap every other pair is taken from the engine as it stands. |
| 12 | One venue failing discovery lost the other venue's pairs, and a full rediscovery then installed the gap | **Fixed.** Each venue's listing is read on its own. A venue that could not be read is named, and its pairs in force are kept (closed windows excepted) until it can be read again. |
| 14 | Both sweepers fetched the window pairs, and the window sweeper finished rounds for a replaced set | **Fixed.** The main sweep leaves window pairs out; the window sweeper stops when the set is replaced. No test (task wiring; observed live). |

## Money

| # | Finding | Outcome |
|---|---|---|
| 8 | World trades whole contracts but sizes could be fractional (13.442464 sets) | **Fixed.** Pairs with a World leg are sized in whole sets. |
| 11 | World's endpoint repeats a maker's last quote indefinitely; each poll counted it as fresh | **Fixed.** A quote more than 30 seconds old on arrival, or without a time, is not a quote. The decision is made on arrival, so captures hold its result. |

## Untrusted input

| # | Finding | Outcome |
|---|---|---|
| 4 | Filling World's rule template repeatedly could expand a small response to gigabytes | **Fixed.** One pass over the template; a value is copied as text and never read for placeholders; the result is capped at 20,000 bytes. |
| 9 | A slug or ticker such as `a/../b` could ask for another market's book (with World's key attached) | **Fixed.** Identifiers placed in a URL path must be letters, digits, `-`, `_` and single dots; anything else is refused before a listing is built or a request made. Applied to Polymarket's condition ids as well. |
| 10 | A group with a very long title and many outcome markets could exhaust memory | **Fixed** in part: the copied title is cut at 300 characters and the list is refused past 50,000 markets. Group data is still copied per market rather than shared. No test. |
| 16 | Market ids and collateral symbols reached the terminal unsanitised | **Fixed.** `made_safe` now covers ids, book keys and the collateral symbol, on top of the identifier check above. |
| 18 | `doctor` took a 400 or 404 for a made-up ticker as proof World's key works | **Fixed.** It reads one page of markets and reports success only if that decodes. No test (needs the venue). |
