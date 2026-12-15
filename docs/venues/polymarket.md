# Polymarket

Reviewed 2026-12-15 against <https://docs.polymarket.com>.

## What arbscope reads

| Purpose | Endpoint | Key |
|---|---|---|
| Listings, rules, fee schedule | `gamma-api.polymarket.com/markets` | none |
| Live order terms | `clob.polymarket.com/clob-markets/{condition}` | none |
| Order books | `POST clob.polymarket.com/books` (up to 100 tokens) | none |
| Live books | `wss://ws-subscriptions-clob.polymarket.com/ws/market` | none |

Read-only, unauthenticated. arbscope keeps to 600 requests a minute on Gamma and 480 on the
CLOB, below the limits Polymarket publishes for these endpoints.

## Stream sequencing

Since 14 December 2026 level changes carry an `(epoch, seq)` cursor, one counter per market
shared by both outcome tokens
([Market Feed Sequencing](https://docs.polymarket.com/nex/market-feed-sequencing)). arbscope
follows the documented rules: the subscribe snapshot is unsequenced and the first sequenced
change sets the cursor; a duplicate is dropped; a gap, a new epoch or an unsequenced change on
a sequenced book means unsubscribe and subscribe again.

Gaps do occur on the live feed (measured: about 20 in 75 seconds across nine busy markets).
While a token is resubscribed its last book stays in use for at most two seconds, during
which it cannot open, change or confirm a result; if no fresh book arrives the pair is not
priced until one does.

## Fees and order terms

- Taker fee per share: `rate × (p(1−p))^exponent`, in cash, from the market's `feeSchedule`
  (Gamma) and `fd` (CLOB). Markets without a schedule charge no taker fee. Makers pay nothing.
- Minimum order size: `orderMinSize` (Gamma) and `mos` (CLOB), in shares. Marketable orders
  also need at least $1 of notional.
- `itode` on the CLOB market marks markets where taker orders are held before matching. These
  are left out unless `--include-delayed` is given.
- Negative-risk events (`negRisk`) are left out unless `--include-neg-risk` is given: their
  outcome set can change after listing (placeholder outcomes get named later).

Not modelled: the venue rounds fees to five decimal places (a difference of at most $0.00001
an order), and order sizes to its own increments.

## Access and terms

- Polymarket publishes the jurisdictions it restricts and whether each restriction applies
  to its website, its API, or both:
  [Geographic Restrictions](https://docs.polymarket.com/api-reference/geoblock). The
  restrictions concern placing orders. arbscope places none, but market-data hosts may also
  be unreachable from some networks; `arbscope doctor` shows whether they answer.
- `GET https://polymarket.com/api/geoblock` reports how Polymarket classifies your address.
- Terms of use: <https://polymarket.com/tos>. arbscope stores Polymarket data only in files
  you ask for (`--log`, `--capture`), on your machine. The project publishes no venue data.
