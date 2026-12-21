# Limitless

Reviewed 2026-12-15 against <https://docs.limitless.exchange> (API reference, Fees, venue
migration guide) and the Terms of Service on limitless.exchange (updated 2026-09-15).

## What arbscope reads

| Purpose | Endpoint | Key |
|---|---|---|
| Open markets | `api.limitless.exchange/markets/active?tradeType=clob\|group` | none |
| One market | `api.limitless.exchange/markets/{slug}` | none |
| Order book | `api.limitless.exchange/markets/{slug}/orderbook` | none |
| Order book stream (optional) | `wss://ws.limitless.exchange`, Socket.IO namespace `/markets` | none |

Market data is public. arbscope sends no key and no wallet address.

The order book is published for the YES token, with sizes in raw units (a million to the
share). arbscope derives NO asks from YES bids (a bid at `p` for `q` shares is an ask for NO
at `1 − p` for `q`).

## Stream

Reviewed 2026-12-22 against the WebSocket pages of the docs and a keyless connection.

The stream is Socket.IO (Engine.IO 4, WebSocket transport only). One
`subscribe_market_prices` event names every market wanted by slug, the same slug the REST
endpoints take. It replaces the subscription before it, and there is no unsubscribe: to
change the set arbscope sends the whole new set, and to leave it disconnects. The server
answers each subscription with a full book for every market named, then sends the whole
book again (`orderbookUpdate`) after each change, in the REST book's shape. Nothing is
patched locally.

- The acknowledgement echoes every slug asked for, known or not. A market that gets no
  book within 30 seconds of being asked for is given up, as is one whose book cannot be
  read.
- `version` restarts when the venue's publisher changes, and a book read from its database
  carries 0. Books are ordered by the venue's `timestamp`, then `version`; an older one
  never replaces a newer one, and one more than ten seconds older ends the connection so
  every book is read afresh.
- The server pings every 25 seconds and arbscope answers. Forty seconds without a frame,
  an `exception` event, or a close ends the connection; every book it delivered is void
  until the next one's snapshots arrive. A rejected subscription (`error`) voids every
  market asked for.
- The venue closes every connection 24 hours after it opens. arbscope reconnects and
  subscribes again.
- No limit on markets per subscription, connections or subscription rate is published.
  The server refuses frames over a megabyte, which bounds one subscription at roughly
  twenty thousand slugs; arbscope refuses to send a larger one.

## Limits

None are published; the API answers `429` with `Retry-After` when it wants a client to slow
down. arbscope keeps to 6 requests a second and honours `Retry-After`. Each book is its own
request, so a few hundred mirrored markets take about a minute to go round.

## How pairs are found

Limitless says which markets copy another venue's: `metadata.externalProvider` is
`polymarket` and `metadata.externalSlug` is the Polymarket market's slug. That only nominates
a candidate. The pair is made if one of these holds:

- **Identical question.** The canonical rules texts are identical and the two markets ask
  the same thing: either the titles are the same words, as for Predict.fun, or the market
  is an outcome listed under its event's heading and Polymarket's question contains
  Limitless's name for that outcome, as whole words in order ("New York Knicks" under
  "NBA: 2027 Champion" against "Will the New York Knicks win the 2027 NBA Finals?"). An
  event's outcomes often share one rules text, so the name is what says which outcome it
  is; a name Polymarket words differently ("Republican" against "the Republicans") is left
  out.
- **Same price window.** Both markets state, in structured data, the same Chainlink
  60-second TWAP stream read at the same two moments, and both rules say the later reading
  wins on greater-or-equal (flag `WIN`). Each venue's rule has to follow its known sentence
  from the first word, so the outcome, the comparison and the two readings are known to
  belong together. On Limitless that is
  `metadata.chainlinkDataStream`, `startAt` and `expirationTimestamp`; on Polymarket
  `resolutionSource`, `eventStartTime` and `endDate`. The rules texts differ in wording and
  are each hashed.

Limitless prints a source URL as a link where Polymarket prints it as text. The
canonical text writes a link whose label is its own target once, so the two compare equal.

Everything else is left out and counted: outcomes whose name Polymarket's question does not
contain, markets whose rules Limitless has reworded or extended, and daily or hourly "up or
down" markets that read a different price source than Polymarket's. A pair that a
person has compared can be added to the registry (`venue = "limitless"`, `market` is the
slug); see [CONTRIBUTING.md](../../CONTRIBUTING.md).

Markets that copy Kalshi, and markets on the older automated market maker, are not read.

## Fees and order terms

Published ([Fees](https://docs.limitless.exchange/user-guide/fees)): takers pay, makers do
not, and only on markets with `metadata.fee: true`. Two schemes are live:

- **Newer contracts** (`venue.feeModuleType` is `COLLATERAL`): `5% × (1 − price)` of the
  order's value, in USDC, on buys and sells. Buying 100 shares at $0.40 costs $40.00 plus
  $1.20. arbscope uses exactly this.
- **Older contracts**: a buyer is charged in shares, 3.00% at prices up to $0.50 falling to
  0.40% near $1. The curve is published as a table, not a formula, so arbscope charges the
  3% ceiling at every price and marks the result as a bound: the true profit is the same or
  higher.

A market that does not say whether it charges a fee is not priced.

`settings.takerDelayMs` holds marketable orders before matching (250 ms and 500 ms on the
5- and 15-minute markets, 1.5 s on many sports markets). Such markets carry the `DLY` flag
and are left out unless `--include-delayed` is given.

No minimum order is published. arbscope assumes one dollar.

A 5-minute market's book stops being served about half a minute before the market expires.
arbscope treats that as no book.

## Access and terms

- The Terms of Service bar access from a list of sanctioned countries and regions, and bar
  trading from others, including the United States and parts of Canada.
- They license the site's content for personal, non-commercial use and forbid redistributing
  it. arbscope keeps Limitless data only in files you ask for, and the project publishes
  none.
- `--no-limitless` (or `ARBSCOPE_NO_LIMITLESS=true`) leaves the venue out: it is not
  contacted.
