# Predict.fun

Reviewed 2026-12-15 against <https://dev.predict.fun> and
<https://docs.predict.fun/terms-of-service> (last updated 18 November 2025).

## What arbscope reads

| Purpose | Endpoint | Key |
|---|---|---|
| Listings, rules, fee rate, mirror ids | `api.predict.fun/v1/markets` | `x-api-key` |
| Order books | `api.predict.fun/v1/markets/orderbooks` (up to 100 ids) | `x-api-key` |
| Live books | `wss://ws.predict.fun/ws`, topic `predictOrderbook/{id}` | `x-api-key` |

Mainnet REST needs a key on every request. Keys are created in the
[developer console](https://developers.predict.fun). arbscope only reads: it never requests
the wallet-bound token that order endpoints need.

## Limits

Published ([Rate limits](https://dev.predict.fun/resources/rate-limits)): 250 requests a
minute on general routes (240 for keys issued before the developer console), 500 on trading
routes, shared by all keys of one app, in fixed windows. Book and listing reads count
against the same general limit (measured: with a separate budget for each, every rediscovery
ran into HTTP 429). arbscope therefore uses one budget of 220 a minute for everything, which
leaves no room for a second tool on the same key.

The stream sends a heartbeat every 15 seconds that must be echoed, requires
`permessage-deflate`, and limits subscriptions per connection (the number is not published).
arbscope follows 100 markets by default. Larger selections use multiple sockets.
The [subscribe specification](https://dev.predict.fun/websocket/requests/subscribe)
describes per-connection rejections. A refused topic stays on REST until a new
subscription succeeds. Acknowledgement alone never installs a book.

## How pairs are found

A Predict.fun market names the Polymarket market it mirrors (`polymarketConditionIds`). That
is the only source of Predict.fun pairs. A named mirror is still checked: the two questions
must be worded the same, the outcome names must correspond (by name, never by position), and
the two rules texts must be identical after removing markup. Anything else is left out and
counted.

## Fees and order terms

- Taker fee ([Fees](https://dev.predict.fun/trading/fees)):
  `fee = rateBps / 10000 × min(p, 1 − p) × shares`. On a buy it is taken **in shares**: you
  receive `fee / p` fewer. arbscope therefore buys more than one share per set on this leg and
  counts depth before the deduction.
- Makers pay nothing.
- `speedBump` marks markets where taker orders are delayed. These are left out unless
  `--include-delayed` is given.

## Access and terms

- The Terms of Service list restricted jurisdictions and forbid using a VPN to get around
  them. Read the current list there; it has changed before.
- The Terms forbid scraping the site and redistributing "the Interfaces or Features". They do
  not define whether that covers data read through the documented API with your own key, and
  the developer documentation has no separate data licence. arbscope reads only through the
  documented API, keeps data only in files you ask for, and the project publishes none.
- No attribution requirement was found.
