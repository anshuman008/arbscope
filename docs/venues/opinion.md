# Opinion

Reviewed 2026-12-15 against <https://docs.opinion.trade> (Open API, Fees, Terms of Use).

## What arbscope reads

| Purpose | Endpoint | Key |
|---|---|---|
| Market and event (rules) | `openapi.opinion.trade/openapi/market/{id}`, `/market/categorical/{id}` | optional `apikey` |
| Order book | `openapi.opinion.trade/openapi/token/orderbook?token_id=` | optional `apikey` |

Public data endpoints work without a key. A key is created by signing a message with a
registered Opinion wallet; arbscope never does that and has no use for the wallet. If you set
`OPINION_API_KEY`, set only the key.

There is no stream adapter: Opinion pairs are polled.

## Limits

Published: 15 requests a second with a key, 5 a second per address without (the two
documentation pages differ; arbscope assumes the lower figure applies without a key). arbscope
uses 10 a second with a key and 4 without.

## How pairs are found

Opinion does not say which Polymarket market one of its markets mirrors. Pairs come only from
the reviewed registry (`registry/opinion.toml`). An entry records both markets' ids, titles
and rules hashes as reviewed, and is ignored the moment any of them no longer matches. See
[CONTRIBUTING.md](../../CONTRIBUTING.md) for how entries are added.

The order book is published for the YES token. arbscope derives NO asks from YES bids (a bid
at `p` for `q` shares is an ask for NO at `1 − p` for `q`).

## Fees and order terms

Published ([Fees](https://docs.opinion.trade/trade-on-opinion.trade/fees)):

- `fee = max(notional × topic_rate × p × (1 − p) × discounts, $0.25)`, taker only, per
  matched fill. Fees range from 0% to 1% of notional.
- $5 minimum order.

The per-market `topic_rate` is not in the public market data, so arbscope uses the published
ceiling (`topic_rate = 0.04`, which gives 1% at `p = 0.5`), no discounts, and one $0.25
minimum per order. Results on Opinion pairs are therefore a lower bound on profit with respect
to the rate, and are computed as if the order filled in one match; an order that fills in
several small matches can pay the minimum more than once.

## Access and terms

- The Terms of Use list restricted jurisdictions. As reviewed, the list includes the United
  States, the United Kingdom, **every EU and EEA country**, and others, and says a restricted
  person "may not access the Technology Features". They also forbid using a VPN to get
  around this, and say that permission to use an API "does not permit circumvention of
  geographic restrictions or unauthorised redistribution of Platform data".
- If that applies to you, run with `--no-opinion` (or `ARBSCOPE_NO_OPINION=true`): the
  registry's Opinion pairs are not read and the venue is not contacted.
- arbscope keeps Opinion data only in files you ask for, and the project publishes none.
