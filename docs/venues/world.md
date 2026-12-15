# World

Reviewed 2026-12-15 against <https://docs.world.xyz> (metadata API, concepts, restricted
countries).

## What arbscope reads

| Purpose | Endpoint | Key |
|---|---|---|
| Open markets | `api.world.xyz/api/v1/markets?status=active` | `x-api-key` |
| One market | `api.world.xyz/api/v1/market/{ticker}` | `x-api-key` |
| Indicative quote | `api.world.xyz/api/v1/market/{ticker}/orderbook` | `x-api-key` |

World's API needs a key, which World issues on request. Without `WORLD_API_KEY` the venue is
left out. arbscope uses only the official API, sends the key only to `api.world.xyz`, and
never calls the order service: nothing it does can produce a transaction.

## The price is a quote, not an order book

World has no resting order book. Makers answer requests for quotes, and the "orderbook"
endpoint shows one bid and one ask per outcome from whichever maker answered last. The price
an order really gets is fixed when the order is requested, and can differ from what was
shown a moment earlier, in either direction.

So every World result carries the `IND` flag, has exactly one price level on the World leg,
is sized in whole contracts, and should be read as "a quote crossed", not "an order would have filled". The size shown is
the quoted size, which is not a limit on what a maker will trade.

The endpoint goes on showing a maker's last quote until another replaces it. arbscope
ignores a quote that is more than 30 seconds old when it arrives.

## Limits

None are published for the metadata API. arbscope keeps to 4 requests a second.

## How pairs are found

World does not say what its markets copy. Its recurring price markets ("BTC price up in next
5 mins?") carry structured rules: a fixed sentence, a price source, an open time and a close
time. arbscope reads a market as a price window only if:

- the rule is, word for word, "If the {source} price at {closeTime} is at least the {source}
  price at {openTime}, then the market resolves to Yes.";
- the source is a Chainlink 60-second time-weighted average, and the market's second rule
  says, in the known words, that each reading is averaged over the 60 seconds ending at
  its time;
- the two times in the rule are the market's own open and close.

It then looks up the Polymarket market for the same asset and window and pairs the two only
if Polymarket's own data states the same stream and the same two moments (flag `WIN`). "Yes"
on World is "Up" on Polymarket by the rule above. World lists windows for assets and lengths
Polymarket does not; those are counted as having no counterpart.

Any other World market needs a reviewed registry entry (`venue = "world"`, `market` is the
ticker); see [CONTRIBUTING.md](../../CONTRIBUTING.md).

## Fees and order terms

World's protocol charges no trading fee. An application built on it may add its own, so a
trade made through someone's app can cost more than arbscope shows; an order placed with
your own API key carries none. Makers build their margin into the quote. Contracts trade in
whole units, so the smallest order is one contract.

World settles in CASH, a dollar token on Solana. Polymarket settles in dollars on Polygon.
arbscope treats one as worth the other and does not model moving money between chains.

## Access and terms

- World publishes a list of [restricted countries](https://docs.world.xyz/countries) with
  "no exceptions". As reviewed it includes the United States, the United Kingdom, Germany,
  France, Italy, the Netherlands, Belgium, Poland, Australia, Japan, Singapore, Taiwan,
  Thailand and others. A key used from a restricted country can be revoked.
- `--no-world` (or `ARBSCOPE_NO_WORLD=true`) leaves the venue out even when a key is set.
- arbscope keeps World data only in files you ask for, and the project publishes none.
