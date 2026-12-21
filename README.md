# arbscope

A read-only scanner for price gaps between prediction markets.

![arbscope watch in a terminal: live gaps across five venues, sorted by profit and by return, with the order books behind the selected gap, then the coverage and health tabs](docs/media/watch.gif)

When the same yes/no question trades on two venues, buying "Yes" on one and "No" on the other
pays 1 whatever happens. If the two cost less than 1 after fees, the difference is profit,
provided both orders fill and both markets settle the same way. arbscope finds those pairs,
sizes them against the real order books, and shows its evidence.

It never places an order. There is no signing code and it takes no wallet keys.

**Status: early.** Polymarket is compared with Predict.fun, Opinion, Limitless and World, as
a one-shot scan and as a live watch (polling, plus streams for Polymarket, Predict.fun and Limitless). See
[docs/DESIGN.md](docs/DESIGN.md).

## What it is careful about

- **Fees are modelled the way each venue charges them.** Predict.fun takes its fee out of the
  shares you buy, so 100 shares bought is 98 delivered and the hedge shrinks with it. A fee
  with a per-order minimum is not treated as a percentage.
- **Size comes from the whole book.** Each result is the most profitable quantity given both
  ladders, both venues' order minimums and your capital cap.
- **Markets are paired on evidence.** Similar titles never make a pair. A pair needs a
  venue naming the other's market as its mirror with identical rules text, or both venues
  stating the same price window in structured data, or a person's recorded review (see
  below). Outcomes are mapped by label, never by position.
- **Unknown is not zero.** A market whose fee, minimum order or structure the venue does not
  state is left out and counted, not priced with a guess.
- **Every result is looked at twice.** A gap seen on the first pass is reported only if it is
  still there after the venue's live trading rules are read and both books are fetched again.
- **Nothing is called risk-free.** Paired markets settle through separate oracles under
  identical rules (flag `ER`). That is resolution risk, and the output says so.

## Install

Needs Rust 1.88 or newer.

```sh
git clone https://github.com/anshuman008/arbscope && cd arbscope
cargo install --path crates/cli
```

Three venues want an API key; a venue whose key is missing is left out and the rest still
run. Put keys in the environment or in a `.env` file in the directory you run from:

```sh
PREDICT_API_KEY=...     # from Predict.fun's developer console; left out without one
OPINION_API_KEY=...     # Opinion is read at a lower rate without one
WORLD_API_KEY=...       # World is left out without one
```

Polymarket and Limitless need no key. These are read-only API keys. arbscope has no use for a wallet key
and you should never give it one.

Every venue restricts who may use it, by country. Opinion's terms, for one, exclude the whole
EU and EEA; `--no-opinion` leaves it out, as `--no-limitless` and `--no-world` do theirs. Read [docs/venues](docs/venues/README.md) and each
venue's own terms before you run this.

## Use

```sh
arbscope doctor                 # can each venue be reached?
arbscope scan                   # price every pair, report what survives a second look
arbscope scan --max-capital 200 --min-profit 0.25
arbscope scan --log scan.jsonl  # keep every step and the books behind each result
arbscope watch                  # live view: gaps as they open, confirm and close
arbscope watch --plain          # the same as a line per event; --json for machines
arbscope watch --log run-events.jsonl --capture run.jsonl
arbscope watch --state web/state.json  # also keep the live state for the web page
arbscope replay run.jsonl       # re-run a capture: same inputs, same timeline
arbscope pairs --rejected       # what was paired, and why the rest was not
arbscope verify 5086205         # one Predict.fun market: rules, mapping, terms, verdict
arbscope verify opinion:6805 0xe6bc… --event 380   # an Opinion market against a Polymarket one
arbscope verify limitless:<slug>                   # a Limitless market against the one it copies
arbscope verify world:<ticker>                     # a World price window against Polymarket's
```

Pairs come from three places:

- **A venue names its mirror.** Predict.fun and Limitless say which Polymarket market one of
  theirs copies. That claim is then checked: the same question (the same title, or, where
  Limitless lists an outcome under its event's heading, its name for that outcome inside
  Polymarket's question), outcome names that correspond, identical rules text.
- **The same price window** (`WIN`). Recurring "up or down" markets on Polymarket, Limitless
  and World each state, in structured data, which price feed is read and at which two
  moments. Two markets are paired when the feed and both moments are the same and both rules
  say the later reading wins ties. The wording is not compared.
- **A reviewed list.** Opinion names no mirror, so its pairs come from
  [`registry/opinion.toml`](registry/opinion.toml), where each entry records what was
  compared and stops applying if either market's rules or title change. The same works for
  any Limitless or World market a person has compared.

World has no order book: it shows a maker's latest quote, and the price an order gets is set
when it is requested. Results with a World leg carry `IND` and mean "a quote crossed", not
"this would have filled".

Two kinds of market are left out unless you ask for them:

| Flag | Adds | Why it is off by default |
|---|---|---|
| `--include-neg-risk` | outcomes of negative-risk events (`NR`) | the event's outcome set can change after listing |
| `--include-delayed` | markets where a venue holds taker orders before matching (`DLY`) | the book you saw is not the book your order meets |

`scan` ends with a coverage table that accounts for every market read: how many were not
mirrors, how many were left out and why, how many were priced, and how many results survived.

`watch` shows a full-screen view when run in a terminal: open gaps with the evidence behind
the selected one, a coverage tab that accounts for every market read, and a health tab
(streams, sweep time, books in use). Keys: `1` `2` `3` tabs, `↑` `↓` select, `s` sort, `/`
filter, `q` quit. With `--plain`, or when the output is not a terminal, it prints a line when
a gap opens (`OPEN`), when it is confirmed (`CONFIRM`) and when it goes (`CLOSE`, with how
long it lasted). `--log` appends every event and a health record each minute to a file.

A gap is confirmed (`✓`) only after both venues' live order terms and both books have been
read again since it opened, and it is still there.

### Streaming coverage

By default, `watch` streams both legs of the 100 Predict.fun pairs nearest to a gap.
All pairs still receive REST sweeps. Short price windows get a separate poll every few
seconds. The sweep time measures how long it takes to poll the catalog, not how quickly
the engine reacts to a streamed update.

```sh
arbscope watch --stream-pairs all   # every eligible Predict.fun and Limitless pair
arbscope watch --stream-pairs 500   # top 500 Predict.fun pairs
arbscope watch --stream-pairs 0     # polling only
```

`all` starts from discovery, including pairs without a price yet. Limitless works without
a key. Predict.fun needs `PREDICT_API_KEY`. Opinion and World stay on REST. Each connection
carries up to 100 listings (two tokens per Polymarket listing). Lower
`--stream-shard-size` if a venue refuses subscriptions. The watch starts one connection
per venue per second and targets at most 128 times the shard size in pairs. Overflow
continues on REST. For 8,000 distinct Predict.fun pairs at the default size, allow for
80 sockets on each side and at least 80 seconds of ramp-up. Check your connection budget
before enabling this mode.

The terminal and web health views show connected versus planned sockets, targeted pairs,
overflow, and books actually streamed at the last sweep. A connected socket can have missing
books. Check coverage before relying on it. See [stream design](docs/STREAMING.md).

A book that is not refreshed within `--max-age-s` of being observed stops being used, whether
or not anything else arrives. When a stream misses one update for a book it asks for a fresh
copy; for up to two seconds the old one may keep an existing result open (shown as `sync`)
but cannot open, change or confirm one. A stream that drops gets ten seconds to reconnect on
the same terms; books it has not delivered again by then are dropped. Polling covers
whatever a stream does not.

The pricing engine reads no clock and does no I/O, so `replay` of a capture reproduces the
run's events exactly. This build writes capture schema 5 and reads schemas 4 and 5.
Broad streams can grow captures quickly. Monitor disk usage.

### Web view

`watch --state <file>` also keeps the live state in one JSON file, replaced whole about once a
second. [`web/`](web) is a static page that reads it from beside itself: open gaps with both
legs' books, the pairs nearest to a gap, recent closes, lifetimes and returns per venue, a
day of history and the run's health. It has no build step and loads nothing from other sites.

![The web view during a 28-hour run: pairs and gaps per venue, a day of gap history with a tooltip, and the open gaps table](docs/media/web.gif)

```sh
arbscope watch --state web/state.json
python3 -m http.server 8000 --bind 127.0.0.1 --directory web
```

Then open http://127.0.0.1:8000. Any static file server works. To look at the page without a
run, copy the sample in first: `cp web/fixtures/state.json web/state.json`. A snapshot that
stops changing is marked stale after ten seconds, so the sample shows as stale.

## Reading a result

```
Market                    Buy            Sets  Capital  Profit    ROI  Flags
Will X happen by June?    PM Yes ≤0.41   120    115.20    2.40  2.08%  ER
                          PF No  ≤0.55
```

Buy 120 complete sets: "Yes" on Polymarket at up to 0.41 and "No" on Predict.fun at up to
0.55. Capital is everything paid, fees included. Profit is what is left if both orders fill
in full at those limits, both markets settle the same way, and both collaterals are worth
1.00. Results are not additive: capital used on one is not available for another.

## Layout

| Crate | Does |
|---|---|
| `arbscope-core` | fee models, order-book ladders, settlement compatibility, the sizing optimiser. Pure, no I/O. |
| `arbscope-venues` | read-only adapters: Polymarket, Predict.fun and Limitless (REST and WebSocket), Opinion and World (REST) |
| `arbscope-engine` | matching, the deterministic engine (book store, tracker), scan, watch, replay |
| `arbscope` | the command-line tool |

`web/` is the static page described under [Web view](#web-view).

Design and its history: [docs/DESIGN.md](docs/DESIGN.md), [docs/reviews](docs/reviews).
Per-venue notes: [docs/venues](docs/venues/README.md). Reporting a problem:
[SECURITY.md](SECURITY.md). Contributing: [CONTRIBUTING.md](CONTRIBUTING.md).

## Not advice

This is a measurement tool. A displayed gap is not a guaranteed trade: books move, orders
partly fill, venues delay or reject orders, and markets with identical rules have settled
differently before. Check each venue's terms and your local law before trading.

## Licence

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
