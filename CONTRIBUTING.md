# Contributing

## Ground rules

- **Read-only stays read-only.** No order placement, signing, wallet handling or execution
  logic, including behind a feature flag. Pull requests that add it will be closed.
- **A displayed profit must be defensible.** Every fee, minimum and rounding rule needs a
  source (the venue's documentation or a recorded response), cited in the code or the venue
  note. When a term is unknown, the market is left out and counted; it is not guessed.
- **Nothing is "risk-free".** Use "conditional profit" and say what it is conditional on.

## Before you open a pull request

```sh
cargo fmt --all
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo deny check          # if you changed dependencies
```

A change to pricing, sizing, matching or the engine needs a test that fails without it.

## Adding a reviewed pair to the registry

Pairs that a venue does not itself declare as mirrors come from `registry/*.toml`.

1. Run `arbscope verify opinion:<market> <polymarket condition id> --event <event> --propose
   --reviewer <you>`. It prints an entry only if the two markets' rules, outcomes and terms
   pass the same checks the scanner applies.
2. Read both markets' rules yourself. Identical text is necessary, not sufficient: check the
   resolution source, the deadline and what happens if the event is cancelled.
3. Add the entry and say in the pull request what you compared.

An entry records the hash of each side's rules. If either venue edits its rules, the entry
stops matching and the pair is dropped until someone reviews it again.

## Adding a venue

Open an issue first. A venue needs: public documentation for its market data API, a
published fee schedule, a way to tell which outcome is which without guessing, and terms that
allow this kind of read access. The adapter goes in `crates/venues`, with decoder tests built
from minimal hand-written fixtures (not bulk-recorded venue data), and a note in
`docs/venues/`.

## Tests and venue data

Tests run offline. Do not commit captures, bulk venue responses or API keys. Fixtures are
written by hand and kept as small as the test needs.

## Licence

By contributing you agree that your work is licensed under MIT or Apache-2.0, at the user's
option, as the rest of the project is.
