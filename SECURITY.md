# Security

## What arbscope can and cannot do

arbscope reads public market data. It has no code that signs, places or cancels orders, and
none that holds or derives wallet keys. CI fails if a signing or wallet crate enters the
dependency tree (`deny.toml`). If you find a path by which it could move funds, that is a
vulnerability: please report it.

The only secrets it handles are read-only API keys:

| Variable | Used for | Sent to |
|---|---|---|
| `PREDICT_API_KEY` | Predict.fun REST and WebSocket | `api.predict.fun`, `ws.predict.fun` |
| `OPINION_API_KEY` (optional) | Opinion REST | `openapi.opinion.trade` |
| `WORLD_API_KEY` (optional) | World metadata REST (never its order service) | `api.world.xyz` |

Keys are read from the environment or a local `.env` file, sent as request headers over TLS
to the venue that issued them, and never written to logs, event logs or capture files.
HTTP redirects are not followed, so a key cannot be carried to another host.

Never put a wallet private key or seed phrase in the `.env` file arbscope reads. It has no
use for one.

## What it treats as untrusted

Everything a venue sends: response bodies are size-limited, order books are validated before
use, and market text is stripped of control characters, terminal escape sequences and
text-direction overrides before it is printed.

Capture files (`watch --capture`) and event logs contain market data only. They are not
published by this project; check a venue's terms before sharing your own.

## Reporting a vulnerability

Please do not open a public issue. Use GitHub's private reporting ("Report a vulnerability"
under the repository's Security tab). Include what you found, how to reproduce it and the
version or commit. You will get a reply within seven days.

Wrong numbers are security-relevant here. A case where arbscope shows a profit that the
books and fee schedules do not support is welcome through the same channel, or as a normal
issue if it carries no risk to others.

## Supported versions

The latest release and the `main` branch.
