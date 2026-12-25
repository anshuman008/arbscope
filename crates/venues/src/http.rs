//! The one HTTP path every adapter uses: a request budget, bounded bodies, bounded retries.

use std::time::Duration;

use reqwest::header::{HeaderMap, RETRY_AFTER};
use reqwest::{RequestBuilder, StatusCode};
use serde::de::DeserializeOwned;
use tokio::sync::Mutex;
use tokio::time::Instant;

/// Largest response body accepted. The biggest legitimate one (a page of 100 markets) is well
/// under 1 MB.
const MAX_BODY: usize = 16 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(15);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const RETRIES: u32 = 3;
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub enum VenueError {
    Unreachable {
        url: String,
        reason: String,
    },
    Status {
        url: String,
        status: u16,
        body: String,
    },
    TooLarge {
        url: String,
    },
    Decode {
        url: String,
        reason: String,
    },
    Invalid(String),
}

impl std::fmt::Display for VenueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreachable { url, reason } => write!(f, "{url}: could not connect ({reason})"),
            Self::Status { url, status, body } => write!(f, "{url}: HTTP {status}: {body}"),
            Self::TooLarge { url } => write!(f, "{url}: response larger than {MAX_BODY} bytes"),
            Self::Decode { url, reason } => write!(f, "{url}: unexpected response: {reason}"),
            Self::Invalid(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for VenueError {}

impl VenueError {
    fn retryable(&self) -> bool {
        match self {
            VenueError::Unreachable { .. } => true,
            VenueError::Status { status, .. } => *status == 429 || *status >= 500,
            _ => false,
        }
    }
}

/// API keys in use, so that no error message can carry one (a server may echo a rejected
/// key back in its response).
static SECRETS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Registers a secret to be kept out of every error message.
pub fn keep_secret(secret: &str) {
    let secret = secret.trim();
    // Too short to be a key, and redacting it would garble ordinary text.
    if secret.len() < 8 {
        return;
    }
    let mut secrets = SECRETS.lock().unwrap_or_else(|e| e.into_inner());
    if !secrets.iter().any(|s| s == secret) {
        secrets.push(secret.to_string());
    }
}

/// `text` made fit for an error message: registered secrets removed, and anything a
/// terminal would act on dropped.
pub fn presentable(text: &str) -> String {
    let mut text = crate::safe_text(text);
    for secret in SECRETS.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        text = text.replace(secret.as_str(), "[redacted]");
    }
    text
}

/// Whether credentials for `official` may be sent to `base`: the same origin, or this
/// machine (for tests against a local stand-in).
pub fn may_receive_key(base: &str, official: &str) -> bool {
    let origin = |url: &str| {
        let url = reqwest::Url::parse(url).ok()?;
        Some((
            url.scheme().to_string(),
            url.host_str()?.to_string(),
            url.port_or_known_default(),
        ))
    };
    let (Some(base), Some(official)) = (origin(base), origin(official)) else {
        return false;
    };
    base == official || matches!(base.1.as_str(), "localhost" | "127.0.0.1" | "[::1]")
}

pub fn client(headers: HeaderMap) -> Result<reqwest::Client, VenueError> {
    reqwest::Client::builder()
        .user_agent(concat!("arbscope/", env!("CARGO_PKG_VERSION")))
        .default_headers(headers)
        // API keys travel in custom headers, which a redirect would carry to wherever it
        // points. No venue endpoint used here redirects, so one that does is an error.
        .redirect(reqwest::redirect::Policy::none())
        .timeout(TIMEOUT)
        .connect_timeout(CONNECT_TIMEOUT)
        .build()
        .map_err(|e| VenueError::Invalid(format!("http client: {e}")))
}

/// Whether a venue-supplied identifier may be placed in a URL path: letters, digits, `-`,
/// `_` and single dots only. Anything else could name a different resource than the one the
/// identifier came with.
pub fn path_segment(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 200
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && !id.starts_with('.')
        && !id.contains("..")
}

fn checked_segment(id: &str) -> Result<&str, VenueError> {
    if path_segment(id) {
        Ok(id)
    } else {
        Err(VenueError::Invalid(presentable(&format!(
            "{id:?} is not a usable market identifier"
        ))))
    }
}

/// `id`, if it may be placed in a URL path.
pub fn segment(id: &str) -> Result<&str, VenueError> {
    checked_segment(id)
}

/// A token bucket: `burst` requests at once, refilled at `per_minute`.
pub struct Budget {
    per_sec: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl Budget {
    pub fn per_minute(per_minute: u32, burst: u32) -> Self {
        let burst = f64::from(burst.max(1));
        Self {
            per_sec: f64::from(per_minute.max(1)) / 60.0,
            burst,
            state: Mutex::new((burst, Instant::now())),
        }
    }

    /// Waits until a request may be sent. Callers queue in arrival order.
    pub async fn acquire(&self) {
        let mut state = self.state.lock().await;
        let (tokens, last) = *state;
        let now = Instant::now();
        let tokens =
            (tokens + now.duration_since(last).as_secs_f64() * self.per_sec).min(self.burst);
        if tokens >= 1.0 {
            *state = (tokens - 1.0, now);
            return;
        }
        let wait = Duration::from_secs_f64((1.0 - tokens) / self.per_sec);
        tokio::time::sleep(wait).await;
        *state = (0.0, Instant::now());
    }
}

/// Sends the request built by `build` and decodes a JSON body, retrying rate limits, server
/// errors and connection failures with backoff. `url` is for error messages only.
pub async fn json<T: DeserializeOwned>(
    budget: &Budget,
    url: &str,
    build: impl Fn() -> RequestBuilder,
) -> Result<T, VenueError> {
    let mut attempt = 0;
    loop {
        budget.acquire().await;
        match once(url, build()).await {
            Ok(body) => {
                return serde_json::from_slice(&body).map_err(|e| VenueError::Decode {
                    url: url.to_string(),
                    reason: presentable(&e.to_string()),
                });
            }
            Err((e, retry_after)) if e.retryable() && attempt < RETRIES => {
                attempt += 1;
                let wait = retry_after
                    .unwrap_or(Duration::from_secs(1 << (attempt - 1)))
                    .min(MAX_BACKOFF);
                tracing::debug!("{e}; retry {attempt}/{RETRIES} in {wait:?}");
                tokio::time::sleep(wait).await;
            }
            Err((e, _)) => return Err(e),
        }
    }
}

async fn once(
    url: &str,
    request: RequestBuilder,
) -> Result<Vec<u8>, (VenueError, Option<Duration>)> {
    let unreachable = |e: reqwest::Error| {
        // `without_url` keeps query strings out of messages.
        let reason = if e.is_timeout() {
            "timed out".to_string()
        } else {
            presentable(&e.without_url().to_string())
        };
        (
            VenueError::Unreachable {
                url: url.to_string(),
                reason,
            },
            None,
        )
    };
    let mut response = request.send().await.map_err(unreachable)?;
    let status = response.status();
    let retry_after = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_secs);
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(unreachable)? {
        if body.len() + chunk.len() > MAX_BODY {
            return Err((
                VenueError::TooLarge {
                    url: url.to_string(),
                },
                None,
            ));
        }
        body.extend_from_slice(&chunk);
    }
    if status != StatusCode::OK {
        let text: String = String::from_utf8_lossy(&body).chars().take(300).collect();
        let text = presentable(&text);
        return Err((
            VenueError::Status {
                url: url.to_string(),
                status: status.as_u16(),
                body: text,
            },
            retry_after,
        ));
    }
    Ok(body)
}

#[cfg(test)]
mod safety_tests {
    use super::*;

    #[test]
    fn keys_go_only_to_the_venue_or_this_machine() {
        let official = "https://api.predict.fun/v1";
        assert!(may_receive_key("https://api.predict.fun/v1/", official));
        assert!(may_receive_key("http://127.0.0.1:8080/v1", official));
        assert!(may_receive_key("http://localhost:1/x", official));
        assert!(!may_receive_key(
            "https://api.predict.fun.example.com/v1",
            official
        ));
        assert!(!may_receive_key("http://api.predict.fun/v1", official));
        assert!(!may_receive_key(
            "https://api.predict.fun:8443/v1",
            official
        ));
        assert!(!may_receive_key("not a url", official));
    }

    #[test]
    fn error_text_carries_no_key_and_no_escape_sequence() {
        keep_secret("  sk-test-0123456789abcdef ");
        keep_secret("short");
        let echoed = "invalid key sk-test-0123456789abcdef\u{1b}[2J for short";
        assert_eq!(presentable(echoed), "invalid key [redacted][2J for short");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn budget_allows_a_burst_then_paces() {
        let budget = Budget::per_minute(60, 3);
        let start = Instant::now();
        for _ in 0..3 {
            budget.acquire().await;
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
        budget.acquire().await;
        budget.acquire().await;
        let waited = start.elapsed();
        assert!(waited >= Duration::from_secs(2) && waited < Duration::from_millis(2100));
    }
}
