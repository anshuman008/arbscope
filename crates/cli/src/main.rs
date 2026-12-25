//! arbscope: a read-only scanner for price gaps between prediction markets.

mod state;
mod tui;

use std::io::{BufRead, BufReader, IsTerminal, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arbscope_core::settlement::Coupling;
use arbscope_engine::engine::{CAPTURE_SCHEMA, CaptureHeader, Config, Engine, Event, Stamped};
use arbscope_engine::log::EventLog;
use arbscope_engine::matcher::{self, Flag, Pair, Policy};
use arbscope_engine::registry::{self, Entry, RegistryFile};
use arbscope_engine::scan::{Finding, Funnel, Options, Report, Scanner};
use arbscope_engine::store::Millis;
use arbscope_engine::watch::{self, Capture, Health, Sink, Status, StreamOptions, WatchOptions};
use arbscope_venues::limitless::{self, Limitless};
use arbscope_venues::opinion::{self, Opinion};
use arbscope_venues::polymarket::{self, Polymarket};
use arbscope_venues::predict::{self, Predict};
use arbscope_venues::world::{self, World};
use arbscope_venues::{
    Listing, Terms, VenueId, limitless_stream, polymarket_stream, predict_stream,
};
use clap::{Args, Parser, Subcommand};
use comfy_table::presets::UTF8_BORDERS_ONLY;
use comfy_table::{Cell, CellAlignment, ContentArrangement, Table};
use jiff::Timestamp;
use rust_decimal::Decimal;
use state::Published;

/// `watch` runs for days and replaces a large set of pairs every few minutes. The system
/// allocator on Linux kept what each replacement freed (measured: about 50 MB more resident
/// memory per rediscovery of 7,000 pairs, four in a row); with this one it returns to the
/// same resting level.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const WIDTH: u16 = 100;

#[derive(Parser)]
#[command(version, about, max_term_width = 100)]
struct Cli {
    #[command(flatten)]
    venues: VenueArgs,
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct VenueArgs {
    /// Predict.fun API key (self-serve in its developer console).
    #[arg(long, env = "PREDICT_API_KEY", hide_env_values = true, global = true)]
    predict_api_key: Option<String>,
    /// Opinion API key. Optional: without one Opinion is read at a lower rate.
    #[arg(long, env = "OPINION_API_KEY", hide_env_values = true, global = true)]
    opinion_api_key: Option<String>,
    /// Leave Opinion out: its reviewed pairs are not read and the venue is not contacted.
    #[arg(long, env = "ARBSCOPE_NO_OPINION", global = true)]
    no_opinion: bool,
    /// World API key (requested from World). Without one World is left out.
    #[arg(long, env = "WORLD_API_KEY", hide_env_values = true, global = true)]
    world_api_key: Option<String>,
    /// Leave Limitless out: the venue is not contacted.
    #[arg(long, env = "ARBSCOPE_NO_LIMITLESS", global = true)]
    no_limitless: bool,
    /// Leave World out even when a key is set.
    #[arg(long, env = "ARBSCOPE_NO_WORLD", global = true)]
    no_world: bool,
    /// Directory of reviewed pairs (`*.toml`).
    #[arg(
        long,
        env = "ARBSCOPE_REGISTRY",
        default_value = "registry",
        global = true
    )]
    registry: PathBuf,
    #[arg(long, env = "ARBSCOPE_OPINION_URL", default_value = opinion::BASE, global = true, hide = true)]
    opinion_url: String,
    #[arg(long, env = "ARBSCOPE_PREDICT_URL", default_value = predict::BASE, global = true, hide = true)]
    predict_url: String,
    #[arg(long, env = "ARBSCOPE_LIMITLESS_URL", default_value = limitless::BASE, global = true, hide = true)]
    limitless_url: String,
    #[arg(long, env = "ARBSCOPE_WORLD_URL", default_value = world::BASE, global = true, hide = true)]
    world_url: String,
    #[arg(long, env = "ARBSCOPE_GAMMA_URL", default_value = polymarket::GAMMA, global = true, hide = true)]
    gamma_url: String,
    #[arg(long, env = "ARBSCOPE_CLOB_URL", default_value = polymarket::CLOB, global = true, hide = true)]
    clob_url: String,
    #[arg(long, env = "ARBSCOPE_POLYMARKET_WS", default_value = polymarket_stream::WS_URL, global = true, hide = true)]
    polymarket_ws: String,
    #[arg(long, env = "ARBSCOPE_PREDICT_WS", default_value = predict_stream::WS_URL, global = true, hide = true)]
    predict_ws: String,
    #[arg(long, env = "ARBSCOPE_LIMITLESS_WS", default_value = limitless_stream::WS_URL, global = true, hide = true)]
    limitless_ws: String,
}

#[derive(Subcommand)]
enum Command {
    /// Price every matched pair once and report what survives a second look.
    Scan(ScanArgs),
    /// List the matched pairs and why the rest were left out.
    Pairs(PairsArgs),
    /// Show everything known about one pair: rules, outcome mapping, order terms.
    Verify(VerifyArgs),
    /// Keep pricing every pair and report gaps as they open, are confirmed and close.
    Watch(WatchArgs),
    /// Re-run a capture made by `watch --capture` and print the same timeline.
    Replay {
        capture: PathBuf,
        /// Print events as JSON lines.
        #[arg(long)]
        json: bool,
    },
    /// Check that each venue can be reached.
    Doctor,
}

#[derive(Clone, Copy)]
enum StreamCount {
    All,
    Top(usize),
}

impl std::str::FromStr for StreamCount {
    type Err = &'static str;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "all" => Ok(Self::All),
            _ => s
                .parse()
                .map(Self::Top)
                .map_err(|_| "expected a non-negative count or all"),
        }
    }
}

#[derive(Args)]
struct WatchArgs {
    #[command(flatten)]
    discovery: DiscoveryArgs,
    /// Smallest profit to report.
    #[arg(long, default_value = "0.01")]
    min_profit: Decimal,
    /// Cap on capital per result, fees included.
    #[arg(long)]
    max_capital: Option<Decimal>,
    /// Do not price two books observed further apart than this.
    #[arg(long, default_value_t = 3_000)]
    max_skew_ms: u64,
    /// Stop using a book this long after it was last observed.
    #[arg(long, default_value_t = 90)]
    max_age_s: u64,
    /// Rebuild the set of pairs this often.
    #[arg(long, default_value_t = 15)]
    rediscover_min: u64,
    /// Stream the nearest N Predict.fun pairs, 0 for polling, or all for all supported pairs including Limitless.
    #[arg(long, default_value = "100")]
    stream_pairs: StreamCount,
    /// Listings per WebSocket (1–100). Each Polymarket listing has two tokens.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u8).range(1..=100))]
    stream_shard_size: u8,
    /// Print events as JSON lines.
    #[arg(long)]
    json: bool,
    /// Print a line per event instead of the full-screen view.
    #[arg(long)]
    plain: bool,
    /// Record every input to this file so the run can be replayed.
    #[arg(long)]
    capture: Option<PathBuf>,
    /// Append every event, and the run's health once a minute, to this file as JSON lines.
    #[arg(long)]
    log: Option<PathBuf>,
    /// Keep the live state in this file as JSON, rewritten about once a second, for a
    /// display other than this terminal to read.
    #[arg(long)]
    state: Option<PathBuf>,
}

#[derive(Args)]
struct VerifyArgs {
    /// The market to check: `predict:<id>`, `opinion:<id>`, `limitless:<slug>` or
    /// `world:<ticker>` (a bare id means Predict.fun).
    listing: String,
    /// The Polymarket market to compare with: a condition id (`0x…`), a Gamma id or a market
    /// slug. Not needed where the venue names its mirror, for a recurring price window, or
    /// for a pair already in the registry.
    polymarket: Option<String>,
    /// The Opinion event the market is an outcome of (its rules live there).
    #[arg(long)]
    event: Option<String>,
    /// Print a registry entry for this pair, to be reviewed and added under `registry/`.
    #[arg(long, requires = "reviewer")]
    propose: bool,
    /// Who reviewed the pair, for the proposed entry.
    #[arg(long)]
    reviewer: Option<String>,
}

#[derive(Args)]
struct DiscoveryArgs {
    /// Read at most this many Predict.fun markets, busiest first.
    #[arg(long, default_value_t = 25_000)]
    max_markets: usize,
    /// Also price outcomes of negative-risk events (flag NR).
    #[arg(long)]
    include_neg_risk: bool,
    /// Also price markets where a venue holds taker orders before matching (flag DLY).
    #[arg(long)]
    include_delayed: bool,
}

impl DiscoveryArgs {
    fn policy(&self) -> Policy {
        Policy {
            include_neg_risk: self.include_neg_risk,
            include_delayed: self.include_delayed,
        }
    }
}

#[derive(Args)]
struct ScanArgs {
    #[command(flatten)]
    discovery: DiscoveryArgs,
    /// Smallest profit to report.
    #[arg(long, default_value = "0.01")]
    min_profit: Decimal,
    /// Cap on capital per result, fees included.
    #[arg(long)]
    max_capital: Option<Decimal>,
    /// Do not price two books that arrived further apart than this.
    #[arg(long, default_value_t = 3_000)]
    max_skew_ms: i64,
    /// Recheck at most this many results.
    #[arg(long, default_value_t = 40)]
    max_confirmations: usize,
    /// Print results as JSON instead of a table.
    #[arg(long)]
    json: bool,
    /// Append every step, with the books behind each result, to this JSONL file.
    #[arg(long)]
    log: Option<PathBuf>,
}

#[derive(Args)]
struct PairsArgs {
    #[command(flatten)]
    discovery: DiscoveryArgs,
    /// List each market that was left out, with the reason.
    #[arg(long)]
    rejected: bool,
    #[arg(long)]
    json: bool,
}

// Minimal replacements for anyhow, dotenvy and tracing-subscriber: the handful of
// behaviours this binary uses, without the dependency weight.

struct Failure(String);

impl std::fmt::Debug for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failure {}

type Result<T, E = Box<dyn std::error::Error + Send + Sync>> = std::result::Result<T, E>;

trait Context<T> {
    fn context<C: std::fmt::Display>(self, context: C) -> Result<T>;
    fn with_context<F, C>(self, f: F) -> Result<T>
    where
        F: FnOnce() -> C,
        C: std::fmt::Display;
}

impl<T, E> Context<T> for std::result::Result<T, E>
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn context<C: std::fmt::Display>(self, context: C) -> Result<T> {
        self.map_err(|e| {
            Box::new(Failure(format!("{context}: {e}"))) as Box<dyn std::error::Error + Send + Sync>
        })
    }

    fn with_context<F, C>(self, f: F) -> Result<T>
    where
        F: FnOnce() -> C,
        C: std::fmt::Display,
    {
        self.map_err(|e| {
            Box::new(Failure(format!("{}: {e}", f()))) as Box<dyn std::error::Error + Send + Sync>
        })
    }
}

impl<T> Context<T> for Option<T> {
    fn context<C: std::fmt::Display>(self, context: C) -> Result<T> {
        self.ok_or_else(move || {
            Box::new(Failure(context.to_string())) as Box<dyn std::error::Error + Send + Sync>
        })
    }

    fn with_context<F, C>(self, f: F) -> Result<T>
    where
        F: FnOnce() -> C,
        C: std::fmt::Display,
    {
        self.ok_or_else(move || {
            Box::new(Failure(f().to_string())) as Box<dyn std::error::Error + Send + Sync>
        })
    }
}

macro_rules! bail {
    ($($arg:tt)*) => {
        return Err(Box::new(Failure(format!($($arg)*))))
    };
}

type DotEnv = std::collections::HashMap<String, String>;

/// Reads the nearest `.env` searching upward from the working directory. A missing file is
/// an empty map; a malformed one reports only a fixed reason, never line contents (a line
/// may hold a key). Variables are merged into the parsed CLI in [`apply_dotenv`] rather
/// than set in the process environment.
fn load_dotenv() -> std::result::Result<DotEnv, &'static str> {
    let mut dir = std::env::current_dir().map_err(|_| "it could not be read")?;
    loop {
        let candidate = dir.join(".env");
        if candidate.is_file() {
            let text = std::fs::read_to_string(&candidate).map_err(|_| "it could not be read")?;
            return parse_dotenv(&text);
        }
        if !dir.pop() {
            return Ok(DotEnv::new());
        }
    }
}

fn parse_dotenv(text: &str) -> std::result::Result<DotEnv, &'static str> {
    let mut out = DotEnv::new();
    for raw in text.trim_start_matches('\u{feff}').lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim_start();
        let Some((key, value)) = line.split_once('=') else {
            return Err("a line is not KEY=value");
        };
        let key = key.trim();
        let valid = !key.is_empty()
            && key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            && !key.chars().next().is_some_and(|c| c.is_ascii_digit());
        if !valid {
            return Err("a line is not KEY=value");
        }
        let value = value.trim();
        let value = if let Some(rest) = value.strip_prefix('"') {
            let mut parsed = String::new();
            let mut chars = rest.chars();
            let mut closed = false;
            while let Some(c) = chars.next() {
                match c {
                    '"' => {
                        closed = true;
                        break;
                    }
                    '\\' => match chars.next() {
                        Some('n') => parsed.push('\n'),
                        Some('r') => parsed.push('\r'),
                        Some('t') => parsed.push('\t'),
                        Some(other) => parsed.push(other),
                        None => return Err("it could not be parsed"),
                    },
                    other => parsed.push(other),
                }
            }
            if !closed {
                return Err("it could not be parsed");
            }
            parsed
        } else if let Some(rest) = value.strip_prefix('\'') {
            match rest.find('\'') {
                Some(end) => rest[..end].to_string(),
                None => return Err("it could not be parsed"),
            }
        } else {
            let end = value.find(" #").unwrap_or(value.len());
            value[..end].trim_end().to_string()
        };
        out.insert(key.to_string(), value);
    }
    Ok(out)
}

/// Fills CLI fields clap would have taken from the environment, from the `.env` map.
/// Process environment (already applied by clap) always wins; command-line values win
/// over both. Setting values in the process environment is not possible here:
/// `std::env::set_var` is unsafe in edition 2024 and this workspace forbids unsafe code.
fn apply_dotenv(cli: &mut Cli, dotenv: &DotEnv) {
    let from_file = |key: &str| {
        dotenv
            .get(key)
            .filter(|_| std::env::var_os(key).is_none())
            .cloned()
    };
    if cli.venues.predict_api_key.is_none() {
        cli.venues.predict_api_key = from_file("PREDICT_API_KEY");
    }
    if cli.venues.opinion_api_key.is_none() {
        cli.venues.opinion_api_key = from_file("OPINION_API_KEY");
    }
    if cli.venues.world_api_key.is_none() {
        cli.venues.world_api_key = from_file("WORLD_API_KEY");
    }
    let adopt_bool = |slot: &mut bool, key: &str| {
        if let Some(value) = from_file(key) {
            *slot = parse_dotenv_bool(&value).unwrap_or(*slot);
        }
    };
    adopt_bool(&mut cli.venues.no_opinion, "ARBSCOPE_NO_OPINION");
    adopt_bool(&mut cli.venues.no_limitless, "ARBSCOPE_NO_LIMITLESS");
    adopt_bool(&mut cli.venues.no_world, "ARBSCOPE_NO_WORLD");
    let adopt = |slot: &mut String, default: &str, key: &str| {
        if *slot == default
            && let Some(value) = from_file(key)
        {
            *slot = value;
        }
    };
    adopt(
        &mut cli.venues.opinion_url,
        opinion::BASE,
        "ARBSCOPE_OPINION_URL",
    );
    adopt(
        &mut cli.venues.predict_url,
        predict::BASE,
        "ARBSCOPE_PREDICT_URL",
    );
    adopt(
        &mut cli.venues.limitless_url,
        limitless::BASE,
        "ARBSCOPE_LIMITLESS_URL",
    );
    adopt(&mut cli.venues.world_url, world::BASE, "ARBSCOPE_WORLD_URL");
    adopt(
        &mut cli.venues.gamma_url,
        polymarket::GAMMA,
        "ARBSCOPE_GAMMA_URL",
    );
    adopt(
        &mut cli.venues.clob_url,
        polymarket::CLOB,
        "ARBSCOPE_CLOB_URL",
    );
    adopt(
        &mut cli.venues.polymarket_ws,
        polymarket_stream::WS_URL,
        "ARBSCOPE_POLYMARKET_WS",
    );
    adopt(
        &mut cli.venues.predict_ws,
        predict_stream::WS_URL,
        "ARBSCOPE_PREDICT_WS",
    );
    adopt(
        &mut cli.venues.limitless_ws,
        limitless_stream::WS_URL,
        "ARBSCOPE_LIMITLESS_WS",
    );
    if cli.venues.registry == Path::new("registry")
        && let Some(value) = from_file("ARBSCOPE_REGISTRY")
    {
        cli.venues.registry = PathBuf::from(value);
    }
}

fn parse_dotenv_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

/// A `tracing` subscriber printing `LEVEL target: message fields` to stderr, filtered by
/// the `ARBSCOPE_LOG` spec (a bare level, or comma-separated `target=level` directives;
/// a bare target means its maximum). An unrecognised spec falls back to `warn`.
struct LogSubscriber {
    default: tracing::level_filters::LevelFilter,
    directives: Vec<(String, tracing::level_filters::LevelFilter)>,
}

impl LogSubscriber {
    fn from_filter(spec: &str) -> Self {
        use tracing::level_filters::LevelFilter;
        let warn = Self {
            default: LevelFilter::WARN,
            directives: Vec::new(),
        };
        let mut subscriber = warn;
        for part in spec.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            if let Some(level) = parse_level(part) {
                subscriber.default = level;
            } else if let Some((target, level)) = part.split_once('=') {
                match parse_level(level.trim()) {
                    Some(level) => subscriber
                        .directives
                        .push((target.trim().to_string(), level)),
                    None => return Self::from_filter("warn"),
                }
            } else {
                subscriber
                    .directives
                    .push((part.to_string(), LevelFilter::TRACE));
            }
        }
        subscriber
    }

    fn level_for(&self, target: &str) -> tracing::level_filters::LevelFilter {
        let mut best: Option<(usize, tracing::level_filters::LevelFilter)> = None;
        for (prefix, level) in &self.directives {
            if target.starts_with(prefix.as_str()) && best.is_none_or(|(len, _)| prefix.len() > len)
            {
                best = Some((prefix.len(), *level));
            }
        }
        best.map_or(self.default, |(_, level)| level)
    }
}

fn parse_level(text: &str) -> Option<tracing::level_filters::LevelFilter> {
    use tracing::level_filters::LevelFilter;
    match text.trim().to_ascii_lowercase().as_str() {
        "off" => Some(LevelFilter::OFF),
        "error" => Some(LevelFilter::ERROR),
        "warn" => Some(LevelFilter::WARN),
        "info" => Some(LevelFilter::INFO),
        "debug" => Some(LevelFilter::DEBUG),
        "trace" => Some(LevelFilter::TRACE),
        _ => None,
    }
}

impl tracing::Subscriber for LogSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        tracing::level_filters::LevelFilter::from(*metadata.level())
            <= self.level_for(metadata.target())
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(Vec<(String, String)>);

        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0
                    .push((field.name().to_string(), format!("{value:?}")));
            }

            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.push((field.name().to_string(), value.to_string()));
            }

            fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
                self.0.push((field.name().to_string(), value.to_string()));
            }

            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                self.0.push((field.name().to_string(), value.to_string()));
            }

            fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
                self.0.push((field.name().to_string(), value.to_string()));
            }

            fn record_f64(&mut self, field: &tracing::field::Field, value: f64) {
                self.0.push((field.name().to_string(), value.to_string()));
            }

            fn record_error(
                &mut self,
                field: &tracing::field::Field,
                value: &(dyn std::error::Error + 'static),
            ) {
                self.0.push((field.name().to_string(), value.to_string()));
            }
        }

        let mut fields = Fields(Vec::new());
        event.record(&mut fields);
        let mut message = String::new();
        let mut rest = Vec::new();
        for (name, value) in fields.0 {
            if name == "message" {
                message = value;
            } else {
                rest.push(format!("{name}={value}"));
            }
        }
        let metadata = event.metadata();
        if rest.is_empty() {
            eprintln!("{} {}: {}", metadata.level(), metadata.target(), message);
        } else {
            eprintln!(
                "{} {}: {} {}",
                metadata.level(),
                metadata.target(),
                message,
                rest.join(" ")
            );
        }
    }
}

fn init_logging(dotenv: &DotEnv) {
    let spec = std::env::var("ARBSCOPE_LOG")
        .ok()
        .or_else(|| dotenv.get("ARBSCOPE_LOG").cloned())
        .unwrap_or_else(|| "warn".to_string());
    let _ = tracing::subscriber::set_global_default(LogSubscriber::from_filter(&spec));
}

#[tokio::main]
async fn main() -> Result<()> {
    // A missing .env is normal; a malformed one is worth knowing about.
    let dotenv = match load_dotenv() {
        Ok(map) => map,
        Err(why) => {
            eprintln!("warning: .env not loaded: {why}");
            DotEnv::new()
        }
    };
    init_logging(&dotenv);
    // Both WebSocket clients use rustls; pick its crypto provider once, up front.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut cli = Cli::parse();
    apply_dotenv(&mut cli, &dotenv);
    match cli.command {
        Command::Scan(args) => scan(&cli.venues, args).await,
        Command::Pairs(args) => pairs(&cli.venues, args).await,
        Command::Verify(args) => verify(&cli.venues, args).await,
        Command::Watch(args) => watch_command(&cli.venues, args).await,
        Command::Replay { capture, json } => replay(&capture, json),
        Command::Doctor => doctor(&cli.venues).await,
    }
}

fn predict_key(venues: &VenueArgs) -> Option<&str> {
    venues
        .predict_api_key
        .as_deref()
        .map(str::trim)
        .filter(|k| !k.is_empty())
}

fn limitless_client(venues: &VenueArgs) -> Result<Option<Limitless>> {
    if venues.no_limitless {
        return Ok(None);
    }
    Ok(Some(Limitless::new(&venues.limitless_url)?))
}

fn world_client(venues: &VenueArgs) -> Result<Option<World>> {
    let key = venues
        .world_api_key
        .as_deref()
        .map(str::trim)
        .filter(|k| !k.is_empty());
    match key {
        Some(key) if !venues.no_world => Ok(Some(World::new(key, &venues.world_url)?)),
        _ => Ok(None),
    }
}

fn scanner(venues: &VenueArgs) -> Result<Scanner> {
    let predict = predict_key(venues)
        .map(|key| Predict::with_base(key, &venues.predict_url))
        .transpose()?;
    let mut registry = registry::load_dir(&venues.registry)?;
    if venues.no_opinion {
        registry.retain(|entry| entry.venue != VenueId::Opinion);
    }
    let limitless = limitless_client(venues)?;
    let world = world_client(venues)?;
    registry.retain(|entry| match entry.venue {
        VenueId::Limitless => limitless.is_some(),
        VenueId::World => world.is_some(),
        _ => true,
    });
    if predict.is_none() && limitless.is_none() && world.is_none() && registry.is_empty() {
        bail!(
            "nothing to look at: set PREDICT_API_KEY (in the environment or a .env file) for \
             Predict.fun pairs, or add reviewed pairs under {}/",
            venues.registry.display()
        );
    }
    if predict.is_none() {
        eprintln!("note: PREDICT_API_KEY is not set, so Predict.fun pairs are left out");
    }
    Ok(Scanner {
        polymarket: Polymarket::with_bases(&venues.gamma_url, &venues.clob_url)?,
        predict,
        opinion: Opinion::new(venues.opinion_api_key.as_deref(), &venues.opinion_url)?,
        limitless,
        world,
        registry,
    })
}

async fn scan(venues: &VenueArgs, args: ScanArgs) -> Result<()> {
    let scanner = scanner(venues)?;
    let options = Options {
        policy: args.discovery.policy(),
        max_markets: args.discovery.max_markets,
        max_capital: args.max_capital,
        min_profit: args.min_profit,
        max_skew_ms: args.max_skew_ms,
        max_confirmations: args.max_confirmations,
    };
    let mut log = match &args.log {
        Some(path) => EventLog::append(path).with_context(|| format!("open {}", path.display()))?,
        None => EventLog::disabled(),
    };
    let started = Instant::now();
    let report = scanner.scan(&options, &mut log).await?;
    if args.json {
        let out = serde_json::json!({
            "funnel": report.funnel,
            "findings": report.findings,
            "unconfirmed": report.unconfirmed,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    print_findings(&report);
    print_funnel(&report.funnel);
    println!("\nScan took {:.1}s.", started.elapsed().as_secs_f64());
    Ok(())
}

fn table(header: &[&str]) -> Table {
    let mut table = Table::new();
    table
        .load_style(UTF8_BORDERS_ONLY)
        .set_content_arrangement(ContentArrangement::Dynamic)
        .set_width(WIDTH)
        .set_header(header.iter().map(Cell::new));
    table
}

fn right(text: String) -> Cell {
    Cell::new(text).set_alignment(CellAlignment::Right)
}

/// Text cut to `max` characters for display. Adapters already make venue text safe where a
/// listing is built; it is done again here because this is the last stop before a terminal.
fn clean(text: &str, max: usize) -> String {
    let safe = arbscope_venues::safe_text(text);
    let mut out: String = safe.chars().take(max).collect();
    if safe.chars().count() > max {
        out.pop();
        out.push('…');
    }
    out
}

fn clip(text: &str, max: usize) -> String {
    clean(text, max)
}

fn flags(pair: &Pair) -> String {
    let mut out = vec![match pair.coupling {
        Coupling::SharedDecision => "SD",
        Coupling::EquivalentRules => "ER",
    }];
    for flag in &pair.flags {
        out.push(match flag {
            Flag::NegRisk => "NR",
            Flag::TakerDelay => "DLY",
            Flag::Window => "WIN",
            Flag::Indicative => "IND",
        });
    }
    out.join(" ")
}

fn print_findings(report: &Report) {
    if report.findings.is_empty() {
        println!("No pair shows a profit after fees that survives a second look.");
    } else {
        let mut t = table(&["Market", "Buy", "Sets", "Capital", "Profit", "ROI", "Flags"]);
        for f in &report.findings {
            t.add_row(vec![
                Cell::new(clip(&f.pair.a.title, 38)),
                Cell::new(buy(f)),
                right(f.sizing.sets.round_dp(2).to_string()),
                right(format!("{:.2}", f.sizing.capital)),
                right(format!("{:.2}", f.sizing.profit)),
                right(format!("{:.2}%", f.sizing.roi() * Decimal::ONE_HUNDRED)),
                Cell::new(flags(&f.pair)),
            ]);
        }
        println!("{t}");
        println!(
            "Profit is conditional: both orders must fill in full at the shown limits, both \
             markets must\nsettle the same way, and both collaterals are counted at 1.00. \
             Results are not additive.\nER: settled separately under identical rules \
             (resolution risk).  NR: negative-risk event.\nDLY: a venue holds taker orders \
             before matching."
        );
    }
    if report.unconfirmed > 0 {
        println!(
            "{} more results were seen but not rechecked (raise --max-confirmations).",
            report.unconfirmed
        );
    }
}

fn buy(f: &Finding) -> String {
    format!(
        "{} {} ≤{}\n{} {} ≤{}",
        f.pair.a.venue.short(),
        clip(&f.pair.a.outcomes[f.buy_a], 12),
        f.sizing.leg_a.limit_price.normalize(),
        f.pair.b.venue.short(),
        clip(&f.pair.b.outcomes[f.buy_b], 12),
        f.sizing.leg_b.limit_price.normalize(),
    )
}

fn print_funnel(funnel: &Funnel) {
    println!("\nCoverage");
    println!(
        "  Predict.fun open markets read   {:>6}",
        funnel.predict_open
    );
    println!("  not a Polymarket mirror         {:>6}", funnel.no_mirror);
    println!(
        "  Limitless open markets read     {:>6}",
        funnel.limitless_open
    );
    println!(
        "  not a Polymarket mirror         {:>6}",
        funnel.limitless_no_mirror
    );
    println!("  World open markets read         {:>6}", funnel.world_open);
    println!(
        "  not a recurring price window    {:>6}",
        funnel.world_no_window
    );
    println!(
        "  reviewed pairs in the registry  {:>6}",
        funnel.registry_entries
    );
    for (reason, count) in &funnel.rejected {
        println!("  left out: {reason:<22}{count:>6}");
    }
    println!("  paired                          {:>6}", funnel.paired);
    for (reason, count) in &funnel.unpriced {
        println!("  not priced: {reason:<20}{count:>6}");
    }
    println!("  priced                          {:>6}", funnel.priced);
    println!("  profit on first look            {:>6}", funnel.observed);
    println!("  rechecked                       {:>6}", funnel.rechecked);
    println!("  confirmed                       {:>6}", funnel.confirmed);
}

/// Prints the timeline of a run, live or replayed.
struct Timeline {
    json: bool,
    /// Live runs show the time of day; replays show time since the run began.
    wall_clock: bool,
    opened: u64,
    confirmed: u64,
    closed: u64,
}

impl Timeline {
    fn new(json: bool, wall_clock: bool) -> Self {
        Self {
            json,
            wall_clock,
            opened: 0,
            confirmed: 0,
            closed: 0,
        }
    }

    fn stamp(&self, at: Millis) -> String {
        if self.wall_clock {
            jiff::Zoned::now().strftime("%H:%M:%S").to_string()
        } else {
            let secs = at / 1_000;
            format!(
                "+{:02}:{:02}:{:02}",
                secs / 3_600,
                secs / 60 % 60,
                secs % 60
            )
        }
    }
}

fn money(sizing: &arbscope_core::sizing::Sizing) -> String {
    format!(
        "{:>8.2} on {:>9.2} ({:.2}%)",
        sizing.profit,
        sizing.capital,
        sizing.roi() * Decimal::ONE_HUNDRED
    )
}

impl Sink for Timeline {
    fn events(&mut self, engine: &Engine, at: Millis, events: &[Event]) {
        for event in events {
            match event {
                Event::Opened { .. } => self.opened += 1,
                Event::Revalidated { .. } => self.confirmed += 1,
                Event::Closed { .. } => self.closed += 1,
                Event::Changed { .. } => {}
            }
            if self.json {
                let line = serde_json::json!({ "at_ms": at, "event": event });
                println!("{line}");
                continue;
            }
            let (track, text) = match event {
                Event::Opened { track, sizing } => (track, format!("OPEN     {}", money(sizing))),
                Event::Revalidated { track, sizing } => {
                    (track, format!("CONFIRM  {}", money(sizing)))
                }
                // Size changes are in the JSON output; printing each would drown the rest.
                Event::Changed { .. } => continue,
                Event::Closed {
                    track,
                    reason,
                    open_for_ms,
                    revalidated,
                    last,
                } => (
                    track,
                    format!(
                        "CLOSE    {:>8.2} after {:.1}s{}: {}",
                        last.profit,
                        *open_for_ms as f64 / 1_000.0,
                        if *revalidated {
                            ""
                        } else {
                            ", never confirmed"
                        },
                        clean(reason, 120),
                    ),
                ),
            };
            let what = match engine.pair_of(track) {
                Some(pair) => format!(
                    "{} {} + {} {}  {}  [{}]",
                    pair.a.venue.short(),
                    clip(&pair.a.outcomes[track.buy_a], 12),
                    pair.b.venue.short(),
                    clip(&pair.b.outcomes[track.buy_b], 12),
                    clip(&pair.a.title, 48),
                    flags(pair),
                ),
                None => format!("{} market {}", track.venue_b.name(), track.b),
            };
            println!("{} {text}  {what}", self.stamp(at));
        }
    }

    fn status(&mut self, status: Status) {
        if self.json {
            return;
        }
        eprintln!(
            "{} sweep {}: {} pairs, {} books live ({} streamed), {} open ({} confirmed), {:.1}s",
            self.stamp(0),
            status.sweep,
            status.pairs,
            status.live_books,
            status.streamed_books,
            status.open,
            status.revalidated,
            status.sweep_took.as_secs_f64(),
        );
    }
}

fn stream_options(venues: &VenueArgs, args: &WatchArgs) -> Option<StreamOptions> {
    let key = predict_key(venues);
    let pairs = match args.stream_pairs {
        StreamCount::Top(0) => return None,
        StreamCount::Top(_) if key.is_none() => return None,
        StreamCount::Top(n) => Some(n),
        StreamCount::All => None,
    };
    let limitless_url =
        (pairs.is_none() && !venues.no_limitless).then(|| venues.limitless_ws.clone());
    if key.is_none() && limitless_url.is_none() {
        return None;
    }
    Some(StreamOptions {
        pairs,
        shard_size: usize::from(args.stream_shard_size),
        polymarket_url: venues.polymarket_ws.clone(),
        predict_url: venues.predict_ws.clone(),
        predict_api_key: key.map(str::to_owned),
        limitless_url,
    })
}

async fn watch_command(venues: &VenueArgs, args: WatchArgs) -> Result<()> {
    let scanner = scanner(venues)?;
    let options = WatchOptions {
        config: Config {
            policy: args.discovery.policy(),
            max_capital: args.max_capital,
            min_profit: args.min_profit,
            max_skew_ms: args.max_skew_ms,
            max_age_ms: args.max_age_s.saturating_mul(1_000),
            ..Config::default()
        },
        max_markets: args.discovery.max_markets,
        rediscover_every: Duration::from_secs(args.rediscover_min.max(1) * 60),
        streams: stream_options(venues, &args),
    };
    let scanner = Arc::new(scanner);
    let mut capture = match &args.capture {
        Some(path) => Capture::create(path, &options.config)
            .with_context(|| format!("create {}", path.display()))?,
        None => Capture::disabled(),
    };
    let log = match &args.log {
        Some(path) => EventLog::append(path).with_context(|| format!("open {}", path.display()))?,
        None => EventLog::disabled(),
    };
    // The full-screen view needs a terminal on both ends.
    let full_screen = !args.json
        && !args.plain
        && std::io::stdout().is_terminal()
        && std::io::stdin().is_terminal();
    if full_screen {
        eprintln!("Reading both venues' listings (about a minute)...");
        let (sink, view, quit) = tui::start().context("start the full-screen view")?;
        let mut sink = Logged::new(Published::new(sink, args.state.clone()), log);
        let result = tokio::select! {
            result = watch::watch(scanner, &options, &mut capture, &mut sink) => result,
            _ = quit => Ok(()),
            _ = terminate() => Ok(()),
        };
        // Restore the terminal before anything else is printed.
        drop(view);
        capture.flush();
        return Ok(result?);
    }
    let timeline = Published::new(Timeline::new(args.json, true), args.state.clone());
    let mut timeline = Logged::new(timeline, log);
    if !args.json {
        eprintln!(
            "Watching. A gap is conditional on both orders filling and both markets settling \
             the same way.\nCONFIRM means both books were read again and it was still there. \
             Ctrl-C to stop.\nReading both venues' listings (about a minute)..."
        );
    }
    tokio::select! {
        result = watch::watch(scanner, &options, &mut capture, &mut timeline) => result?,
        _ = terminate() => {}
    }
    capture.flush();
    if !args.json {
        let totals = timeline.inner.inner();
        eprintln!(
            "\nStopped. {} opened, {} confirmed, {} closed.",
            totals.opened, totals.confirmed, totals.closed
        );
    }
    Ok(())
}

/// Passes everything on to another sink and keeps a durable record: each event with the
/// market it concerns, and the run's health once a minute.
struct Logged<S> {
    inner: S,
    log: EventLog,
    health_due: Millis,
}

impl<S> Logged<S> {
    fn new(inner: S, log: EventLog) -> Self {
        Self {
            inner,
            log,
            health_due: 0,
        }
    }
}

impl<S: Sink> Sink for Logged<S> {
    fn events(&mut self, engine: &Engine, at: Millis, events: &[Event]) {
        for event in events {
            let track = match event {
                Event::Opened { track, .. }
                | Event::Revalidated { track, .. }
                | Event::Changed { track, .. }
                | Event::Closed { track, .. } => track,
            };
            let title = engine.pair_of(track).map(|pair| pair.a.title.as_str());
            self.log.write(
                "track",
                &serde_json::json!({ "at_ms": at, "title": title, "event": event }),
            );
        }
        self.inner.events(engine, at, events);
    }

    fn status(&mut self, status: Status) {
        self.inner.status(status);
    }

    fn refresh(&mut self, engine: &Engine, at: Millis, health: &Health) {
        if at >= self.health_due {
            self.health_due = at + 60_000;
            self.log.write(
                "health",
                &serde_json::json!({
                    "at_ms": at,
                    "pairs": engine.pairs().len(),
                    "open": engine.tracks().len(),
                    "health": health,
                }),
            );
            self.log.flush();
        }
        self.inner.refresh(engine, at, health);
    }
}

/// Resolves on Ctrl-C, or on a termination request where the platform has one.
async fn terminate() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Largest capture record read. The biggest real one (every pair, with its rules text) is a
/// few tens of megabytes.
const MAX_RECORD: u64 = 256 << 20;

/// Reads the next line of a capture into `line`. `false` at the end of the file.
fn next_record(reader: &mut impl BufRead, line: &mut Vec<u8>) -> Result<bool> {
    line.clear();
    let read = reader
        .take(MAX_RECORD + 1)
        .read_until(b'\n', line)
        .context("read the capture")?;
    if line.len() as u64 > MAX_RECORD {
        bail!("a record is larger than {MAX_RECORD} bytes: not a capture this build wrote");
    }
    Ok(read > 0)
}

fn replay(path: &Path, json: bool) -> Result<()> {
    let file = std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    if !next_record(&mut reader, &mut line)? {
        bail!("the capture is empty");
    }
    let header: CaptureHeader =
        serde_json::from_slice(&line).context("the first line is not a capture header")?;
    if !matches!(header.schema, 4 | CAPTURE_SCHEMA) {
        bail!(
            "capture schema {} is not supported (this build reads 4 and {CAPTURE_SCHEMA})",
            header.schema
        );
    }
    let mut engine = Engine::new(header.config);
    let mut timeline = Timeline::new(json, false);
    let mut inputs = 0u64;
    let mut number = 1u64;
    let mut last_at = 0;
    while next_record(&mut reader, &mut line)? {
        number += 1;
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let stamped: Stamped = match serde_json::from_slice(&line) {
            Ok(stamped) => stamped,
            // A run that was killed can end mid-line. Only the very last line may be cut
            // short: a broken record with more after it means the file is damaged, and what
            // follows it would replay as a different run.
            Err(e) if e.is_eof() && !next_record(&mut reader, &mut line)? => {
                eprintln!("line {number}: truncated, stopping there");
                break;
            }
            Err(e) => bail!("line {number}: {e}"),
        };
        if stamped.at < last_at {
            bail!(
                "line {number}: time goes backwards ({} after {last_at})",
                stamped.at
            );
        }
        last_at = stamped.at;
        inputs += 1;
        let events = engine.apply(stamped.at, stamped.input);
        if !events.is_empty() {
            timeline.events(&engine, stamped.at, &events);
        }
    }
    if !json {
        eprintln!(
            "\nReplayed {inputs} inputs recorded by arbscope {}: {} opened, {} confirmed, {} closed, {} still open.",
            header.arbscope,
            timeline.opened,
            timeline.confirmed,
            timeline.closed,
            engine.tracks().len()
        );
    }
    Ok(())
}

async fn pairs(venues: &VenueArgs, args: PairsArgs) -> Result<()> {
    let scanner = scanner(venues)?;
    let options = Options {
        policy: args.discovery.policy(),
        max_markets: args.discovery.max_markets,
        ..Options::default()
    };
    let found = scanner.discover(&options).await?;
    if args.json {
        let out = serde_json::json!({
            "funnel": found.funnel, "pairs": found.pairs, "rejected": found.rejected,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    let mut t = table(&["With", "Market", "Outcomes PM / other", "24h vol", "Flags"]);
    for pair in &found.pairs {
        t.add_row(vec![
            Cell::new(format!("{} {}", pair.b.venue.short(), pair.b.id)),
            Cell::new(clip(&pair.a.title, 44)),
            Cell::new(format!(
                "{} / {}",
                clip(&pair.a.outcomes.join(","), 14),
                clip(&pair.b.outcomes.join(","), 14)
            )),
            right(
                pair.b
                    .volume_24h
                    .map(|v| v.round().to_string())
                    .unwrap_or_default(),
            ),
            Cell::new(flags(pair)),
        ]);
    }
    println!("{t}");
    if args.rejected {
        let mut t = table(&["With", "Market", "Left out because"]);
        for r in &found.rejected {
            t.add_row(vec![
                Cell::new(format!("{} {}", r.venue.short(), r.market)),
                Cell::new(clip(&r.title, 44)),
                Cell::new(r.rejection.to_string()),
            ]);
        }
        println!("{t}");
    }
    print_funnel(&Funnel {
        // Nothing was priced; show only the discovery half.
        ..found.funnel
    });
    Ok(())
}

async fn verify(venues: &VenueArgs, args: VerifyArgs) -> Result<()> {
    let (venue, id) = match args.listing.split_once(':') {
        Some(("predict", id)) => (VenueId::Predict, id),
        Some(("opinion", id)) => (VenueId::Opinion, id),
        Some(("limitless", id)) => (VenueId::Limitless, id),
        Some(("world", id)) => (VenueId::World, id),
        Some((other, _)) => bail!(
            "unknown venue {other:?}: use predict:<id>, opinion:<id>, limitless:<slug> or \
             world:<ticker>"
        ),
        None => (VenueId::Predict, args.listing.as_str()),
    };
    let polymarket = Polymarket::with_bases(&venues.gamma_url, &venues.clob_url)?;
    let entries = registry::load_dir(&venues.registry)?;
    let entry = entries.iter().find(|e| e.venue == venue && e.market == id);
    let event_id = args
        .event
        .clone()
        .or_else(|| entry.and_then(|e| e.event.clone()));

    // The other venue's listing, and the Polymarket market it is to be compared with.
    let mut declared_slug = None;
    let (b, mut wanted) = match venue {
        VenueId::Predict => {
            let key = predict_key(venues).context("Predict.fun needs PREDICT_API_KEY")?;
            let market = Predict::with_base(key, &venues.predict_url)?
                .market(id)
                .await?;
            let condition = market.polymarket_condition();
            let listing = market
                .listing(Timestamp::now())
                .context("Predict.fun market does not have exactly two outcomes")?;
            (listing, condition)
        }
        VenueId::Limitless => {
            let market = limitless_client(venues)?
                .context("Limitless is left out (--no-limitless)")?
                .market(id)
                .await?;
            let slug = market.polymarket_slug().map(str::to_string);
            declared_slug = slug.clone();
            let listing = market
                .listing()
                .context("Limitless market has no outcome tokens (is it a group?)")?;
            (listing, entry.map(|e| e.polymarket.to_lowercase()).or(slug))
        }
        VenueId::World => {
            let market = world_client(venues)?
                .context("World needs WORLD_API_KEY")?
                .market(id)
                .await?;
            let listing = market.listing().context("World market is not yes/no")?;
            let slug = listing
                .window
                .as_ref()
                .and_then(arbscope_engine::scan::updown_slug);
            (listing, entry.map(|e| e.polymarket.to_lowercase()).or(slug))
        }
        _ => {
            let opinion = Opinion::new(venues.opinion_api_key.as_deref(), &venues.opinion_url)?;
            let market = opinion.market(id).await?;
            let event = match &event_id {
                Some(event) => Some(opinion.event(event).await?),
                None => None,
            };
            let listing = market
                .listing(event.as_ref())
                .context("Opinion market has no outcome tokens (is it an event?)")?;
            (listing, entry.map(|e| e.polymarket.to_lowercase()))
        }
    };
    if let Some(given) = &args.polymarket {
        wanted = Some(given.to_lowercase());
    }
    let wanted = wanted.context(
        "which Polymarket market? Give its condition id (0x…), Gamma id or slug as the second \
         argument",
    )?;
    let gamma = if wanted.starts_with("0x") {
        polymarket
            .markets_by_condition(&[wanted.as_str()])
            .await?
            .into_iter()
            .find(|m| {
                m.condition_id
                    .as_deref()
                    .is_some_and(|c| c.eq_ignore_ascii_case(&wanted))
            })
            .with_context(|| format!("Polymarket has no market for condition {wanted}"))?
    } else if wanted.bytes().all(|b| b.is_ascii_digit()) {
        polymarket.market_by_id(&wanted).await?
    } else {
        polymarket
            .markets_by_slug(&[wanted.as_str()])
            .await?
            .into_iter()
            .find(|m| m.slug.as_deref() == Some(wanted.as_str()))
            .with_context(|| format!("Polymarket has no market with the slug {wanted}"))?
    };
    let a = gamma
        .listing()
        .context("Polymarket market does not have exactly two outcomes with a token each")?;

    for listing in [&a, &b] {
        describe(listing);
    }
    println!("Outcome mapping");
    let mapping = matcher::mapping(&a, &b);
    match mapping {
        Some(mapping) => println!("  {mapping:?} (matched by name)"),
        None => println!("  none: outcome names do not correspond"),
    }
    println!("\nRules");
    let identical = a.rules == b.rules && !a.rules.is_empty();
    if identical {
        println!(
            "  identical after canonicalisation ({} characters)",
            a.rules.chars().count()
        );
    } else {
        let at = a
            .rules
            .chars()
            .zip(b.rules.chars())
            .take_while(|(x, y)| x == y)
            .count();
        let around =
            |text: &str| -> String { text.chars().skip(at.saturating_sub(60)).take(160).collect() };
        println!("  DIFFER from character {at}:");
        println!("  PM: …{}…", around(&a.rules));
        println!("  {}: …{}…", b.venue.short(), around(&b.rules));
    }

    println!("\nPolymarket CLOB check");
    match polymarket.clob_market(&a.id).await {
        Ok(clob) => match clob.confirm(&a) {
            Ok(terms) => println!(
                "  agrees: fee {:?}, min size {}, taker delay {}",
                terms.fee, terms.min_size, terms.taker_delay
            ),
            Err(why) => println!("  DISAGREES: {why}"),
        },
        Err(e) => println!("  not available: {e}"),
    }

    // Limitless names the market it copies; that market must be the one compared.
    let names_mirror = venue == VenueId::Limitless
        && gamma.slug.is_some()
        && declared_slug.as_deref() == gamma.slug.as_deref();
    println!("\nVerdict");
    let open = Policy {
        include_neg_risk: true,
        include_delayed: true,
    };
    let judge = |policy: Policy| match (venue, entry) {
        (VenueId::Predict, _) => Some(matcher::pair(&a, &b, policy)),
        (_, Some(entry)) => Some(matcher::pair_reviewed(&a, &b, entry.review(), policy)),
        // Limitless is only ever paired with the market it names, as in discovery.
        (VenueId::Limitless, None) if !names_mirror => None,
        (_, None) if b.window.is_some() => Some(matcher::pair_window(&a, &b, policy)),
        (VenueId::Limitless, None) => Some(matcher::pair(&a, &b, policy)),
        (_, None) => None,
    };
    match (judge(Policy::default()), judge(open)) {
        (Some(Ok(pair)), _) => println!("  eligible ({})", flags(&pair)),
        (Some(Err(why)), Some(Ok(pair))) => {
            println!("  left out by default: {why}");
            println!(
                "  eligible with the matching --include flag ({})",
                flags(&pair)
            );
        }
        (Some(Err(why)), _) => println!("  not eligible: {why}"),
        (None, _) => println!(
            "  not in the registry. {} does not say what it mirrors, so a person has to review\n  \
             this pair. Compare the rules above, then run again with --propose.",
            b.venue.name()
        ),
    }

    if args.propose {
        let mapping = mapping.context("cannot propose: the outcome names do not correspond")?;
        let hash = |listing: &Listing| {
            listing.settlement.rules_hash.clone().with_context(|| {
                format!(
                    "cannot propose: {} publishes no rules",
                    listing.venue.name()
                )
            })
        };
        let proposed = Entry {
            venue,
            market: b.id.clone(),
            event: event_id,
            polymarket: a.id.clone(),
            mapping,
            coupling: Coupling::EquivalentRules,
            rules_hash_polymarket: hash(&a)?,
            rules_hash_venue: hash(&b)?,
            title_polymarket: a.title.clone(),
            title_venue: b.title.clone(),
            canonicalization: arbscope_core::rules::CANONICALIZATION_VERSION,
            reviewer: args.reviewer.clone().unwrap_or_default(),
            reviewed: Timestamp::now().strftime("%Y-%m-%d").to_string(),
            evidence: [&a.url, &b.url].into_iter().flatten().cloned().collect(),
            note: format!(
                "{} / {}{}",
                a.title,
                b.title,
                if identical {
                    "; rules text identical after canonicalisation"
                } else {
                    "; rules text differs, judged equivalent by the reviewer"
                }
            ),
        };
        println!("\nProposed registry entry\n");
        print!(
            "{}",
            toml::to_string(&RegistryFile {
                pair: vec![proposed]
            })?
        );
    }
    Ok(())
}

fn describe(listing: &Listing) {
    println!("{} {}", listing.venue.name(), listing.id);
    println!("  {}", listing.title);
    if let Some(url) = &listing.url {
        println!("  {url}");
    }
    let named = |i: usize| listing.names(i).collect::<Vec<_>>().join(" = ");
    println!("  outcomes   {} / {}", named(0), named(1));
    println!("  tradable   {}", listing.tradable);
    println!("  structure  {:?}", listing.settlement.structure);
    println!(
        "  rules hash {}",
        listing.settlement.rules_hash.as_deref().unwrap_or("none")
    );
    match &listing.terms {
        Terms::Known(t) => println!(
            "  terms      fee {:?}, min {} {} / {} shares, taker delay {}",
            t.fee, t.min_notional, t.collateral, t.min_size, t.taker_delay
        ),
        Terms::Unknown { reason } => println!("  terms      UNKNOWN: {reason}"),
    }
    if let Some(window) = &listing.window {
        let at = |seconds: i64| {
            Timestamp::from_second(seconds).map_or_else(|_| seconds.to_string(), |t| t.to_string())
        };
        println!(
            "  window     {} from {} to {}",
            window.feed,
            at(window.opens),
            at(window.closes)
        );
    }
    println!();
}

async fn doctor(venues: &VenueArgs) -> Result<()> {
    /// Runs one check and reports how long it took.
    async fn timed<T, E: std::fmt::Display>(
        check: impl Future<Output = Result<T, E>>,
        detail: &str,
    ) -> (u128, Result<String, String>) {
        let started = Instant::now();
        let result = check
            .await
            .map(|_| detail.to_string())
            .map_err(|e| e.to_string());
        (started.elapsed().as_millis(), result)
    }

    println!("arbscope {}", env!("CARGO_PKG_VERSION"));
    let pm = Polymarket::with_bases(&venues.gamma_url, &venues.clob_url)?;
    let key = venues
        .predict_api_key
        .as_deref()
        .filter(|k| !k.trim().is_empty());
    let predict = key
        .map(|key| Predict::with_base(key, &venues.predict_url))
        .transpose()?;
    // Any id works: an empty answer still proves the service responds.
    let opinion = Opinion::new(venues.opinion_api_key.as_deref(), &venues.opinion_url)?;
    let opinion_check = async {
        if venues.no_opinion {
            return (0, Ok("left out (--no-opinion)".to_string()));
        }
        let started = Instant::now();
        // Any answer in Opinion's own envelope, even "no such market", proves it responds.
        let result = match opinion.market("1").await {
            Ok(_) | Err(arbscope_venues::VenueError::Decode { .. }) => {
                Ok(if venues.opinion_api_key.is_some() {
                    "reachable, with key".to_string()
                } else {
                    "reachable, no key (lower rate limit)".to_string()
                })
            }
            Err(e) => Err(e.to_string()),
        };
        (started.elapsed().as_millis(), result)
    };
    let limitless = limitless_client(venues)?;
    let world = world_client(venues)?;
    let limitless_check = async {
        match &limitless {
            // An unknown slug is answered with an error status: the service responds.
            Some(limitless) => {
                let started = Instant::now();
                let result = match limitless.book("arbscope-doctor").await {
                    Ok(_)
                    | Err(arbscope_venues::VenueError::Status {
                        status: 400..=404, ..
                    }) => Ok("reachable".to_string()),
                    Err(e) => Err(e.to_string()),
                };
                (started.elapsed().as_millis(), result)
            }
            None => (0, Ok("left out (--no-limitless)".to_string())),
        }
    };
    let world_check = async {
        match &world {
            Some(world) => {
                let started = Instant::now();
                // A decoded page of markets is the only answer that proves the key works.
                let result = world
                    .probe()
                    .await
                    .map(|()| "key accepted".to_string())
                    .map_err(|e| e.to_string());
                (started.elapsed().as_millis(), result)
            }
            None if venues.no_world => (0, Ok("left out (--no-world)".to_string())),
            None => (0, Ok("left out (WORLD_API_KEY is not set)".to_string())),
        }
    };
    let (gamma, clob, predict, opinion, limitless, world) = tokio::join!(
        timed(pm.markets_by_condition(&["0x00"]), "reachable"),
        timed(pm.token_books(&["0"]), "reachable"),
        async {
            match &predict {
                Some(predict) => timed(predict.open_markets(1), "key accepted").await,
                None => (0, Ok("left out (PREDICT_API_KEY is not set)".to_string())),
            }
        },
        opinion_check,
        limitless_check,
        world_check,
    );
    let mut healthy = true;
    for (name, (ms, result)) in [
        ("Polymarket Gamma", gamma),
        ("Polymarket CLOB", clob),
        ("Predict.fun", predict),
        ("Opinion", opinion),
        ("Limitless", limitless),
        ("World", world),
    ] {
        match result {
            Ok(detail) => println!("  ok    {name:<18} {ms:>6} ms  {detail}"),
            Err(why) => {
                healthy = false;
                println!("  FAIL  {name:<18} {ms:>6} ms  {}", clean(&why, 300));
            }
        }
    }
    if !healthy {
        bail!("at least one venue is not usable");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Cli, Command, clean, stream_options};
    use clap::Parser;

    #[test]
    fn streaming_modes_respect_opt_out_and_available_venues() {
        fn options(args: &[&str], predict: bool) -> Option<super::StreamOptions> {
            let mut cli = Cli::try_parse_from(
                ["arbscope", "watch"]
                    .into_iter()
                    .chain(args.iter().copied()),
            )
            .unwrap();
            cli.venues.predict_api_key = predict.then(|| "example".to_string());
            cli.venues.no_limitless = args.contains(&"--no-limitless");
            let Command::Watch(watch) = cli.command else {
                unreachable!()
            };
            stream_options(&cli.venues, &watch)
        }
        assert!(options(&[], false).is_none());
        let default = options(&[], true).unwrap();
        assert_eq!(default.pairs, Some(100));
        assert!(default.limitless_url.is_none());
        assert!(options(&["--stream-pairs", "0"], true).is_none());
        assert!(options(&["--stream-pairs", "all", "--no-limitless"], false).is_none());
        let all = options(
            &["--stream-pairs", "all", "--stream-shard-size", "50"],
            false,
        )
        .unwrap();
        assert_eq!(all.pairs, None);
        assert_eq!(all.shard_size, 50);
        assert!(all.limitless_url.is_some());
        assert!(all.predict_api_key.is_none());
        for invalid in ["0", "101"] {
            assert!(
                Cli::try_parse_from(["arbscope", "watch", "--stream-shard-size", invalid]).is_err()
            );
        }
    }

    #[test]
    fn venue_text_cannot_carry_terminal_escapes_or_direction_overrides() {
        let hostile = "Win\u{1b}[2J\u{1b}]0;title\u{7}\nnext\u{202e}evil\u{2066}";
        let safe = clean(hostile, 80);
        assert!(safe.chars().all(|c| !c.is_control()));
        assert!(!safe.contains('\u{202e}') && !safe.contains('\u{2066}'));
        assert_eq!(safe, "Win[2J]0;title nextevil");
    }

    #[test]
    fn capture_records_are_read_one_bounded_line_at_a_time() {
        let mut reader = std::io::Cursor::new(b"first\n\nlast".to_vec());
        let mut line = Vec::new();
        for expected in ["first\n", "\n", "last"] {
            assert!(super::next_record(&mut reader, &mut line).unwrap());
            assert_eq!(line, expected.as_bytes());
        }
        assert!(!super::next_record(&mut reader, &mut line).unwrap());
    }

    #[test]
    fn long_text_is_cut_with_an_ellipsis() {
        assert_eq!(clean("abcdefgh", 5), "abcd…");
        assert_eq!(clean("abcde", 5), "abcde");
    }

    #[test]
    fn dotenv_parsing_quotes_comments_and_bad_lines() {
        let parsed =
            super::parse_dotenv("# c\nexport A=1\nB=\"x\\ny\"\nC='lit'\nD=plain # comment\n")
                .unwrap();
        assert_eq!(parsed["A"], "1");
        assert_eq!(parsed["B"], "x\ny");
        assert_eq!(parsed["C"], "lit");
        assert_eq!(parsed["D"], "plain");
        assert_eq!(
            super::parse_dotenv("NOT_A_PAIR"),
            Err("a line is not KEY=value")
        );
        assert_eq!(
            super::parse_dotenv("A=\"unterminated"),
            Err("it could not be parsed")
        );
        assert_eq!(super::parse_dotenv_bool("yes"), Some(true));
        assert_eq!(super::parse_dotenv_bool("off"), Some(false));
        assert_eq!(super::parse_dotenv_bool("maybe"), None);
    }

    #[test]
    fn log_filter_bare_levels_and_target_directives() {
        use tracing::level_filters::LevelFilter;

        let subscriber = super::LogSubscriber::from_filter("warn,arbscope_engine=debug");
        assert_eq!(
            subscriber.level_for("arbscope_engine::scan"),
            LevelFilter::DEBUG
        );
        assert_eq!(subscriber.level_for("arbscope_venues"), LevelFilter::WARN);
        assert_eq!(
            super::LogSubscriber::from_filter("bogus=high").level_for("anything"),
            LevelFilter::WARN
        );
    }

    #[test]
    fn context_messages_cover_options_and_results() {
        use super::Context;

        let none: Option<i32> = None;
        assert_eq!(
            none.context("missing thing").unwrap_err().to_string(),
            "missing thing"
        );
        let failed: std::result::Result<i32, super::Failure> =
            Err(super::Failure("boom".to_string()));
        assert_eq!(
            failed.context("outer").unwrap_err().to_string(),
            "outer: boom"
        );
    }
}
