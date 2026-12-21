//! The live view: what is open now, why, and how the run itself is doing.
//!
//! The watch loop hands over a fresh [`Model`] about once a second; a separate thread owns the
//! terminal, draws the latest model and handles keys. Nothing here feeds back into pricing.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use arbscope_core::settlement::Coupling;
use arbscope_core::sizing::LegId;
use arbscope_engine::engine::{Engine, Event, TrackId};
use arbscope_engine::matcher::{Flag, Pair};
use arbscope_engine::store::{ListingKey, Millis};
use arbscope_engine::watch::{Health, Sink, Status, StreamState};
use arbscope_venues::VenueId;
use ratatui::Frame;
use ratatui::crossterm::event::{self, Event as Key, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Cell, Paragraph, Row, Table, TableState, Wrap};
use rust_decimal::Decimal;

use crate::clean;

const FRAME: Duration = Duration::from_millis(200);
/// Closed tracks kept for the "recently closed" list.
const CLOSED_KEPT: usize = 50;

#[derive(Clone, Copy)]
enum Freshness {
    /// Kept current by a stream.
    Live,
    /// Its stream missed an update and is fetching a fresh book.
    Resyncing,
    /// Polled this long ago.
    Age(Millis),
    Missing,
}

/// One open track, ready to draw.
#[derive(Clone)]
struct Opportunity {
    id: TrackId,
    title: String,
    buy: String,
    sets: Decimal,
    capital: Decimal,
    profit: Decimal,
    roi: Decimal,
    confirmed: bool,
    open_ms: Millis,
    /// How current each leg's book is.
    ages: [Freshness; 2],
    flags: String,
    detail: Vec<String>,
}

#[derive(Clone, Default)]
struct Model {
    rows: Vec<Opportunity>,
    health: Health,
    closed: VecDeque<String>,
    /// Venues other than Polymarket that have pairs, for the header.
    venues: Vec<VenueId>,
    pairs: usize,
    uptime_ms: Millis,
}

/// The watch loop's side: turns engine state into a [`Model`].
pub struct TuiSink {
    model: Arc<Mutex<Model>>,
    closed: VecDeque<String>,
}

/// The terminal's side. Dropping it restores the terminal.
pub struct Tui {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

/// Starts the view. `quit` resolves when the user asks to leave.
pub fn start() -> std::io::Result<(TuiSink, Tui, tokio::sync::oneshot::Receiver<()>)> {
    let terminal = ratatui::try_init()?;
    let model = Arc::new(Mutex::new(Model::default()));
    let stop = Arc::new(AtomicBool::new(false));
    let (quit_tx, quit) = tokio::sync::oneshot::channel();
    let thread = std::thread::spawn({
        let (model, stop) = (model.clone(), stop.clone());
        move || {
            run(terminal, &model, &stop);
            ratatui::restore();
            let _ = quit_tx.send(());
        }
    });
    let sink = TuiSink {
        model,
        closed: VecDeque::new(),
    };
    let tui = Tui {
        stop,
        thread: Some(thread),
    };
    Ok((sink, tui, quit))
}

impl Drop for Tui {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn lock(model: &Mutex<Model>) -> std::sync::MutexGuard<'_, Model> {
    // A panic while holding the lock leaves a model that is at worst one frame old.
    model.lock().unwrap_or_else(|e| e.into_inner())
}

fn money(value: Decimal) -> String {
    format!("{value:.2}")
}

fn seconds(ms: Millis) -> String {
    let s = ms / 1_000;
    match s {
        0..=99 => format!("{s}s"),
        100..=5_999 => format!("{}m", s / 60),
        _ => format!("{}h", s / 3_600),
    }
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

fn opportunity(engine: &Engine, id: &TrackId, at: Millis) -> Option<Opportunity> {
    let track = engine.tracks().get(id)?;
    let pair = engine.pair_of(id)?;
    let sizing = &track.sizing;
    let keys = [
        ListingKey::new(pair.a.venue, &pair.a.id),
        ListingKey::new(pair.b.venue, &pair.b.id),
    ];
    let books = keys.each_ref().map(|key| engine.book(key));
    let ages = books.map(|book| match book {
        None => Freshness::Missing,
        Some(live) if live.doubted() => Freshness::Resyncing,
        Some(live) if live.streamed => Freshness::Live,
        Some(live) => Freshness::Age(at.saturating_sub(live.observed_at)),
    });
    let legs = [
        (&pair.a, id.buy_a, &sizing.leg_a, &pair.terms_a),
        (&pair.b, id.buy_b, &sizing.leg_b, &pair.terms_b),
    ];
    let buy = legs
        .iter()
        .map(|(listing, outcome, fill, _)| {
            format!(
                "{} {} ≤{}",
                listing.venue.short(),
                clean(&listing.outcomes[*outcome], 9),
                fill.limit_price.normalize()
            )
        })
        .collect::<Vec<_>>()
        .join(" + ");

    let mut detail = vec![format!(
        "{}{}",
        match pair.coupling {
            Coupling::SharedDecision => "Both venues settle from the same decision.",
            Coupling::EquivalentRules =>
                "Settled separately under rules found equivalent: resolution risk.",
        },
        if pair.flags.contains(&Flag::NegRisk) {
            "  Negative-risk event."
        } else {
            ""
        }
    )];
    let limit = match sizing.depth_limited_by {
        Some(LegId::A) => format!("{} depth", pair.a.venue.short()),
        Some(LegId::B) => format!("{} depth", pair.b.venue.short()),
        None => "order minimums or the capital cap".to_string(),
    };
    detail.push(format!(
        "Size limited by {limit}.  Fees {} + {}.",
        money(sizing.leg_a.fee),
        money(sizing.leg_b.fee),
    ));
    for ((listing, outcome, fill, terms), book) in legs.iter().zip(books) {
        let asks = match book {
            Some(live) => live.book.asks[*outcome]
                .levels()
                .iter()
                .take(4)
                // Depth is rounded down: never show more than is there.
                .map(|l| format!("{}×{}", l.price.normalize(), l.size.floor()))
                .collect::<Vec<_>>()
                .join("  "),
            None => "no book".to_string(),
        };
        detail.push(format!(
            "{} {} asks  {asks}",
            listing.venue.short(),
            clean(&listing.outcomes[*outcome], 12),
        ));
        detail.push(format!(
            "   buy {} for {} {}, {} level(s){}{}",
            // The exact quantity the profit was computed for, not a rounded one.
            fill.gross_shares.normalize(),
            money(fill.spend),
            terms.collateral,
            fill.levels,
            if fill.fee_floor_applied {
                ", minimum fee applies"
            } else {
                ""
            },
            match &listing.url {
                Some(url) => format!("   {}", clean(url, 70)),
                None => String::new(),
            },
        ));
    }
    Some(Opportunity {
        id: id.clone(),
        title: clean(&pair.a.title, 200),
        buy,
        sets: sizing.sets,
        capital: sizing.capital,
        profit: sizing.profit,
        roi: sizing.roi() * Decimal::ONE_HUNDRED,
        confirmed: track.revalidated,
        open_ms: at.saturating_sub(track.opened_at),
        ages,
        flags: flags(pair),
        detail,
    })
}

impl Sink for TuiSink {
    fn events(&mut self, engine: &Engine, _at: Millis, events: &[Event]) {
        for event in events {
            if let Event::Closed {
                track,
                reason,
                open_for_ms,
                revalidated,
                last,
            } = event
            {
                let title = match engine.pair_of(track) {
                    Some(pair) => clean(&pair.a.title, 40),
                    None => format!("{} {}", track.venue_b.name(), track.b),
                };
                self.closed.push_front(format!(
                    "{:>8} after {:>4}{}  {}  {title}",
                    money(last.profit),
                    seconds(*open_for_ms),
                    if *revalidated {
                        ""
                    } else {
                        " (never confirmed)"
                    },
                    clean(reason, 60),
                ));
                self.closed.truncate(CLOSED_KEPT);
            }
        }
    }

    fn status(&mut self, _status: Status) {}

    fn refresh(&mut self, engine: &Engine, at: Millis, health: &Health) {
        let rows = engine
            .tracks()
            .keys()
            .filter_map(|id| opportunity(engine, id, at))
            .collect();
        let mut venues: Vec<VenueId> = engine.pairs().iter().map(|p| p.b.venue).collect();
        venues.sort();
        venues.dedup();
        *lock(&self.model) = Model {
            rows,
            health: health.clone(),
            closed: self.closed.clone(),
            venues,
            pairs: engine.pairs().len(),
            uptime_ms: at,
        };
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tab {
    Opportunities,
    Coverage,
    Health,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Sort {
    Profit,
    Roi,
    Newest,
}

struct View {
    tab: Tab,
    sort: Sort,
    selected: Option<TrackId>,
    filter: String,
    /// Typing into the filter.
    filtering: bool,
}

fn run(mut terminal: ratatui::DefaultTerminal, model: &Mutex<Model>, stop: &AtomicBool) {
    let mut view = View {
        tab: Tab::Opportunities,
        sort: Sort::Profit,
        selected: None,
        filter: String::new(),
        filtering: false,
    };
    while !stop.load(Ordering::Relaxed) {
        let snapshot = lock(model).clone();
        let rows = visible(&snapshot, &view);
        if view
            .selected
            .as_ref()
            .is_none_or(|id| !rows.iter().any(|r| r.id == *id))
        {
            view.selected = rows.first().map(|r| r.id.clone());
        }
        let _ = terminal.draw(|frame| draw(frame, &snapshot, &rows, &view));
        if !event::poll(FRAME).unwrap_or(false) {
            continue;
        }
        let Ok(Key::Key(key)) = event::read() else {
            continue;
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }
        let ctrl_c =
            key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL);
        if ctrl_c {
            return;
        }
        if view.filtering {
            match key.code {
                KeyCode::Enter | KeyCode::Esc => view.filtering = false,
                KeyCode::Backspace => {
                    view.filter.pop();
                }
                KeyCode::Char(c) if view.filter.chars().count() < 40 => view.filter.push(c),
                _ => {}
            }
            continue;
        }
        let step = |view: &mut View, by: isize| {
            let at = rows
                .iter()
                .position(|r| Some(&r.id) == view.selected.as_ref())
                .unwrap_or(0);
            let next = at
                .saturating_add_signed(by)
                .min(rows.len().saturating_sub(1));
            view.selected = rows.get(next).map(|r| r.id.clone());
        };
        match key.code {
            KeyCode::Char('q') => return,
            KeyCode::Char('1') => view.tab = Tab::Opportunities,
            KeyCode::Char('2') => view.tab = Tab::Coverage,
            KeyCode::Char('3') => view.tab = Tab::Health,
            KeyCode::Tab => {
                view.tab = match view.tab {
                    Tab::Opportunities => Tab::Coverage,
                    Tab::Coverage => Tab::Health,
                    Tab::Health => Tab::Opportunities,
                }
            }
            KeyCode::Char('s') => {
                view.sort = match view.sort {
                    Sort::Profit => Sort::Roi,
                    Sort::Roi => Sort::Newest,
                    Sort::Newest => Sort::Profit,
                }
            }
            KeyCode::Char('/') => view.filtering = true,
            KeyCode::Esc => view.filter.clear(),
            KeyCode::Down | KeyCode::Char('j') => step(&mut view, 1),
            KeyCode::Up | KeyCode::Char('k') => step(&mut view, -1),
            _ => {}
        }
    }
}

fn visible(model: &Model, view: &View) -> Vec<Opportunity> {
    let needle = view.filter.to_lowercase();
    let mut rows: Vec<Opportunity> = model
        .rows
        .iter()
        .filter(|r| needle.is_empty() || r.title.to_lowercase().contains(&needle))
        .cloned()
        .collect();
    match view.sort {
        Sort::Profit => rows.sort_by(|x, y| y.profit.cmp(&x.profit)),
        Sort::Roi => rows.sort_by(|x, y| y.roi.cmp(&x.roi)),
        Sort::Newest => rows.sort_by_key(|r| r.open_ms),
    }
    rows
}

const DIM: Style = Style::new().fg(Color::DarkGray);
const GOOD: Style = Style::new().fg(Color::Green);
const WARN: Style = Style::new().fg(Color::Yellow);
const BAD: Style = Style::new().fg(Color::Red);

fn draw(frame: &mut Frame, model: &Model, rows: &[Opportunity], view: &View) {
    let [header, body, footer] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(8),
        Constraint::Length(1),
    ])
    .areas(frame.area());
    frame.render_widget(Paragraph::new(header_line(model)), header);
    match view.tab {
        Tab::Opportunities => opportunities(frame, body, model, rows, view),
        Tab::Coverage => coverage(frame, body, model),
        Tab::Health => health(frame, body, model),
    }
    let tab = |key: &str, name: &str, on: bool| {
        Span::styled(
            format!(" [{key}] {name} "),
            if on {
                Style::new().add_modifier(Modifier::REVERSED)
            } else {
                Style::new()
            },
        )
    };
    let mut keys = vec![
        tab("1", "Opportunities", view.tab == Tab::Opportunities),
        tab("2", "Coverage", view.tab == Tab::Coverage),
        tab("3", "Health", view.tab == Tab::Health),
    ];
    keys.push(Span::styled(
        if view.filtering {
            format!("  filter: {}▏ (enter)", view.filter)
        } else if view.filter.is_empty() {
            "  ↑↓ select  s sort  / filter  q quit".to_string()
        } else {
            format!("  filter \"{}\" (esc clears)  s sort  q quit", view.filter)
        },
        DIM,
    ));
    frame.render_widget(Paragraph::new(Line::from(keys)), footer);
}

fn header_line(model: &Model) -> Line<'static> {
    let stream = |name: &str, state: &StreamState| match state {
        StreamState::Live => Span::styled(format!("● {name} stream  "), GOOD),
        StreamState::Connecting => Span::styled(format!("◐ {name} connecting  "), WARN),
        StreamState::Down(_) => Span::styled(format!("○ {name} stream down  "), BAD),
        StreamState::Off => Span::styled(format!("◐ {name} poll  "), WARN),
    };
    let mut spans = vec![
        Span::styled(" arbscope  ", Style::new().add_modifier(Modifier::BOLD)),
        stream("PM", &model.health.polymarket_stream),
    ];
    for venue in &model.venues {
        spans.push(match venue {
            VenueId::Predict => stream("PF", &model.health.predict_stream),
            VenueId::Limitless => stream("LM", &model.health.limitless_stream),
            other => Span::styled(format!("◐ {} poll  ", other.short()), WARN),
        });
    }
    let confirmed = model.rows.iter().filter(|r| r.confirmed).count();
    let best = model
        .rows
        .iter()
        .filter(|r| r.confirmed)
        .map(|r| r.profit)
        .max();
    spans.push(Span::raw(format!(
        "  {} open · {confirmed} confirmed{} · par assumed",
        model.rows.len(),
        match best {
            Some(best) => format!(" · best {}", money(best)),
            None => String::new(),
        }
    )));
    Line::from(spans)
}

fn opportunities(frame: &mut Frame, area: Rect, model: &Model, rows: &[Opportunity], view: &View) {
    let [table_area, detail_area, closed_area] = Layout::vertical([
        Constraint::Min(5),
        Constraint::Length(8),
        Constraint::Length(6),
    ])
    .areas(area);

    let header = Row::new([
        "Market", "Buy", "Sets", "Capital", "Profit", "ROI", "✓", "Open", "Books", "Flags",
    ])
    .style(Style::new().add_modifier(Modifier::BOLD));
    let age = |age: Freshness| match age {
        Freshness::Live => "live".to_string(),
        Freshness::Resyncing => "sync".to_string(),
        Freshness::Age(ms) => seconds(ms),
        Freshness::Missing => "none".to_string(),
    };
    let lines = rows.iter().map(|r| {
        Row::new([
            Cell::from(r.title.clone()),
            Cell::from(r.buy.clone()),
            Cell::from(format!("{:>7}", r.sets.round_dp(1).to_string())),
            Cell::from(format!("{:>9}", money(r.capital))),
            Cell::from(format!("{:>7}", money(r.profit))).style(GOOD),
            Cell::from(format!("{:>6.2}%", r.roi)),
            Cell::from(if r.confirmed { "✓" } else { "…" }).style(if r.confirmed {
                GOOD
            } else {
                WARN
            }),
            Cell::from(format!("{:>4}", seconds(r.open_ms))),
            Cell::from(format!("{}/{}", age(r.ages[0]), age(r.ages[1]))),
            Cell::from(r.flags.clone()),
        ])
    });
    // Wide enough for the longest set of flags on screen, so none is cut off.
    let flags_width = rows
        .iter()
        .map(|r| r.flags.chars().count())
        .max()
        .unwrap_or_default()
        .max("Flags".len());
    let flags_width = u16::try_from(flags_width).unwrap_or(u16::MAX);
    let widths = [
        Constraint::Min(18),
        Constraint::Length(28),
        Constraint::Length(7),
        Constraint::Length(9),
        Constraint::Length(7),
        Constraint::Length(7),
        Constraint::Length(1),
        Constraint::Length(4),
        Constraint::Length(9),
        Constraint::Length(flags_width),
    ];
    let title = format!(
        " Opportunities ({}) · sorted by {} ",
        rows.len(),
        match view.sort {
            Sort::Profit => "profit",
            Sort::Roi => "ROI",
            Sort::Newest => "newest",
        }
    );
    let table = Table::new(lines, widths)
        .header(header)
        .block(Block::bordered().title(title))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED));
    let mut state = TableState::default();
    state.select(
        rows.iter()
            .position(|r| Some(&r.id) == view.selected.as_ref()),
    );
    frame.render_stateful_widget(table, table_area, &mut state);

    let selected = rows.iter().find(|r| Some(&r.id) == view.selected.as_ref());
    let detail: Vec<Line> = match selected {
        Some(row) => row.detail.iter().cloned().map(Line::from).collect(),
        None if model.pairs == 0 => vec![Line::from("Reading both venues' listings…")],
        None => vec![Line::from(
            "Nothing open. A gap appears here when a pair's two books cost less than 1 after fees.",
        )],
    };
    frame.render_widget(
        Paragraph::new(detail).block(Block::bordered().title(" Detail ")),
        detail_area,
    );
    let closed: Vec<Line> = model
        .closed
        .iter()
        .take(4)
        .cloned()
        .map(|line| Line::styled(line, DIM))
        .collect();
    frame.render_widget(
        Paragraph::new(closed).block(Block::bordered().title(" Recently closed ")),
        closed_area,
    );
}

fn coverage(frame: &mut Frame, area: Rect, model: &Model) {
    let funnel = &model.health.funnel;
    let mut lines = vec![
        Line::from(format!(
            "Predict.fun open markets read   {:>6}",
            funnel.predict_open
        )),
        Line::from(format!(
            "  not a Polymarket mirror       {:>6}",
            funnel.no_mirror
        )),
        Line::from(format!(
            "Limitless open markets read     {:>6}",
            funnel.limitless_open
        )),
        Line::from(format!(
            "  not a Polymarket mirror       {:>6}",
            funnel.limitless_no_mirror
        )),
        Line::from(format!(
            "World open markets read         {:>6}",
            funnel.world_open
        )),
        Line::from(format!(
            "  not a recurring price window  {:>6}",
            funnel.world_no_window
        )),
        Line::from(format!(
            "Reviewed pairs in the registry  {:>6}",
            funnel.registry_entries
        )),
        Line::from(""),
        Line::styled(
            "Left out, by reason",
            Style::new().add_modifier(Modifier::BOLD),
        ),
    ];
    for (reason, count) in &funnel.rejected {
        lines.push(Line::from(format!("  {reason:<30}{count:>6}")));
    }
    lines.push(Line::from(""));
    lines.push(Line::styled(
        format!("Paired and watched              {:>6}", funnel.paired),
        GOOD,
    ));
    lines.push(Line::from(""));
    lines.push(Line::styled(
        "neg_risk and taker_delay are left out by default: see --include-neg-risk, \
         --include-delayed. `arbscope pairs --rejected` lists each market.",
        DIM,
    ));
    frame.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(Block::bordered().title(" Coverage: where every market went ")),
        area,
    );
}

fn health(frame: &mut Frame, area: Rect, model: &Model) {
    let h = &model.health;
    let stream = |state: &StreamState, drops: u64| -> Line<'static> {
        let (text, style) = match state {
            StreamState::Live => ("live".to_string(), GOOD),
            StreamState::Connecting => ("connecting".to_string(), WARN),
            StreamState::Off => ("not in use (polling only)".to_string(), DIM),
            StreamState::Down(reason) => (format!("down: {}", clean(reason, 60)), BAD),
        };
        Line::from(vec![
            Span::styled(text, style),
            Span::raw(format!("   went down {drops} time(s)")),
        ])
    };
    let mut lines = vec![
        Line::from(format!(
            "Running for            {}",
            seconds(model.uptime_ms)
        )),
        Line::from(format!("Inputs applied         {}", h.inputs)),
        Line::from(vec![
            Span::raw("Capture                "),
            if h.capture_complete {
                Span::styled("complete (or not requested)", GOOD)
            } else {
                Span::styled("INCOMPLETE: a write failed", BAD)
            },
        ]),
        Line::from(""),
    ];
    let mut labelled = |label: &str, mut line: Line<'static>| {
        line.spans.insert(0, Span::raw(format!("{label:<23}")));
        lines.push(line);
    };
    labelled(
        "Polymarket stream",
        stream(&h.polymarket_stream, h.polymarket_drops),
    );
    labelled(
        "Predict.fun stream",
        stream(&h.predict_stream, h.predict_drops),
    );
    labelled(
        "Limitless stream",
        stream(&h.limitless_stream, h.limitless_drops),
    );
    let [(pm, pmt), (pf, pft), (lm, lmt)] = h.sockets;
    lines.push(Line::from(format!(
        "Sockets live/planned   PM {pm}/{pmt}  PF {pf}/{pft}  LM {lm}/{lmt}"
    )));
    lines.push(Line::from(format!(
        "Pairs targeted         {} ({} over cap)",
        h.targeted_pairs, h.overflow_pairs
    )));
    lines.push(Line::from(format!(
        "Streamed books re-read {} (sequence gaps, refused subscriptions)",
        h.books_lost
    )));
    lines.push(Line::from(""));
    match &h.last_sweep {
        Some(sweep) => {
            let possible = sweep.pairs * 2;
            lines.push(Line::from(format!(
                "Last sweep             #{} took {:.1}s over {} pairs",
                sweep.sweep,
                sweep.sweep_took.as_secs_f64(),
                sweep.pairs
            )));
            lines.push(Line::styled(
                format!(
                    "Books usable           {} of at most {possible} ({} kept current by stream)",
                    sweep.live_books, sweep.streamed_books
                ),
                if sweep.live_books * 10 >= possible * 9 {
                    GOOD
                } else {
                    WARN
                },
            ));
        }
        None => lines.push(Line::from(
            "Last sweep             first sweep still running",
        )),
    }
    frame.render_widget(
        Paragraph::new(lines).block(Block::bordered().title(" Health ")),
        area,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    fn row(title: &str, profit: i64, confirmed: bool) -> Opportunity {
        Opportunity {
            id: TrackId {
                a: title.to_string(),
                venue_b: VenueId::Predict,
                b: title.to_string(),
                buy_a: 0,
                buy_b: 1,
            },
            title: title.to_string(),
            buy: "PM Yes ≤0.4 + PF No ≤0.5".to_string(),
            sets: Decimal::from(100),
            capital: Decimal::from(90),
            profit: Decimal::from(profit),
            roi: Decimal::from(profit),
            confirmed,
            open_ms: 5_000,
            ages: [Freshness::Live, Freshness::Age(12_000)],
            flags: "ER".to_string(),
            detail: vec!["Settled separately under rules found equivalent.".to_string()],
        }
    }

    fn screen(model: &Model, view: &View) -> String {
        let mut terminal = Terminal::new(TestBackend::new(100, 30)).unwrap();
        let rows = visible(model, view);
        terminal
            .draw(|frame| draw(frame, model, &rows, view))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        buffer
            .content()
            .chunks(100)
            .map(|line| line.iter().map(|c| c.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn view(tab: Tab) -> View {
        View {
            tab,
            sort: Sort::Profit,
            selected: None,
            filter: String::new(),
            filtering: false,
        }
    }

    #[test]
    fn header_counts_only_confirmed_gaps_and_never_sums_them() {
        let model = Model {
            rows: vec![
                row("Alpha", 7, true),
                row("Beta", 9, false),
                row("Gamma", 3, true),
            ],
            pairs: 3,
            venues: vec![VenueId::Predict],
            ..Model::default()
        };
        let text = screen(&model, &view(Tab::Opportunities));
        assert!(
            text.contains("3 open · 2 confirmed · best 7.00 · par assumed"),
            "{text}"
        );
        // 7 + 3 confirmed, 19 in all: neither total may appear.
        assert!(!text.contains("10.00") && !text.contains("19.00"), "{text}");
    }

    #[test]
    fn rows_follow_the_sort_and_the_filter() {
        let model = Model {
            rows: vec![row("Alpha", 1, true), row("Beta", 9, true)],
            pairs: 2,
            ..Model::default()
        };
        let mut v = view(Tab::Opportunities);
        let titles =
            |v: &View| -> Vec<String> { visible(&model, v).into_iter().map(|r| r.title).collect() };
        assert_eq!(titles(&v), ["Beta", "Alpha"]);
        v.filter = "ALP".to_string();
        assert_eq!(titles(&v), ["Alpha"]);
    }

    #[test]
    fn every_tab_draws_on_an_empty_model_and_a_small_terminal() {
        for tab in [Tab::Opportunities, Tab::Coverage, Tab::Health] {
            let text = screen(&Model::default(), &view(tab));
            assert!(text.contains("arbscope"));
            let mut tiny = Terminal::new(TestBackend::new(20, 5)).unwrap();
            tiny.draw(|frame| draw(frame, &Model::default(), &[], &view(tab)))
                .unwrap();
        }
    }
}
