//! How many complete sets to buy, and what they earn.
//!
//! One share of an outcome on venue A plus one share of its complement on venue B is a complete
//! set: it pays one unit of collateral whichever way the proposition resolves. We choose the
//! number of sets `q` **delivered on both legs** that maximises
//!
//! ```text
//! profit(q) = q − spend_A(q) − spend_B(q) − fee_A(q) − fee_B(q) − fixed        (q > 0)
//! profit(0) = 0
//! ```
//!
//! where `fee(q) = max(curve(q), floor)`. This is not a greedy walk. A fee floor is sunk once
//! paid, so a level whose marginal edge looks negative after the nominal fee can still add
//! profit, and share-denominated fees mean a level of 100 gross shares delivers fewer than 100
//! sets.
//!
//! With a non-decreasing cost per delivered share down each ladder, `spend` and `curve` are
//! convex and piecewise linear in `q`, so `profit` is concave on `q > 0` and is maximised at a
//! breakpoint: the end of a level on either leg, the point where a fee curve crosses its floor,
//! or a bound imposed by an order minimum or the notional cap. The optimiser evaluates every
//! breakpoint. Each one is an achievable trade, so the reported profit is never overstated even
//! for a fee model that breaks the convexity assumption.
//!
//! Rounding is always against the trader: quantities round down, the cap and minimums are
//! applied conservatively.

use rust_decimal::{Decimal, RoundingStrategy};
use serde::Serialize;

use crate::fees::FeeModel;
use crate::model::{Ladder, Level};

/// Precision of solved (interpolated) quantities.
const SOLVE_DP: u32 = 8;
/// Solved quantities within this precision of a round number snap to it when that is valid.
const SNAP_DP: u32 = 6;
/// Precision of gross share amounts within a partly taken level.
const GROSS_DP: u32 = 12;

/// One leg: the asks we would lift and the venue's order rules.
#[derive(Clone, Copy, Debug)]
pub struct Leg<'a> {
    pub asks: &'a Ladder,
    pub fee: FeeModel,
    /// Smallest order the venue accepts, in collateral spent on shares.
    pub min_notional: Decimal,
    /// Smallest order the venue accepts, in gross shares.
    pub min_size: Decimal,
    /// Flat cost of placing the order (network fees), in collateral units.
    pub fixed_cost: Decimal,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Limits {
    /// Cap on total capital committed across both legs, fees included.
    pub max_capital: Option<Decimal>,
    /// Sets are rounded down to a multiple of this.
    pub set_increment: Option<Decimal>,
}

/// What one leg of the chosen trade looks like.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct LegFill {
    /// Shares bought from the book.
    pub gross_shares: Decimal,
    /// Collateral paid for those shares.
    pub spend: Decimal,
    /// Cash fee, after the order floor.
    pub fee: Decimal,
    /// Whether the floor, not the curve, set the fee.
    pub fee_floor_applied: bool,
    /// The worst price paid.
    pub limit_price: Decimal,
    /// Ask levels touched.
    pub levels: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Sizing {
    /// Complete sets delivered on both legs.
    pub sets: Decimal,
    pub leg_a: LegFill,
    pub leg_b: LegFill,
    pub fixed: Decimal,
    /// Everything paid: both spends, both fees, fixed costs.
    pub capital: Decimal,
    /// `sets − capital`.
    pub profit: Decimal,
    /// Which leg ran out of depth first, if the trade was limited by depth.
    pub depth_limited_by: Option<LegId>,
}

impl Sizing {
    /// Profit over capital committed.
    pub fn roi(&self) -> Decimal {
        if self.capital.is_zero() {
            Decimal::ZERO
        } else {
            self.profit / self.capital
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LegId {
    A,
    B,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Outcome {
    /// A leg has no asks.
    OneSided {
        empty: LegId,
    },
    /// No quantity satisfies both venues' order minimums within the books and the cap.
    BelowMinimum,
    /// The best feasible trade loses money. `best` is that trade.
    Unprofitable {
        best: Sizing,
    },
    Opportunity(Sizing),
}

/// A ladder re-expressed in delivered shares.
struct Curve {
    segments: Vec<Segment>,
    total_delivered: Decimal,
    floor: Decimal,
}

struct Segment {
    price: Decimal,
    gross: Decimal,
    delivered: Decimal,
    spend: Decimal,
    cash_fee: Decimal,
    /// Shares delivered per gross share.
    factor: Decimal,
    /// Cash fee per gross share.
    cash_rate: Decimal,
}

/// Cumulative totals after taking `q` delivered shares from a curve.
#[derive(Clone, Copy, Default)]
struct Taken {
    gross: Decimal,
    spend: Decimal,
    curve_fee: Decimal,
    limit_price: Decimal,
    levels: usize,
}

impl Curve {
    fn new(asks: &[Level], fee: FeeModel) -> Self {
        let mut segments = Vec::with_capacity(asks.len());
        let mut total_delivered = Decimal::ZERO;
        for l in asks {
            let factor = fee.delivery_factor(l.price);
            if factor <= Decimal::ZERO {
                // A fee that eats the whole fill makes this and every deeper level unusable.
                break;
            }
            let delivered = l.size * factor;
            total_delivered += delivered;
            segments.push(Segment {
                price: l.price,
                gross: l.size,
                delivered,
                spend: l.price * l.size,
                cash_fee: fee.cash_per_share(l.price) * l.size,
                factor,
                cash_rate: fee.cash_per_share(l.price),
            });
        }
        Self {
            segments,
            total_delivered,
            floor: fee.order_floor(),
        }
    }

    /// Totals for `q` delivered shares. `q` must not exceed `total_delivered`.
    fn take(&self, q: Decimal) -> Taken {
        let mut t = Taken::default();
        let mut left = q;
        for s in &self.segments {
            if left <= Decimal::ZERO {
                break;
            }
            if left >= s.delivered {
                t.gross += s.gross;
                t.spend += s.spend;
                t.curve_fee += s.cash_fee;
            } else {
                // Part of a level: work from gross shares so cash-fee venues (factor 1) stay
                // exact, and round the gross amount up so cost is never understated.
                let gross = (left / s.factor)
                    .round_dp_with_strategy(GROSS_DP, RoundingStrategy::AwayFromZero)
                    .min(s.gross);
                t.gross += gross;
                t.spend += s.price * gross;
                t.curve_fee += s.cash_rate * gross;
            }
            let part = left.min(s.delivered);
            t.limit_price = s.price;
            t.levels += 1;
            left -= part;
        }
        t
    }

    fn fee(&self, taken: &Taken) -> Decimal {
        taken.curve_fee.max(self.floor)
    }

    /// Cumulative delivered quantity at the end of each level.
    fn level_ends(&self) -> impl Iterator<Item = Decimal> + '_ {
        self.segments.iter().scan(Decimal::ZERO, |acc, s| {
            *acc += s.delivered;
            Some(*acc)
        })
    }
}

/// Sizes the trade that buys `a` and `b` together. See the module docs for the objective.
pub fn optimise(a: Leg, b: Leg, limits: Limits) -> Outcome {
    if a.asks.is_empty() {
        return Outcome::OneSided { empty: LegId::A };
    }
    if b.asks.is_empty() {
        return Outcome::OneSided { empty: LegId::B };
    }
    let (ca, cb) = (
        Curve::new(a.asks.levels(), a.fee),
        Curve::new(b.asks.levels(), b.fee),
    );
    let depth = ca.total_delivered.min(cb.total_delivered);
    if depth <= Decimal::ZERO {
        return Outcome::BelowMinimum;
    }
    let fixed = a.fixed_cost + b.fixed_cost;
    let build = |q: Decimal| build(q, &ca, &cb, fixed, depth);

    // Breakpoints of the cost functions on (0, depth]. Between two consecutive breakpoints,
    // every quantity below is linear in q once the fee-floor crossings are included.
    let mut points: Vec<Decimal> = ca
        .level_ends()
        .chain(cb.level_ends())
        .filter(|q| *q < depth)
        .collect();
    points.push(depth);
    sort_dedup(&mut points);
    for curve in [&ca, &cb] {
        if let Some(q) = crossing(&points, curve.floor, |q| curve.take(q).curve_fee) {
            points.push(q);
        }
    }
    sort_dedup(&mut points);

    // Feasible range [lo, hi] from order minimums and the capital cap.
    let mut lo = Decimal::ZERO;
    for (leg, curve) in [(&a, &ca), (&b, &cb)] {
        for (target, measure) in [
            (
                leg.min_notional,
                (|t: &Taken| t.spend) as fn(&Taken) -> Decimal,
            ),
            (leg.min_size, |t: &Taken| t.gross),
        ] {
            if target <= Decimal::ZERO {
                continue;
            }
            match first_reaching(&points, target, |q| measure(&curve.take(q))) {
                Some(q) => lo = lo.max(q),
                None => return Outcome::BelowMinimum,
            }
        }
    }
    let mut hi = depth;
    if let Some(cap) = limits.max_capital {
        match last_within(&points, cap, |q| build(q).capital) {
            Some(q) => hi = hi.min(q),
            None => return Outcome::BelowMinimum,
        }
    }

    // With an increment, the best grid point next to a breakpoint can be on either side of it.
    let round = |q: Decimal| match limits.set_increment {
        Some(inc) if inc > Decimal::ZERO => {
            let below = (q / inc).floor() * inc;
            [below, below + inc]
        }
        _ => [q, q],
    };
    let best = points
        .iter()
        .copied()
        .chain([lo, hi])
        .filter(|q| *q >= lo && *q <= hi)
        .flat_map(round)
        .filter(|q| *q > Decimal::ZERO && *q >= lo && *q <= hi)
        .map(build)
        .max_by(|x, y| x.profit.cmp(&y.profit).then(y.sets.cmp(&x.sets)));
    match best {
        None => Outcome::BelowMinimum,
        Some(s) if s.profit > Decimal::ZERO => Outcome::Opportunity(s),
        Some(best) => Outcome::Unprofitable { best },
    }
}

fn build(q: Decimal, ca: &Curve, cb: &Curve, fixed: Decimal, depth: Decimal) -> Sizing {
    let (ta, tb) = (ca.take(q), cb.take(q));
    let fill = |c: &Curve, t: &Taken| {
        let fee = c.fee(t);
        LegFill {
            gross_shares: t.gross,
            spend: t.spend,
            fee,
            fee_floor_applied: fee > t.curve_fee,
            limit_price: t.limit_price,
            levels: t.levels,
        }
    };
    let (leg_a, leg_b) = (fill(ca, &ta), fill(cb, &tb));
    let capital = leg_a.spend + leg_b.spend + leg_a.fee + leg_b.fee + fixed;
    let depth_limited_by = (q == depth).then(|| {
        if ca.total_delivered <= cb.total_delivered {
            LegId::A
        } else {
            LegId::B
        }
    });
    Sizing {
        sets: q,
        leg_a,
        leg_b,
        fixed,
        capital,
        profit: q - capital,
        depth_limited_by,
    }
}

fn sort_dedup(points: &mut Vec<Decimal>) {
    points.sort();
    points.dedup();
}

/// Consecutive `(from, to)` intervals covering `(0, last point]`.
fn intervals(points: &[Decimal]) -> impl Iterator<Item = (Decimal, Decimal)> + '_ {
    std::iter::once(Decimal::ZERO)
        .chain(points.iter().copied())
        .zip(points.iter().copied())
}

fn interpolate(from: Decimal, to: Decimal, f_from: Decimal, f_to: Decimal, y: Decimal) -> Decimal {
    from + (y - f_from) / (f_to - f_from) * (to - from)
}

/// Where a non-decreasing `f` with `f(0) = 0` first exceeds `level`, if strictly inside an
/// interval. `f` must be linear between `points`.
fn crossing(points: &[Decimal], level: Decimal, f: impl Fn(Decimal) -> Decimal) -> Option<Decimal> {
    if level <= Decimal::ZERO {
        return None;
    }
    for (from, to) in intervals(points) {
        let (f_from, f_to) = (f(from), f(to));
        if f_from < level && f_to > level {
            return Some(interpolate(from, to, f_from, f_to, level).round_dp(SOLVE_DP));
        }
    }
    None
}

/// Smallest `q` with `f(q) ≥ target`, rounded up. `None` if the books are too thin.
fn first_reaching(
    points: &[Decimal],
    target: Decimal,
    f: impl Fn(Decimal) -> Decimal,
) -> Option<Decimal> {
    for (from, to) in intervals(points) {
        let (f_from, f_to) = (f(from), f(to));
        if f_to >= target {
            if f_from >= target {
                return Some(from);
            }
            let exact = interpolate(from, to, f_from, f_to, target);
            // Division can leave 9.99999999 where 10 was meant: prefer the tidy value when it
            // really satisfies the constraint.
            let tidy = exact.round_dp(SNAP_DP);
            let q = if tidy <= to && f(tidy) >= target {
                tidy
            } else {
                exact
                    .round_dp_with_strategy(SOLVE_DP, RoundingStrategy::AwayFromZero)
                    .min(to)
            };
            return Some(q);
        }
    }
    None
}

/// Largest `q` with `f(q) ≤ cap`, rounded down. `None` if even the smallest trade exceeds it.
/// `f` may jump at zero (fee floors, fixed costs), so the first interval starts just above it.
fn last_within(
    points: &[Decimal],
    cap: Decimal,
    f: impl Fn(Decimal) -> Decimal,
) -> Option<Decimal> {
    let mut best = None;
    for (from, to) in intervals(points) {
        let f_to = f(to);
        if f_to <= cap {
            best = Some(to);
            continue;
        }
        // The cap falls inside this interval. Extrapolate from its two ends: on the first
        // interval use a point just inside it, because f is not continuous at zero.
        let mut inner = if from.is_zero() {
            to / Decimal::from(1_000_000)
        } else {
            from
        };
        let mut f_inner = f(inner);
        // On a very deep first interval even that point can cost more than the cap while a
        // smaller trade would not: move it towards zero before giving up.
        for _ in 0..3 {
            if !from.is_zero() || f_inner <= cap {
                break;
            }
            inner = (inner / Decimal::from(1_000)).round_dp(SOLVE_DP);
            if inner.is_zero() {
                break;
            }
            f_inner = f(inner);
        }
        if f_inner <= cap && f_to > f_inner {
            let exact = interpolate(inner, to, f_inner, f_to, cap);
            let tidy = exact.round_dp(SNAP_DP);
            let q = if tidy <= to && f(tidy) <= cap {
                tidy
            } else {
                exact.round_dp_with_strategy(SOLVE_DP, RoundingStrategy::ToZero)
            };
            if q > Decimal::ZERO && f(q) <= cap {
                best = Some(q);
            }
        }
        break;
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn ladder(levels: &[(Decimal, Decimal)]) -> Ladder {
        Ladder::new(
            levels
                .iter()
                .map(|&(price, size)| Level { price, size })
                .collect(),
        )
        .unwrap()
    }

    fn leg(asks: &Ladder, fee: FeeModel) -> Leg<'_> {
        Leg {
            asks,
            fee,
            min_notional: dec!(0),
            min_size: dec!(0),
            fixed_cost: dec!(0),
        }
    }

    fn opportunity(outcome: Outcome) -> Sizing {
        match outcome {
            Outcome::Opportunity(s) => s,
            other => panic!("expected an opportunity, got {other:?}"),
        }
    }

    const OPINION: FeeModel = FeeModel::NotionalCurve {
        rate: dec!(0.04),
        floor: dec!(0.25),
    };

    #[test]
    fn plain_complete_set() {
        let (a, b) = (
            ladder(&[(dec!(0.40), dec!(100))]),
            ladder(&[(dec!(0.45), dec!(60))]),
        );
        let s = opportunity(optimise(
            leg(&a, FeeModel::None),
            leg(&b, FeeModel::None),
            Limits::default(),
        ));
        assert_eq!(s.sets, dec!(60));
        assert_eq!(s.capital, dec!(51));
        assert_eq!(s.profit, dec!(9));
        assert_eq!(s.depth_limited_by, Some(LegId::B));
    }

    /// Design review C2: a share fee shrinks the hedge. 100 gross shares at $0.50 with a 2% fee
    /// deliver 98, so only 98 sets exist, and at $0.49 on the other side they lose 2¢.
    #[test]
    fn share_fee_limits_sets_to_delivered_shares() {
        let (a, b) = (
            ladder(&[(dec!(0.50), dec!(100))]),
            ladder(&[(dec!(0.49), dec!(100))]),
        );
        let outcome = optimise(
            leg(&a, FeeModel::ShareMinPrice { rate: dec!(0.02) }),
            leg(&b, FeeModel::None),
            Limits::default(),
        );
        let Outcome::Unprofitable { best } = outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(best.sets, dec!(98));
        assert_eq!(best.leg_a.gross_shares, dec!(100));
        assert_eq!(best.leg_a.spend, dec!(50));
        assert_eq!(best.leg_b.spend, dec!(48.02));
        assert_eq!(best.profit, dec!(-0.02));
    }

    /// Design review C3: once a fee floor is paid, deeper levels that look unprofitable after
    /// the nominal fee still add profit. Greedy stops at 10 sets ($0.15); the optimum is 20.
    #[test]
    fn fee_floor_makes_the_deeper_level_worth_taking() {
        let a = ladder(&[(dec!(0.50), dec!(20))]);
        let b = ladder(&[(dec!(0.46), dec!(10)), (dec!(0.496), dec!(10))]);
        let s = opportunity(optimise(
            leg(&a, OPINION),
            leg(&b, FeeModel::None),
            Limits::default(),
        ));
        assert_eq!(s.sets, dec!(20));
        assert_eq!(s.leg_a.fee, dec!(0.25));
        assert!(s.leg_a.fee_floor_applied);
        assert_eq!(s.profit, dec!(0.19));
    }

    /// The stale Opinion bid seen on 2026-12-14: 20.5 NO at 70¢ against Polymarket YES at 2.2¢.
    /// A commercial scanner sized this as a $100 trade; only the first level pays.
    #[test]
    fn stale_order_is_sized_to_the_level_that_pays() {
        let a = ladder(&[(dec!(0.70), dec!(20.5)), (dec!(0.99), dec!(388))]);
        let b = ladder(&[(dec!(0.022), dec!(525)), (dec!(0.023), dec!(18102))]);
        let s = opportunity(optimise(
            leg(&a, OPINION),
            leg(&b, FeeModel::None),
            Limits::default(),
        ));
        assert_eq!(s.sets, dec!(20.5));
        assert_eq!(s.leg_a.levels, 1);
        assert_eq!(
            s.profit,
            dec!(20.5) - dec!(14.35) - dec!(0.451) - dec!(0.25)
        );
    }

    #[test]
    fn floor_larger_than_the_edge_is_unprofitable() {
        let (a, b) = (
            ladder(&[(dec!(0.50), dec!(4))]),
            ladder(&[(dec!(0.45), dec!(4))]),
        );
        let outcome = optimise(leg(&a, OPINION), leg(&b, FeeModel::None), Limits::default());
        let Outcome::Unprofitable { best } = outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(best.profit, dec!(4) - dec!(3.8) - dec!(0.25));
    }

    #[test]
    fn order_minimum_forces_a_larger_losing_trade() {
        // 10 sets earn 50¢, but venue A needs $10 of notional: 20 sets, the last 10 at a loss.
        let a = ladder(&[(dec!(0.50), dec!(10)), (dec!(0.60), dec!(100))]);
        let b = ladder(&[(dec!(0.45), dec!(1000))]);
        let mut la = leg(&a, FeeModel::None);
        la.min_notional = dec!(11);
        let outcome = optimise(la, leg(&b, FeeModel::None), Limits::default());
        // Needs 5 + 0.6·x = 11 → x = 10 more shares: 20 sets, profit 0.5 − 0.5 = 0.
        let Outcome::Unprofitable { best } = outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(best.sets, dec!(20));
        assert_eq!(best.profit, dec!(0));
    }

    #[test]
    fn minimum_beyond_the_book_is_below_minimum() {
        let (a, b) = (
            ladder(&[(dec!(0.40), dec!(5))]),
            ladder(&[(dec!(0.45), dec!(5))]),
        );
        let mut la = leg(&a, FeeModel::None);
        la.min_notional = dec!(5);
        assert_eq!(
            optimise(la, leg(&b, FeeModel::None), Limits::default()),
            Outcome::BelowMinimum
        );
        let mut lb = leg(&b, FeeModel::None);
        lb.min_size = dec!(6);
        assert_eq!(
            optimise(leg(&a, FeeModel::None), lb, Limits::default()),
            Outcome::BelowMinimum
        );
    }

    #[test]
    fn capital_cap_binds() {
        let (a, b) = (
            ladder(&[(dec!(0.40), dec!(100))]),
            ladder(&[(dec!(0.45), dec!(100))]),
        );
        let limits = Limits {
            max_capital: Some(dec!(17)),
            set_increment: None,
        };
        let s = opportunity(optimise(
            leg(&a, FeeModel::None),
            leg(&b, FeeModel::None),
            limits,
        ));
        assert_eq!(s.sets, dec!(20));
        assert_eq!(s.capital, dec!(17));
        assert_eq!(s.depth_limited_by, None);
    }

    #[test]
    fn a_small_cap_on_a_very_deep_book_still_finds_the_trade() {
        let (a, b) = (
            ladder(&[(dec!(0.40), dec!(1000000000))]),
            ladder(&[(dec!(0.40), dec!(1000000000))]),
        );
        let limits = Limits {
            max_capital: Some(dec!(100)),
            set_increment: None,
        };
        let s = opportunity(optimise(
            leg(&a, FeeModel::None),
            leg(&b, FeeModel::None),
            limits,
        ));
        assert_eq!(s.sets, dec!(125));
        assert_eq!(s.profit, dec!(25));
    }

    #[test]
    fn an_increment_considers_the_grid_point_above_a_breakpoint() {
        // Whole sets only. 5 sets earn 1.00, 6 earn 1.179 (0.1 of it at the dearer level),
        // 10 earn 1.139: the best is the grid point just past the 5.9 breakpoint.
        let (a, b) = (
            ladder(&[(dec!(0.40), dec!(5.9)), (dec!(0.61), dec!(10))]),
            ladder(&[(dec!(0.40), dec!(10))]),
        );
        let limits = Limits {
            max_capital: None,
            set_increment: Some(dec!(1)),
        };
        let s = opportunity(optimise(
            leg(&a, FeeModel::None),
            leg(&b, FeeModel::None),
            limits,
        ));
        assert_eq!(s.sets, dec!(6));
        assert_eq!(s.profit, dec!(1.179));
    }

    #[test]
    fn cap_accounts_for_the_fee_floor() {
        // capital(q) = 0.95·q + 0.25 while the curve fee is under the floor. Cap 9.75 → 10 sets.
        let (a, b) = (
            ladder(&[(dec!(0.50), dec!(100))]),
            ladder(&[(dec!(0.45), dec!(100))]),
        );
        let limits = Limits {
            max_capital: Some(dec!(9.75)),
            set_increment: None,
        };
        let s = opportunity(optimise(leg(&a, OPINION), leg(&b, FeeModel::None), limits));
        assert_eq!(s.sets, dec!(10));
        assert_eq!(s.capital, dec!(9.75));
    }

    #[test]
    fn sets_round_down_to_the_increment() {
        let (a, b) = (
            ladder(&[(dec!(0.40), dec!(10.57))]),
            ladder(&[(dec!(0.45), dec!(30))]),
        );
        let limits = Limits {
            max_capital: None,
            set_increment: Some(dec!(0.1)),
        };
        let s = opportunity(optimise(
            leg(&a, FeeModel::None),
            leg(&b, FeeModel::None),
            limits,
        ));
        assert_eq!(s.sets, dec!(10.5));
    }

    #[test]
    fn fixed_costs_can_erase_the_edge() {
        let (a, b) = (
            ladder(&[(dec!(0.40), dec!(10))]),
            ladder(&[(dec!(0.45), dec!(10))]),
        );
        let mut la = leg(&a, FeeModel::None);
        la.fixed_cost = dec!(2);
        let outcome = optimise(la, leg(&b, FeeModel::None), Limits::default());
        let Outcome::Unprofitable { best } = outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(best.profit, dec!(-0.5));
    }

    #[test]
    fn empty_leg_is_one_sided() {
        let (a, b) = (ladder(&[]), ladder(&[(dec!(0.45), dec!(10))]));
        assert_eq!(
            optimise(
                leg(&a, FeeModel::None),
                leg(&b, FeeModel::None),
                Limits::default()
            ),
            Outcome::OneSided { empty: LegId::A }
        );
    }

    #[test]
    fn no_edge_reports_the_least_bad_trade() {
        let (a, b) = (
            ladder(&[(dec!(0.60), dec!(10))]),
            ladder(&[(dec!(0.45), dec!(10))]),
        );
        assert!(matches!(
            optimise(
                leg(&a, FeeModel::None),
                leg(&b, FeeModel::None),
                Limits::default()
            ),
            Outcome::Unprofitable { .. }
        ));
    }
}
