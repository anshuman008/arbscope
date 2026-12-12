//! Checks the sizing optimiser against an independent reference.
//!
//! The reference shares no code with the optimiser: fees are written out again from each
//! venue's published definition, and profit is computed by buying gross shares level by level.
//! It is slow and only handles a grid of quantities, which is the point: the optimiser must do
//! at least as well as every grid point, and its own answer must reproduce under the reference.

use arbscope_core::fees::FeeModel;
use arbscope_core::model::{Ladder, Level};
use arbscope_core::sizing::{Leg, Limits, Outcome, Sizing, optimise};
use proptest::prelude::*;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

const TOLERANCE: Decimal = dec!(0.000001);

/// Cost of ending up with `q` delivered shares: `(spend + fee)`, or `None` if the book is short.
fn reference_cost(levels: &[Level], fee: FeeModel, q: Decimal) -> Option<Decimal> {
    let mut need = q;
    let (mut spend, mut curve_fee) = (Decimal::ZERO, Decimal::ZERO);
    for l in levels {
        if need <= Decimal::ZERO {
            break;
        }
        let p = l.price;
        // Shares received per share bought, and cash fee per share bought, from the docs.
        let (received, cash) = match fee {
            FeeModel::None => (dec!(1), dec!(0)),
            FeeModel::VarianceCurve { rate, exponent } => {
                let mut v = dec!(1);
                for _ in 0..exponent {
                    v *= p * (dec!(1) - p);
                }
                (dec!(1), rate * v)
            }
            FeeModel::ShareMinPrice { rate } => {
                let cheaper = if p < dec!(0.5) { p } else { dec!(1) - p };
                (dec!(1) - rate * cheaper / p, dec!(0))
            }
            FeeModel::NotionalCurve { rate, .. } => (dec!(1), rate * (p * (dec!(1) - p)) * p),
            FeeModel::ComplementOfPrice { rate } => (dec!(1), rate * (dec!(1) - p) * p),
            FeeModel::ShareFlat { rate } => (dec!(1) - rate, dec!(0)),
        };
        let buy = (need / received).min(l.size);
        spend += buy * p;
        curve_fee += buy * cash;
        need -= buy * received;
    }
    if need > TOLERANCE {
        return None;
    }
    let floor = match fee {
        FeeModel::NotionalCurve { floor, .. } => floor,
        _ => dec!(0),
    };
    Some(spend + curve_fee.max(floor))
}

fn reference_profit(
    a: &Ladder,
    fa: FeeModel,
    b: &Ladder,
    fb: FeeModel,
    q: Decimal,
) -> Option<Decimal> {
    Some(q - reference_cost(a.levels(), fa, q)? - reference_cost(b.levels(), fb, q)?)
}

fn ladder() -> impl Strategy<Value = Ladder> {
    // 1–4 levels, prices in whole cents, sizes in quarter shares.
    prop::collection::btree_map(1u32..100, 1u32..200, 1..5).prop_map(|levels| {
        Ladder::new(
            levels
                .into_iter()
                .map(|(cents, quarters)| Level {
                    price: Decimal::new(cents.into(), 2),
                    size: Decimal::new(i64::from(quarters) * 25, 2),
                })
                .collect(),
        )
        .unwrap()
    })
}

fn fee() -> impl Strategy<Value = FeeModel> {
    prop_oneof![
        Just(FeeModel::None),
        (0u32..=10, 1u32..=2).prop_map(|(r, exponent)| FeeModel::VarianceCurve {
            rate: Decimal::new(r.into(), 2),
            exponent
        }),
        (0u32..=5).prop_map(|r| FeeModel::ShareMinPrice {
            rate: Decimal::new(r.into(), 2)
        }),
        (0u32..=4, 0u32..=50).prop_map(|(r, f)| FeeModel::NotionalCurve {
            rate: Decimal::new(r.into(), 2),
            floor: Decimal::new(f.into(), 2)
        }),
        (0u32..=5).prop_map(|r| FeeModel::ComplementOfPrice {
            rate: Decimal::new(r.into(), 2)
        }),
        (0u32..=3).prop_map(|r| FeeModel::ShareFlat {
            rate: Decimal::new(r.into(), 2)
        }),
    ]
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

fn chosen(outcome: &Outcome) -> Option<&Sizing> {
    match outcome {
        Outcome::Opportunity(s) | Outcome::Unprofitable { best: s } => Some(s),
        _ => None,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn optimiser_matches_the_reference(a in ladder(), fa in fee(), b in ladder(), fb in fee()) {
        let outcome = optimise(leg(&a, fa), leg(&b, fb), Limits::default());
        let sizing = chosen(&outcome).expect("two non-empty ladders always size");

        // 1. The reported trade is real: the reference prices it the same.
        let reference = reference_profit(&a, fa, &b, fb, sizing.sets)
            .expect("the chosen quantity fits both books");
        prop_assert!((reference - sizing.profit).abs() <= TOLERANCE,
            "optimiser says {} for {} sets, reference says {}", sizing.profit, sizing.sets, reference);
        prop_assert_eq!(sizing.profit, sizing.sets - sizing.capital);

        // 2. Nothing on a quarter-share grid beats it.
        let mut q = dec!(0.25);
        let mut best_on_grid: Option<(Decimal, Decimal)> = None;
        while let Some(profit) = reference_profit(&a, fa, &b, fb, q) {
            if best_on_grid.is_none_or(|(_, best)| profit > best) {
                best_on_grid = Some((q, profit));
            }
            q += dec!(0.25);
        }
        if let Some((q, profit)) = best_on_grid {
            // An unprofitable outcome reports the least-bad breakpoint, which a tiny trade can
            // beat; only a profitable grid point is a real miss.
            if profit > TOLERANCE {
                prop_assert!(sizing.profit >= profit - TOLERANCE,
                    "grid finds {} at {} sets, optimiser found {} at {}", profit, q, sizing.profit, sizing.sets);
                let is_opportunity = matches!(outcome, Outcome::Opportunity(_));
                prop_assert!(is_opportunity);
            }
        }

        // 3. No profit when no pair of prices sums below one.
        let cheapest = a.best().unwrap().price + b.best().unwrap().price;
        if cheapest >= dec!(1) {
            let unprofitable = matches!(outcome, Outcome::Unprofitable { .. });
            prop_assert!(unprofitable);
        }
    }

    #[test]
    fn capital_cap_is_never_exceeded(a in ladder(), b in ladder(), fa in fee(), cap in 1u32..5000) {
        let cap = Decimal::new(cap.into(), 2);
        let limits = Limits { max_capital: Some(cap), set_increment: None };
        if let Some(s) = chosen(&optimise(leg(&a, fa), leg(&b, FeeModel::None), limits)) {
            prop_assert!(s.capital <= cap, "capital {} over cap {}", s.capital, cap);
        }
    }

    #[test]
    fn order_minimums_are_met(a in ladder(), b in ladder(), fa in fee(), min in 1u32..3000) {
        let min = Decimal::new(min.into(), 2);
        let mut la = leg(&a, fa);
        la.min_notional = min;
        if let Some(s) = chosen(&optimise(la, leg(&b, FeeModel::None), Limits::default())) {
            prop_assert!(s.leg_a.spend >= min, "spend {} under minimum {}", s.leg_a.spend, min);
        }
    }
}
