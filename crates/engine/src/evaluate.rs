//! Prices a pair against one snapshot of each venue's book.

use arbscope_core::sizing::{self, Leg, Limits, Outcome};
use arbscope_core::terms::MarketTerms;
use arbscope_venues::BookSnapshot;
use serde::Serialize;

use crate::matcher::Pair;

/// One way to build a complete set: buy `buy_a` on `a` and `buy_b` on `b` (outcome indices).
#[derive(Clone, Debug, Serialize)]
pub struct Quote {
    pub buy_a: usize,
    pub buy_b: usize,
    pub outcome: Outcome,
}

/// Both ways to build a complete set from the pair.
pub fn evaluate(
    pair: &Pair,
    book_a: &BookSnapshot,
    book_b: &BookSnapshot,
    limits: Limits,
) -> [Quote; 2] {
    directions(pair, book_a, book_b, limits, sizing::optimise).map(|(buy_a, buy_b, outcome)| {
        Quote {
            buy_a,
            buy_b,
            outcome,
        }
    })
}

/// Watch only needs profitable outcomes. Even before non-negative fees, a complete
/// set cannot earn anything if the two cheapest complementary asks cost a dollar.
/// Deeper asks only cost more. Keep full diagnostic sizing for public evaluate().
pub(crate) fn watch_outcomes(
    pair: &Pair,
    book_a: &BookSnapshot,
    book_b: &BookSnapshot,
    limits: Limits,
) -> [Option<Outcome>; 2] {
    directions(pair, book_a, book_b, limits, |a, b, limits| {
        let cost = a.asks.best()?.price + b.asks.best()?.price;
        (cost < rust_decimal::Decimal::ONE).then(|| sizing::optimise(a, b, limits))
    })
    .map(|(_, _, outcome)| outcome)
}

fn directions<T>(
    pair: &Pair,
    book_a: &BookSnapshot,
    book_b: &BookSnapshot,
    mut limits: Limits,
    price: impl Fn(Leg<'_>, Leg<'_>, Limits) -> T,
) -> [(usize, usize, T); 2] {
    // A venue that trades whole contracts cannot fill a fraction of a set.
    if limits.set_increment.is_none() {
        limits.set_increment = [pair.a.venue, pair.b.venue]
            .into_iter()
            .find_map(|venue| venue.size_increment());
    }
    [0, 1].map(|buy_a| {
        let buy_b = pair.complement_on_b(buy_a);
        let outcome = price(
            leg(book_a, buy_a, &pair.terms_a),
            leg(book_b, buy_b, &pair.terms_b),
            limits,
        );
        (buy_a, buy_b, outcome)
    })
}

fn leg<'a>(book: &'a BookSnapshot, outcome: usize, terms: &MarketTerms) -> Leg<'a> {
    Leg {
        asks: &book.asks[outcome],
        fee: terms.fee,
        min_notional: terms.min_notional,
        min_size: terms.min_size,
        fixed_cost: terms.fixed_cost,
    }
}

/// Milliseconds between the two books' arrival.
pub fn skew_ms(book_a: &BookSnapshot, book_b: &BookSnapshot) -> i64 {
    i64::try_from(
        book_a
            .received
            .duration_since(book_b.received)
            .as_millis()
            .abs(),
    )
    .unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{Policy, pair, tests::listing};
    use arbscope_core::model::{Ladder, Level};
    use arbscope_venues::VenueId;
    use jiff::Timestamp;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn book(first: &[(Decimal, Decimal)], second: &[(Decimal, Decimal)]) -> BookSnapshot {
        let ladder = |levels: &[(Decimal, Decimal)]| {
            Ladder::new(
                levels
                    .iter()
                    .map(|&(price, size)| Level { price, size })
                    .collect(),
            )
            .unwrap()
        };
        BookSnapshot {
            asks: [ladder(first), ladder(second)],
            venue_time: None,
            received: Timestamp::now(),
        }
    }

    #[test]
    fn buys_one_outcome_on_each_venue_following_the_label_mapping() {
        let rules = "Resolves Yes if it happens.";
        let a = listing(VenueId::Polymarket, ["Yes", "No"], rules);
        // The other venue lists the same outcomes the other way round.
        let b = listing(VenueId::Predict, ["No", "Yes"], rules);
        let pair = pair(&a, &b, Policy::default()).unwrap();
        // a: Yes 0.40, No 0.65.  b: No 0.55 (index 0), Yes 0.50 (index 1).
        let book_a = book(&[(dec!(0.40), dec!(100))], &[(dec!(0.65), dec!(100))]);
        let book_b = book(&[(dec!(0.55), dec!(50))], &[(dec!(0.50), dec!(100))]);
        let quotes = evaluate(&pair, &book_a, &book_b, Limits::default());

        // Yes on a (0.40) + No on b (0.55, index 0) = 0.95: 50 sets, limited by b's depth.
        assert_eq!((quotes[0].buy_a, quotes[0].buy_b), (0, 0));
        let Outcome::Opportunity(sizing) = &quotes[0].outcome else {
            panic!("expected an opportunity, got {:?}", quotes[0].outcome);
        };
        assert_eq!(sizing.sets, dec!(50));
        assert_eq!(sizing.profit, dec!(2.50));

        // No on a (0.65) + Yes on b (0.50, index 1) = 1.15: a loss.
        assert_eq!((quotes[1].buy_a, quotes[1].buy_b), (1, 1));
        assert!(matches!(quotes[1].outcome, Outcome::Unprofitable { .. }));
    }

    #[test]
    fn a_venue_trading_whole_contracts_is_sized_in_whole_sets() {
        let rules = "Resolves Yes if it happens.";
        let a = listing(VenueId::Polymarket, ["Yes", "No"], rules);
        let b = listing(VenueId::World, ["Yes", "No"], rules);
        let pair = pair(&a, &b, Policy::default()).unwrap();
        let book_a = book(&[(dec!(0.40), dec!(100))], &[(dec!(0.65), dec!(100))]);
        // World quotes 13.442464 contracts of No at 0.50.
        let book_b = book(&[(dec!(0.70), dec!(20))], &[(dec!(0.50), dec!(13.442464))]);
        let quotes = evaluate(&pair, &book_a, &book_b, Limits::default());
        let Outcome::Opportunity(sizing) = &quotes[0].outcome else {
            panic!("expected an opportunity, got {:?}", quotes[0].outcome);
        };
        assert_eq!(sizing.sets, dec!(13));
        assert_eq!(sizing.profit, dec!(1.30));
    }

    #[test]
    fn watch_screen_preserves_full_sizing_opportunities() {
        let rules = "Resolves Yes if it happens.";
        let a = listing(VenueId::Polymarket, ["Yes", "No"], rules);
        for labels in [["Yes", "No"], ["No", "Yes"]] {
            let b = listing(VenueId::Predict, labels, rules);
            let pair = pair(&a, &b, Policy::default()).unwrap();
            for cents in 1..99 {
                let ask = Decimal::new(cents, 2);
                let x = book(&[(ask, dec!(10)), (dec!(0.99), dec!(40))], &[]);
                let y = book(&[(dec!(0.4), dec!(10))], &[(dec!(0.6), dec!(10))]);
                let full = evaluate(&pair, &x, &y, Limits::default());
                let fast = watch_outcomes(&pair, &x, &y, Limits::default());
                assert!(fast[1].is_none());
                assert_eq!(
                    fast[0].is_some(),
                    ask + y.asks[full[0].buy_b].best().unwrap().price < Decimal::ONE
                );
                for (q, o) in full.into_iter().zip(fast) {
                    if let Some(o) = o {
                        assert_eq!(o, q.outcome);
                    } else {
                        assert!(!matches!(q.outcome, Outcome::Opportunity(_)));
                    }
                }
            }
        }
    }

    /// Compare on identical books. Timings depend on hardware and are never CI thresholds.
    #[test]
    #[ignore = "manual release benchmark"]
    fn watch_sizing_benchmark() {
        use std::hint::black_box;
        use std::time::Instant;
        let rules = "Resolves Yes if it happens.";
        let a = listing(VenueId::Polymarket, ["Yes", "No"], rules);
        let b = listing(VenueId::Predict, ["Yes", "No"], rules);
        let pair = pair(&a, &b, Policy::default()).unwrap();
        let levels = |start: i64, count: i64| {
            (0..count)
                .map(|i| (Decimal::new(start + i, 3), Decimal::from(i + 1)))
                .collect::<Vec<_>>()
        };
        let x = book(&levels(450, 40), &levels(570, 40));
        let books = [
            book(&levels(440, 20), &levels(560, 20)),
            book(&levels(440, 20), &levels(540, 20)),
        ];
        for pass in 0..6 {
            for fast in [pass % 2 == 0, pass % 2 != 0] {
                let start = Instant::now();
                let mut count = 0;
                for i in 0..2000 {
                    let y = black_box(&books[usize::from(i % 20 == 0)]);
                    let outcomes = if fast {
                        watch_outcomes(&pair, &x, y, Limits::default())
                    } else {
                        evaluate(&pair, &x, y, Limits::default()).map(|q| Some(q.outcome))
                    };
                    count += black_box(outcomes)
                        .iter()
                        .filter(|o| matches!(o, Some(Outcome::Opportunity(_))))
                        .count();
                }
                let elapsed = start.elapsed();
                assert_eq!(count, 100);
                println!("fast={fast} elapsed={elapsed:?}");
            }
        }
    }
}
