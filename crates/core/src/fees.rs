//! Taker fee accounting.
//!
//! A venue can charge a buyer in two ways, and they are not interchangeable:
//!
//! - a **cash fee**: extra collateral on top of `price × shares`;
//! - a **share fee**: fewer shares delivered than were bought.
//!
//! A share fee shrinks the hedge. Buying 100 shares at $0.50 with Predict.fun's 2% fee spends
//! $50 and delivers 98 shares, so at most 98 complete sets can be built from that level. Each
//! model therefore exposes a cash fee per gross share and a delivery factor, never a blended
//! "cost per share".

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// How well the fee parameters are known.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeeProvenance {
    /// Read from the venue for this market.
    Exact,
    /// A published ceiling: the real fee is this or lower.
    ConservativeBound,
    /// Not known. The listing is ineligible.
    Unknown,
}

/// A venue's taker fee on a buy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "model", rename_all = "snake_case", deny_unknown_fields)]
pub enum FeeModel {
    /// No taker fee.
    None,
    /// Polymarket: cash `rate × (p(1−p))^exponent` per share.
    VarianceCurve { rate: Decimal, exponent: u32 },
    /// Predict.fun: `rate × min(p, 1−p)` per share, taken in shares.
    ShareMinPrice { rate: Decimal },
    /// Opinion: cash `rate × p(1−p)` of notional, i.e. `rate × p²(1−p)` per share, with a
    /// minimum fee per order.
    NotionalCurve { rate: Decimal, floor: Decimal },
    /// Limitless collateral fee module: cash `rate × (1−p)` of notional, i.e. `rate × p(1−p)`
    /// per share.
    ComplementOfPrice { rate: Decimal },
    /// A flat fraction of the shares bought, taken in shares. Used as a bound where a venue
    /// publishes only a maximum.
    ShareFlat { rate: Decimal },
}

#[derive(Debug, PartialEq, Eq)]
pub enum FeeError {
    Rate(Decimal),
    Exponent(u32),
    Floor(Decimal),
}

impl std::fmt::Display for FeeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rate(rate) => write!(f, "fee rate {rate} is outside [0, {}]", FeeModel::MAX_RATE),
            Self::Exponent(exp) => {
                write!(
                    f,
                    "fee exponent {exp} is outside 1..={}",
                    FeeModel::MAX_EXPONENT
                )
            }
            Self::Floor(floor) => {
                write!(
                    f,
                    "fee floor {floor} is outside [0, {}]",
                    FeeModel::MAX_FLOOR
                )
            }
        }
    }
}

impl std::error::Error for FeeError {}

impl FeeModel {
    pub const MAX_RATE: Decimal = Decimal::from_parts(5, 0, 0, false, 1); // 0.5
    pub const MAX_EXPONENT: u32 = 8;
    pub const MAX_FLOOR: Decimal = Decimal::ONE_HUNDRED;

    /// Rejects parameters no venue could publish. Venue data is untrusted input.
    pub fn validate(&self) -> Result<(), FeeError> {
        let rate_ok = |r: Decimal| {
            if r < Decimal::ZERO || r > Self::MAX_RATE {
                Err(FeeError::Rate(r))
            } else {
                Ok(())
            }
        };
        match *self {
            FeeModel::None => Ok(()),
            FeeModel::VarianceCurve { rate, exponent } => {
                rate_ok(rate)?;
                if (1..=Self::MAX_EXPONENT).contains(&exponent) {
                    Ok(())
                } else {
                    Err(FeeError::Exponent(exponent))
                }
            }
            FeeModel::NotionalCurve { rate, floor } => {
                rate_ok(rate)?;
                if floor < Decimal::ZERO || floor > Self::MAX_FLOOR {
                    Err(FeeError::Floor(floor))
                } else {
                    Ok(())
                }
            }
            FeeModel::ShareMinPrice { rate }
            | FeeModel::ComplementOfPrice { rate }
            | FeeModel::ShareFlat { rate } => rate_ok(rate),
        }
    }

    /// Collateral charged on top of `price` for one gross share, before any order-level floor.
    pub fn cash_per_share(&self, price: Decimal) -> Decimal {
        let variance = price * (Decimal::ONE - price);
        match *self {
            FeeModel::None | FeeModel::ShareMinPrice { .. } | FeeModel::ShareFlat { .. } => {
                Decimal::ZERO
            }
            FeeModel::VarianceCurve { rate, exponent } => {
                rate * (0..exponent).fold(Decimal::ONE, |acc, _| acc * variance)
            }
            FeeModel::NotionalCurve { rate, .. } => rate * price * variance,
            FeeModel::ComplementOfPrice { rate } => rate * variance,
        }
    }

    /// Shares delivered per gross share bought at `price`, in `(0, 1]`.
    pub fn delivery_factor(&self, price: Decimal) -> Decimal {
        match *self {
            FeeModel::ShareMinPrice { rate } => {
                Decimal::ONE - rate * price.min(Decimal::ONE - price) / price
            }
            FeeModel::ShareFlat { rate } => Decimal::ONE - rate,
            _ => Decimal::ONE,
        }
    }

    /// Smallest cash fee charged on any order that fills at all.
    pub fn order_floor(&self) -> Decimal {
        match *self {
            FeeModel::NotionalCurve { floor, .. } => floor,
            _ => Decimal::ZERO,
        }
    }

    /// Collateral needed to end up holding one share bought at `price`, ignoring the floor.
    pub fn cost_per_delivered_share(&self, price: Decimal) -> Decimal {
        (price + self.cash_per_share(price)) / self.delivery_factor(price)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn predict_fee_is_taken_in_shares() {
        // dev.predict.fun/trading/fees: buy 100 at $0.50 with a 2% rate → spend $50, receive 98.
        let fee = FeeModel::ShareMinPrice { rate: dec!(0.02) };
        assert_eq!(fee.cash_per_share(dec!(0.5)), dec!(0));
        assert_eq!(fee.delivery_factor(dec!(0.5)) * dec!(100), dec!(98));
        // Above 50¢ the fee is on the cheaper side: 2% × $0.20 = $0.004 = 0.005 shares at $0.80.
        assert_eq!(fee.delivery_factor(dec!(0.8)), dec!(0.995));
    }

    #[test]
    fn opinion_fee_is_one_percent_of_notional_at_half() {
        let fee = FeeModel::NotionalCurve {
            rate: dec!(0.04),
            floor: dec!(0.25),
        };
        assert_eq!(fee.cash_per_share(dec!(0.5)), dec!(0.005));
        assert_eq!(fee.order_floor(), dec!(0.25));
        assert_eq!(fee.delivery_factor(dec!(0.5)), dec!(1));
    }

    #[test]
    fn limitless_collateral_fee_matches_published_table() {
        // docs.limitless.exchange fees: 5% × (1 − price) of USDC value.
        let fee = FeeModel::ComplementOfPrice { rate: dec!(0.05) };
        for (price, pct_of_notional) in [
            (dec!(0.01), dec!(0.0495)),
            (dec!(0.25), dec!(0.0375)),
            (dec!(0.9), dec!(0.005)),
        ] {
            assert_eq!(fee.cash_per_share(price) / price, pct_of_notional);
        }
    }

    #[test]
    fn polymarket_curve() {
        let fee = FeeModel::VarianceCurve {
            rate: dec!(0.07),
            exponent: 1,
        };
        assert_eq!(fee.cash_per_share(dec!(0.5)), dec!(0.0175));
        let squared = FeeModel::VarianceCurve {
            rate: dec!(0.25),
            exponent: 2,
        };
        assert_eq!(squared.cash_per_share(dec!(0.5)), dec!(0.015625));
    }

    #[test]
    fn rejects_implausible_parameters() {
        assert_eq!(
            FeeModel::ShareFlat { rate: dec!(0.9) }.validate(),
            Err(FeeError::Rate(dec!(0.9)))
        );
        assert_eq!(
            FeeModel::VarianceCurve {
                rate: dec!(0.07),
                exponent: 0
            }
            .validate(),
            Err(FeeError::Exponent(0))
        );
        assert!(
            FeeModel::NotionalCurve {
                rate: dec!(0.04),
                floor: dec!(0.25)
            }
            .validate()
            .is_ok()
        );
    }

    /// The sizing optimiser is exact when buying deeper never gets cheaper per delivered share.
    #[test]
    fn cost_per_delivered_share_rises_with_price() {
        let models = [
            FeeModel::None,
            FeeModel::VarianceCurve {
                rate: dec!(0.5),
                exponent: 1,
            },
            FeeModel::VarianceCurve {
                rate: dec!(0.25),
                exponent: 2,
            },
            FeeModel::ShareMinPrice { rate: dec!(0.1) },
            FeeModel::NotionalCurve {
                rate: dec!(0.04),
                floor: dec!(0.25),
            },
            FeeModel::ComplementOfPrice { rate: dec!(0.05) },
            FeeModel::ShareFlat { rate: dec!(0.03) },
        ];
        for model in models {
            let mut last = Decimal::ZERO;
            for i in 1..1000u32 {
                let cost = model.cost_per_delivered_share(Decimal::new(i.into(), 3));
                assert!(cost >= last, "{model:?} at {i}/1000");
                last = cost;
            }
        }
    }
}
