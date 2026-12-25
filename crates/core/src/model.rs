//! Order-book primitives. Construction validates; malformed data is rejected, never repaired.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Deepest ladder accepted from a venue. Bounds evaluation cost on untrusted input.
pub const MAX_LADDER_DEPTH: usize = 2_000;
/// Largest level size accepted, in shares. Keeps every product inside `Decimal`'s range.
pub const MAX_LEVEL_SIZE: Decimal = Decimal::from_parts(1_000_000_000, 0, 0, false, 0);
/// Finest price or size precision accepted.
pub const MAX_SCALE: u32 = 12;

/// A side of a binary proposition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Yes,
    No,
}

impl Side {
    pub fn flip(self) -> Self {
        match self {
            Side::Yes => Side::No,
            Side::No => Side::Yes,
        }
    }
}

impl std::fmt::Display for Side {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Side::Yes => "YES",
            Side::No => "NO",
        })
    }
}

/// `size` gross shares offered at `price` collateral units each.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Level {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, PartialEq, Eq)]
pub enum LadderError {
    Price { index: usize, price: Decimal },
    Size { index: usize, size: Decimal },
    Scale { index: usize },
    Depth(usize),
    DuplicatePrice(Decimal),
}

impl std::fmt::Display for LadderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Price { index, price } => {
                write!(f, "level {index}: price {price} is outside (0, 1)")
            }
            Self::Size { index, size } => {
                write!(
                    f,
                    "level {index}: size {size} is not in (0, {MAX_LEVEL_SIZE}]"
                )
            }
            Self::Scale { index } => {
                write!(f, "level {index}: more than {MAX_SCALE} decimal places")
            }
            Self::Depth(depth) => {
                write!(f, "ladder has {depth} levels, more than {MAX_LADDER_DEPTH}")
            }
            Self::DuplicatePrice(price) => write!(f, "price {price} appears more than once"),
        }
    }
}

impl std::error::Error for LadderError {}

/// An ask ladder: validated, cheapest first, one level per price.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<Level>")]
pub struct Ladder(Vec<Level>);

impl TryFrom<Vec<Level>> for Ladder {
    type Error = LadderError;

    /// A ladder read back from a file is validated like any other.
    fn try_from(levels: Vec<Level>) -> Result<Self, LadderError> {
        Self::new(levels)
    }
}

impl Ladder {
    /// Validates and sorts `levels`. Any invalid level rejects the whole ladder: a book that is
    /// partly wrong cannot be trusted to be otherwise right.
    pub fn new(mut levels: Vec<Level>) -> Result<Self, LadderError> {
        if levels.len() > MAX_LADDER_DEPTH {
            return Err(LadderError::Depth(levels.len()));
        }
        for (index, l) in levels.iter().enumerate() {
            if l.price <= Decimal::ZERO || l.price >= Decimal::ONE {
                return Err(LadderError::Price {
                    index,
                    price: l.price,
                });
            }
            if l.size <= Decimal::ZERO || l.size > MAX_LEVEL_SIZE {
                return Err(LadderError::Size {
                    index,
                    size: l.size,
                });
            }
            if l.price.scale() > MAX_SCALE || l.size.scale() > MAX_SCALE {
                return Err(LadderError::Scale { index });
            }
        }
        levels.sort_by(|a, b| a.price.cmp(&b.price));
        if let Some(w) = levels.windows(2).find(|w| w[0].price == w[1].price) {
            return Err(LadderError::DuplicatePrice(w[0].price));
        }
        Ok(Self(levels))
    }

    /// The ask ladder implied by a complementary binary book's bids on the other outcome: a bid
    /// at `p` for `q` shares is an ask at `1 − p` for the same `q`.
    pub fn from_complement_bids(bids: Vec<Level>) -> Result<Self, LadderError> {
        // A bid outside (0, 1) has no complement; checking first also keeps the subtraction
        // from overflowing on a hostile price.
        if let Some((index, _)) = bids
            .iter()
            .enumerate()
            .find(|(_, b)| b.price <= Decimal::ZERO || b.price >= Decimal::ONE)
        {
            let price = bids[index].price;
            return Err(LadderError::Price { index, price });
        }
        Self::new(
            bids.into_iter()
                .map(|b| Level {
                    price: Decimal::ONE - b.price,
                    size: b.size,
                })
                .collect(),
        )
    }

    pub fn levels(&self) -> &[Level] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn best(&self) -> Option<Level> {
        self.0.first().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn lv(price: Decimal, size: Decimal) -> Level {
        Level { price, size }
    }

    #[test]
    fn sorts_cheapest_first() {
        let l = Ladder::new(vec![lv(dec!(0.6), dec!(5)), lv(dec!(0.5), dec!(2))]).unwrap();
        assert_eq!(l.best(), Some(lv(dec!(0.5), dec!(2))));
    }

    #[test]
    fn rejects_rather_than_repairs() {
        assert!(matches!(
            Ladder::new(vec![lv(dec!(0.5), dec!(1)), lv(dec!(1), dec!(1))]),
            Err(LadderError::Price { index: 1, .. })
        ));
        assert!(matches!(
            Ladder::new(vec![lv(dec!(0.5), dec!(0))]),
            Err(LadderError::Size { .. })
        ));
        assert_eq!(
            Ladder::new(vec![lv(dec!(0.5), dec!(1)), lv(dec!(0.50), dec!(2))]),
            Err(LadderError::DuplicatePrice(dec!(0.5)))
        );
    }

    #[test]
    fn complement_bids_become_asks() {
        // A 30¢ bid for 21 YES is a 70¢ ask for 21 NO.
        let asks =
            Ladder::from_complement_bids(vec![lv(dec!(0.01), dec!(388)), lv(dec!(0.30), dec!(21))])
                .unwrap();
        assert_eq!(
            asks.levels(),
            [lv(dec!(0.70), dec!(21)), lv(dec!(0.99), dec!(388))]
        );
    }
}
