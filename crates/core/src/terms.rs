//! The rules a venue applies to a taker order on one market.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::fees::{FeeModel, FeeProvenance};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketTerms {
    pub fee: FeeModel,
    pub fee_provenance: FeeProvenance,
    /// Smallest order, in collateral spent on shares.
    pub min_notional: Decimal,
    /// Smallest order, in gross shares.
    pub min_size: Decimal,
    /// Flat cost of placing one order (network fees), in collateral units.
    pub fixed_cost: Decimal,
    /// Marketable orders are held before matching, so the observed book may not be the one hit.
    pub taker_delay: bool,
    /// Collateral token symbol, for display.
    pub collateral: String,
}

impl MarketTerms {
    /// Largest minimum or fixed cost taken seriously, in collateral units.
    pub const MAX_AMOUNT: Decimal = Decimal::from_parts(1_000_000, 0, 0, false, 0);

    /// Rejects terms no venue could publish. Terms come from venues and from capture files:
    /// both are untrusted input.
    pub fn validate(&self) -> Result<(), String> {
        self.fee.validate().map_err(|e| e.to_string())?;
        for (name, amount) in [
            ("minimum notional", self.min_notional),
            ("minimum size", self.min_size),
            ("fixed cost", self.fixed_cost),
        ] {
            if amount < Decimal::ZERO || amount > Self::MAX_AMOUNT {
                return Err(format!(
                    "{name} {amount} is outside [0, {}]",
                    Self::MAX_AMOUNT
                ));
            }
        }
        Ok(())
    }
}
