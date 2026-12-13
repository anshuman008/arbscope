//! Deserialisers for the loose JSON venues send.

use std::str::FromStr;

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// A decimal sent as a JSON string or number. Numbers go through their shortest text form, so
/// `0.839` stays `0.839` rather than picking up binary floating-point noise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Num(pub Decimal);

impl<'de> Deserialize<'de> for Num {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(d)?;
        parse(&value)
            .map(Num)
            .ok_or_else(|| serde::de::Error::custom(format!("not a decimal: {value}")))
    }
}

fn parse(value: &Value) -> Option<Decimal> {
    let text = match value {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        _ => return None,
    };
    Decimal::from_str(&text)
        .or_else(|_| Decimal::from_scientific(&text))
        .ok()
}

pub fn decimal_opt<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Decimal>, D::Error> {
    Ok(Option::<Num>::deserialize(d)?.map(|n| n.0))
}

/// A list that may arrive JSON-encoded inside a string (Gamma does this).
pub fn json_list<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    match Option::<Value>::deserialize(d)? {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(s)) => serde_json::from_str(&s).map_err(serde::de::Error::custom),
        Some(v) => serde_json::from_value(v).map_err(serde::de::Error::custom),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn numbers_keep_their_written_value() {
        let got: Vec<Num> = serde_json::from_str(r#"[0.839, "0.07", 1238, 1e-7]"#).unwrap();
        let got: Vec<Decimal> = got.into_iter().map(|n| n.0).collect();
        assert_eq!(got, [dec!(0.839), dec!(0.07), dec!(1238), dec!(0.0000001)]);
        assert!(serde_json::from_str::<Num>("true").is_err());
        assert!(serde_json::from_str::<Num>(r#""abc""#).is_err());
    }
}
