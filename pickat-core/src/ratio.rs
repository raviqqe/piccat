//! A ratio.

use core::str::FromStr;
use rust_decimal::Decimal;

/// Parses a ratio in the range of [0, 1].
pub fn parse_ratio(value: &str) -> Result<Decimal, String> {
    let number = Decimal::from_str(value).map_err(|error| error.to_string())?;

    if number < Decimal::ZERO || number > Decimal::ONE {
        return Err(format!("{number} is not in the range [0, 1]"));
    }

    Ok(number)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_zero() {
        assert_eq!(parse_ratio("0").unwrap(), Decimal::ZERO);
    }

    #[test]
    fn parse_one() {
        assert_eq!(parse_ratio("1").unwrap(), Decimal::ONE);
    }

    #[test]
    fn parse_fractional() {
        assert_eq!(parse_ratio("0.055").unwrap(), Decimal::new(55, 3));
    }

    #[test]
    fn reject_negative() {
        assert!(parse_ratio("-0.1").is_err());
    }

    #[test]
    fn reject_over_one() {
        assert!(parse_ratio("1.1").is_err());
    }

    #[test]
    fn reject_non_numeric() {
        assert!(parse_ratio("abc").is_err());
    }
}
