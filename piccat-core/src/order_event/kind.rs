//! An order event kind.

mod error;

pub use self::error::OrderEventKindError;
use core::{
    fmt::{self, Display, Formatter},
    str::FromStr,
};

/// An order event kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrderEventKind {
    /// An acceptance of an order.
    Acceptance,
    /// An execution of an order.
    Execution,
    /// A commission of an execution.
    Commission,
    /// A cancellation of an order.
    Cancellation,
    /// A rejection of an order.
    Rejection,
}

impl Display for OrderEventKind {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str(match self {
            Self::Acceptance => "acceptance",
            Self::Execution => "execution",
            Self::Commission => "commission",
            Self::Cancellation => "cancellation",
            Self::Rejection => "rejection",
        })
    }
}

impl FromStr for OrderEventKind {
    type Err = OrderEventKindError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "acceptance" => Ok(Self::Acceptance),
            "execution" => Ok(Self::Execution),
            "commission" => Ok(Self::Commission),
            "cancellation" => Ok(Self::Cancellation),
            "rejection" => Ok(Self::Rejection),
            _ => Err(OrderEventKindError::Parse(value.into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_kinds() {
        assert_eq!(OrderEventKind::Acceptance.to_string(), "acceptance");
        assert_eq!(OrderEventKind::Execution.to_string(), "execution");
        assert_eq!(OrderEventKind::Commission.to_string(), "commission");
        assert_eq!(OrderEventKind::Cancellation.to_string(), "cancellation");
        assert_eq!(OrderEventKind::Rejection.to_string(), "rejection");
    }

    #[test]
    fn parse_kinds() {
        assert_eq!(
            "acceptance".parse::<OrderEventKind>().unwrap(),
            OrderEventKind::Acceptance,
        );
        assert_eq!(
            "execution".parse::<OrderEventKind>().unwrap(),
            OrderEventKind::Execution,
        );
        assert_eq!(
            "commission".parse::<OrderEventKind>().unwrap(),
            OrderEventKind::Commission,
        );
        assert_eq!(
            "cancellation".parse::<OrderEventKind>().unwrap(),
            OrderEventKind::Cancellation,
        );
        assert_eq!(
            "rejection".parse::<OrderEventKind>().unwrap(),
            OrderEventKind::Rejection,
        );
    }

    #[test]
    fn reject_unknown_kind() {
        assert_eq!(
            "expiry".parse::<OrderEventKind>().unwrap_err(),
            OrderEventKindError::Parse("expiry".into()),
        );
    }
}
