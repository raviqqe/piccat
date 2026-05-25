use super::common::decode_currency;
use crate::{error::ConversionError, proto};
use hathaway::Contract;

impl From<Contract> for proto::Contract {
    fn from(contract: Contract) -> Self {
        Self {
            id: Some(contract.id().into()),
            symbol: contract.symbol().into(),
            currency: proto::Currency::from(contract.currency()) as i32,
            exchange: contract.exchange().into(),
        }
    }
}

impl TryFrom<proto::Contract> for Contract {
    type Error = ConversionError;

    fn try_from(message: proto::Contract) -> Result<Self, Self::Error> {
        Ok(Self::restore(
            message
                .id
                .ok_or(ConversionError::MissingField("contract.id"))?
                .into(),
            message.symbol,
            decode_currency(message.currency)?,
            message.exchange,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hathaway::{ContractId, Currency};

    fn sample() -> Contract {
        Contract::restore(
            ContractId::new(42),
            "AAPL".into(),
            Currency::Usd,
            "SMART".into(),
        )
    }

    #[test]
    fn round_trip() {
        assert_eq!(
            Contract::try_from(proto::Contract::from(sample())).unwrap(),
            sample(),
        );
    }

    #[test]
    fn reject_missing_id() {
        assert_eq!(
            Contract::try_from(proto::Contract {
                id: None,
                symbol: "AAPL".into(),
                currency: proto::Currency::Usd as i32,
                exchange: "SMART".into(),
            })
            .unwrap_err(),
            ConversionError::MissingField("contract.id"),
        );
    }

    #[test]
    fn reject_unknown_currency() {
        assert_eq!(
            Contract::try_from(proto::Contract {
                id: Some(proto::ContractId { value: 1 }),
                symbol: "AAPL".into(),
                currency: 99,
                exchange: "SMART".into(),
            })
            .unwrap_err(),
            ConversionError::UnknownEnum(99),
        );
    }
}
