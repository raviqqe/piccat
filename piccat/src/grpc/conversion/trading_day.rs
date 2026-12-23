use super::{
    DecodeError, EncodeError,
    common::{decode_timestamp, encode_timestamp},
};
use crate::grpc::proto;
use piccat_core::{TradingDay, TradingSession};

impl From<TradingSession> for proto::TradingSession {
    fn from(session: TradingSession) -> Self {
        Self {
            start: Some(encode_timestamp(session.start())),
            end: Some(encode_timestamp(session.end())),
        }
    }
}

impl TryFrom<proto::TradingSession> for TradingSession {
    type Error = DecodeError;

    fn try_from(message: proto::TradingSession) -> Result<Self, Self::Error> {
        Ok(Self::new(
            decode_timestamp(message.start.ok_or(DecodeError::MissingField("start"))?)?,
            decode_timestamp(message.end.ok_or(DecodeError::MissingField("end"))?)?,
        ))
    }
}

impl TryFrom<TradingDay> for proto::TradingDay {
    type Error = EncodeError;

    fn try_from(day: TradingDay) -> Result<Self, Self::Error> {
        Ok(Self {
            date: Some(day.date().try_into()?),
            sessions: day.sessions().iter().copied().map(Into::into).collect(),
            regular_sessions: day
                .regular_sessions()
                .iter()
                .copied()
                .map(Into::into)
                .collect(),
        })
    }
}

impl TryFrom<proto::TradingDay> for TradingDay {
    type Error = DecodeError;

    fn try_from(message: proto::TradingDay) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message
                .date
                .ok_or(DecodeError::MissingField("date"))?
                .try_into()?,
            message
                .sessions
                .into_iter()
                .map(TradingSession::try_from)
                .collect::<Result<_, _>>()?,
            message
                .regular_sessions
                .into_iter()
                .map(TradingSession::try_from)
                .collect::<Result<_, _>>()?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{sample_time, sample_trading_day};

    mod session {
        use super::*;
        use core::time::Duration;

        fn sample_session() -> TradingSession {
            TradingSession::new(sample_time(), sample_time() + Duration::from_hours(1))
        }

        #[test]
        fn round_trip() {
            assert_eq!(
                TradingSession::try_from(proto::TradingSession::from(sample_session())).unwrap(),
                sample_session(),
            );
        }

        #[test]
        fn reject_missing_start() {
            assert_eq!(
                TradingSession::try_from(proto::TradingSession {
                    start: None,
                    ..sample_session().into()
                })
                .unwrap_err(),
                DecodeError::MissingField("start"),
            );
        }

        #[test]
        fn reject_missing_end() {
            assert_eq!(
                TradingSession::try_from(proto::TradingSession {
                    end: None,
                    ..sample_session().into()
                })
                .unwrap_err(),
                DecodeError::MissingField("end"),
            );
        }
    }

    mod day {
        use super::*;
        use jiff::civil::date;

        #[test]
        fn round_trip() {
            assert_eq!(
                TradingDay::try_from(proto::TradingDay::try_from(sample_trading_day()).unwrap())
                    .unwrap(),
                sample_trading_day(),
            );
        }

        #[test]
        fn round_trip_holiday() {
            let day = TradingDay::new(date(2025, 1, 15), vec![], vec![]);

            assert_eq!(
                TradingDay::try_from(proto::TradingDay::try_from(day.clone()).unwrap()).unwrap(),
                day,
            );
        }

        #[test]
        fn reject_missing_date() {
            assert_eq!(
                TradingDay::try_from(proto::TradingDay {
                    date: None,
                    ..sample_trading_day().try_into().unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("date"),
            );
        }

        #[test]
        fn reject_invalid_session() {
            assert_eq!(
                TradingDay::try_from(proto::TradingDay {
                    sessions: vec![proto::TradingSession {
                        start: None,
                        end: None,
                    }],
                    ..sample_trading_day().try_into().unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("start"),
            );
        }

        #[test]
        fn reject_invalid_regular_session() {
            assert_eq!(
                TradingDay::try_from(proto::TradingDay {
                    regular_sessions: vec![proto::TradingSession {
                        start: None,
                        end: None,
                    }],
                    ..sample_trading_day().try_into().unwrap()
                })
                .unwrap_err(),
                DecodeError::MissingField("start"),
            );
        }
    }
}
