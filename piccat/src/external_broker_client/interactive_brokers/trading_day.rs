use crate::external_broker_client::ExternalBrokerClientError;
use alloc::collections::{BTreeMap, BTreeSet};
use ibapi::contracts::{ContractDetails, TradingSession as IbTradingSession};
use jiff::{
    Timestamp,
    civil::{Date, DateTime, Time},
    tz::TimeZone,
};
use piccat_core::{TradingDay, TradingSession};
use time::PrimitiveDateTime;

pub fn convert_trading_days(
    details: &[ContractDetails],
) -> Result<Vec<TradingDay>, ExternalBrokerClientError> {
    let [details] = details else {
        return Err(ExternalBrokerClientError::new(format!(
            "one contract expected but {} found",
            details.len(),
        )));
    };
    let time_zone = TimeZone::get(&details.time_zone_id)?;
    let sessions = group_sessions(&details.trading_sessions()?, &time_zone)?;
    let regular_sessions = group_sessions(&details.liquid_sessions()?, &time_zone)?;

    Ok(sessions
        .keys()
        .chain(regular_sessions.keys())
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|date| {
            TradingDay::new(
                date,
                sessions.get(&date).cloned().unwrap_or_default(),
                regular_sessions.get(&date).cloned().unwrap_or_default(),
            )
        })
        .collect())
}

// A session belongs to the date on which it starts.
fn group_sessions(
    sessions: &[IbTradingSession],
    time_zone: &TimeZone,
) -> Result<BTreeMap<Date, Vec<TradingSession>>, ExternalBrokerClientError> {
    sessions
        .iter()
        .try_fold(BTreeMap::<_, Vec<_>>::new(), |mut days, &session| {
            match session {
                IbTradingSession::Open { start, end } => days
                    .entry(convert_date(start.date())?)
                    .or_default()
                    .push(convert_session(start, end, time_zone)?),
                IbTradingSession::Closed(date) => {
                    days.entry(convert_date(date)?).or_default();
                }
            }

            Ok(days)
        })
}

fn convert_session(
    start: PrimitiveDateTime,
    end: PrimitiveDateTime,
    time_zone: &TimeZone,
) -> Result<TradingSession, ExternalBrokerClientError> {
    let start = convert_time(start, time_zone)?;
    let end = convert_time(end, time_zone)?;

    if start >= end {
        return Err(ExternalBrokerClientError::new(format!(
            "invalid trading session: {start} to {end}",
        )));
    }

    Ok(TradingSession::new(start, end))
}

fn convert_date(date: time::Date) -> Result<Date, ExternalBrokerClientError> {
    Ok(Date::new(
        date.year().try_into()?,
        u8::from(date.month()).try_into()?,
        date.day().try_into()?,
    )?)
}

fn convert_time(
    time: PrimitiveDateTime,
    time_zone: &TimeZone,
) -> Result<Timestamp, ExternalBrokerClientError> {
    Ok(time_zone.to_timestamp(DateTime::from_parts(
        convert_date(time.date())?,
        Time::new(
            time.hour().try_into()?,
            time.minute().try_into()?,
            time.second().try_into()?,
            time.nanosecond().try_into()?,
        )?,
    ))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    fn create_details(
        time_zone: &str,
        trading_hours: &[&str],
        liquid_hours: &[&str],
    ) -> ContractDetails {
        ContractDetails {
            time_zone_id: time_zone.into(),
            trading_hours: trading_hours.iter().copied().map(Into::into).collect(),
            liquid_hours: liquid_hours.iter().copied().map(Into::into).collect(),
            ..Default::default()
        }
    }

    fn create_session(start: &str, end: &str) -> TradingSession {
        TradingSession::new(start.parse().unwrap(), end.parse().unwrap())
    }

    #[test]
    fn convert_day() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20260105:0400-20260105:2000"],
                &["20260105:0930-20260105:1600"],
            )])
            .unwrap(),
            [TradingDay::new(
                date(2026, 1, 5),
                vec![create_session(
                    "2026-01-05T09:00:00Z",
                    "2026-01-06T01:00:00Z"
                )],
                vec![create_session(
                    "2026-01-05T14:30:00Z",
                    "2026-01-05T21:00:00Z"
                )],
            )],
        );
    }

    #[test]
    fn convert_day_in_daylight_saving_time() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20260706:0400-20260706:2000"],
                &["20260706:0930-20260706:1600"],
            )])
            .unwrap(),
            [TradingDay::new(
                date(2026, 7, 6),
                vec![create_session(
                    "2026-07-06T08:00:00Z",
                    "2026-07-07T00:00:00Z"
                )],
                vec![create_session(
                    "2026-07-06T13:30:00Z",
                    "2026-07-06T20:00:00Z"
                )],
            )],
        );
    }

    #[test]
    fn convert_holiday() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20261225:CLOSED"],
                &["20261225:CLOSED"],
            )])
            .unwrap(),
            [TradingDay::new(date(2026, 12, 25), vec![], vec![])],
        );
    }

    #[test]
    fn convert_day_without_regular_session() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Central",
                &["20261115:1700-20261116:1600"],
                &["20261115:CLOSED"],
            )])
            .unwrap(),
            [TradingDay::new(
                date(2026, 11, 15),
                vec![create_session(
                    "2026-11-15T23:00:00Z",
                    "2026-11-16T22:00:00Z"
                )],
                vec![],
            )],
        );
    }

    #[test]
    fn convert_day_with_only_regular_session() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Central",
                &["20261114:CLOSED"],
                &["20261114:0830-20261114:1600"],
            )])
            .unwrap(),
            [TradingDay::new(
                date(2026, 11, 14),
                vec![],
                vec![create_session(
                    "2026-11-14T14:30:00Z",
                    "2026-11-14T22:00:00Z"
                )],
            )],
        );
    }

    #[test]
    fn convert_multiple_sessions_in_day() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "Japan",
                &["20260105:0900-20260105:1130", "20260105:1230-20260105:1530"],
                &["20260105:0900-20260105:1130", "20260105:1230-20260105:1530"],
            )])
            .unwrap(),
            [TradingDay::new(
                date(2026, 1, 5),
                vec![
                    create_session("2026-01-05T00:00:00Z", "2026-01-05T02:30:00Z"),
                    create_session("2026-01-05T03:30:00Z", "2026-01-05T06:30:00Z"),
                ],
                vec![
                    create_session("2026-01-05T00:00:00Z", "2026-01-05T02:30:00Z"),
                    create_session("2026-01-05T03:30:00Z", "2026-01-05T06:30:00Z"),
                ],
            )],
        );
    }

    #[test]
    fn convert_day_with_closed_and_open_entries() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20260105:CLOSED", "20260105:0400-20260105:2000"],
                &["20260105:0930-20260105:1600", "20260105:CLOSED"],
            )])
            .unwrap(),
            [TradingDay::new(
                date(2026, 1, 5),
                vec![create_session(
                    "2026-01-05T09:00:00Z",
                    "2026-01-06T01:00:00Z"
                )],
                vec![create_session(
                    "2026-01-05T14:30:00Z",
                    "2026-01-05T21:00:00Z"
                )],
            )],
        );
    }

    #[test]
    fn convert_session_over_midnight() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Central",
                &["20261117:1700-20261118:1600", "20261118:1700-20261119:1600"],
                &["20261118:0830-20261118:1600", "20261119:0830-20261119:1600"],
            )])
            .unwrap(),
            [
                TradingDay::new(
                    date(2026, 11, 17),
                    vec![create_session(
                        "2026-11-17T23:00:00Z",
                        "2026-11-18T22:00:00Z"
                    )],
                    vec![],
                ),
                TradingDay::new(
                    date(2026, 11, 18),
                    vec![create_session(
                        "2026-11-18T23:00:00Z",
                        "2026-11-19T22:00:00Z"
                    )],
                    vec![create_session(
                        "2026-11-18T14:30:00Z",
                        "2026-11-18T22:00:00Z"
                    )],
                ),
                TradingDay::new(
                    date(2026, 11, 19),
                    vec![],
                    vec![create_session(
                        "2026-11-19T14:30:00Z",
                        "2026-11-19T22:00:00Z"
                    )],
                ),
            ],
        );
    }

    #[test]
    fn sort_days_by_date() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20260107:CLOSED", "20260105:CLOSED"],
                &["20260106:CLOSED", "20260105:CLOSED"],
            )])
            .unwrap()
            .iter()
            .map(TradingDay::date)
            .collect::<Vec<_>>(),
            [date(2026, 1, 5), date(2026, 1, 6), date(2026, 1, 7)],
        );
    }

    #[test]
    fn skip_empty_entry() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["", "20261225:CLOSED"],
                &["", "20261225:CLOSED"],
            )])
            .unwrap(),
            [TradingDay::new(date(2026, 12, 25), vec![], vec![])],
        );
    }

    #[test]
    fn convert_no_entry() {
        assert_eq!(
            convert_trading_days(&[create_details("US/Eastern", &[], &[])]).unwrap(),
            [],
        );
    }

    #[test]
    fn convert_legacy_time_zones() {
        for (time_zone, winter_start, summer_start) in [
            ("US/Eastern", "2026-01-05T14:00:00Z", "2026-07-06T13:00:00Z"),
            ("US/Central", "2026-01-05T15:00:00Z", "2026-07-06T14:00:00Z"),
            ("MET", "2026-01-05T08:00:00Z", "2026-07-06T07:00:00Z"),
            ("GB-Eire", "2026-01-05T09:00:00Z", "2026-07-06T08:00:00Z"),
            ("Japan", "2026-01-05T00:00:00Z", "2026-07-06T00:00:00Z"),
            ("Hongkong", "2026-01-05T01:00:00Z", "2026-07-06T01:00:00Z"),
        ] {
            assert_eq!(
                convert_trading_days(&[create_details(
                    time_zone,
                    &["20260105:0900-20260105:1500", "20260706:0900-20260706:1500"],
                    &[],
                )])
                .unwrap()
                .iter()
                .flat_map(TradingDay::sessions)
                .map(TradingSession::start)
                .collect::<Vec<_>>(),
                [
                    winter_start.parse::<Timestamp>().unwrap(),
                    summer_start.parse().unwrap(),
                ],
                "{time_zone}",
            );
        }
    }

    #[test]
    fn convert_time_skipped_by_daylight_saving_time() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20260308:0230-20260308:0400"],
                &[],
            )])
            .unwrap(),
            [TradingDay::new(
                date(2026, 3, 8),
                vec![create_session(
                    "2026-03-08T07:30:00Z",
                    "2026-03-08T08:00:00Z"
                )],
                vec![],
            )],
        );
    }

    #[test]
    fn convert_time_repeated_by_daylight_saving_time() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20261101:0130-20261101:0400"],
                &[],
            )])
            .unwrap(),
            [TradingDay::new(
                date(2026, 11, 1),
                vec![create_session(
                    "2026-11-01T05:30:00Z",
                    "2026-11-01T09:00:00Z"
                )],
                vec![],
            )],
        );
    }

    #[test]
    fn reject_no_contract() {
        assert_eq!(
            convert_trading_days(&[]).unwrap_err().to_string(),
            "one contract expected but 0 found",
        );
    }

    #[test]
    fn reject_multiple_contracts() {
        assert_eq!(
            convert_trading_days(&[
                create_details("US/Eastern", &[], &[]),
                create_details("US/Central", &[], &[]),
            ])
            .unwrap_err()
            .to_string(),
            "one contract expected but 2 found",
        );
    }

    #[test]
    fn reject_unknown_time_zone() {
        assert!(
            convert_trading_days(&[create_details(
                "Mars/Olympus_Mons",
                &["20261225:CLOSED"],
                &["20261225:CLOSED"],
            )])
            .is_err()
        );
    }

    #[test]
    fn reject_missing_time_zone() {
        assert!(
            convert_trading_days(&[create_details(
                "",
                &["20261225:CLOSED"],
                &["20261225:CLOSED"],
            )])
            .is_err()
        );
    }

    #[test]
    fn reject_invalid_trading_hours() {
        assert!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20261224:0930-1300"],
                &["20261224:0930-20261224:1300"],
            )])
            .is_err()
        );
    }

    #[test]
    fn reject_invalid_liquid_hours() {
        assert!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20261224:0400-20261224:1700"],
                &["20261224:0930-1300"],
            )])
            .is_err()
        );
    }

    #[test]
    fn reject_out_of_range_time() {
        assert!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["99991231:2300-99991231:2359"],
                &[],
            )])
            .is_err()
        );
    }

    #[test]
    fn reject_inverted_session() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20260105:1600-20260105:0930"],
                &[],
            )])
            .unwrap_err()
            .to_string(),
            "invalid trading session: 2026-01-05T21:00:00Z to 2026-01-05T14:30:00Z",
        );
    }

    #[test]
    fn reject_inverted_regular_session() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20260105:0400-20260105:2000"],
                &["20260105:1600-20260105:0930"],
            )])
            .unwrap_err()
            .to_string(),
            "invalid trading session: 2026-01-05T21:00:00Z to 2026-01-05T14:30:00Z",
        );
    }

    #[test]
    fn reject_empty_session() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20260105:0930-20260105:0930"],
                &[],
            )])
            .unwrap_err()
            .to_string(),
            "invalid trading session: 2026-01-05T14:30:00Z to 2026-01-05T14:30:00Z",
        );
    }

    #[test]
    fn reject_session_inverted_by_daylight_saving_time() {
        assert_eq!(
            convert_trading_days(&[create_details(
                "US/Eastern",
                &["20260308:0230-20260308:0300"],
                &[],
            )])
            .unwrap_err()
            .to_string(),
            "invalid trading session: 2026-03-08T07:30:00Z to 2026-03-08T07:00:00Z",
        );
    }
}
