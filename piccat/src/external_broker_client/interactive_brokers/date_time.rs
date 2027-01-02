use crate::external_broker_client::ExternalBrokerClientError;
use jiff::{
    Timestamp,
    civil::{Date, DateTime, Time},
    tz::TimeZone,
};
use time::PrimitiveDateTime;

pub fn convert_date(date: time::Date) -> Result<Date, ExternalBrokerClientError> {
    Ok(Date::new(
        date.year().try_into()?,
        u8::from(date.month()).try_into()?,
        date.day().try_into()?,
    )?)
}

pub fn convert_time(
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
    use time::Month;

    fn wall_clock(hour: u8, minute: u8, second: u8, nanosecond: u32) -> PrimitiveDateTime {
        PrimitiveDateTime::new(
            time::Date::from_calendar_date(2026, Month::January, 5).unwrap(),
            time::Time::from_hms_nano(hour, minute, second, nanosecond).unwrap(),
        )
    }

    #[test]
    fn convert_calendar_date() {
        assert_eq!(
            convert_date(time::Date::from_calendar_date(2026, Month::January, 5).unwrap()).unwrap(),
            date(2026, 1, 5),
        );
    }

    #[test]
    fn convert_time_in_utc() {
        assert_eq!(
            convert_time(wall_clock(9, 30, 15, 123_456_789), &TimeZone::UTC).unwrap(),
            "2026-01-05T09:30:15.123456789Z"
                .parse::<Timestamp>()
                .unwrap(),
        );
    }

    #[test]
    fn convert_time_in_time_zone() {
        assert_eq!(
            convert_time(
                wall_clock(9, 30, 0, 0),
                &TimeZone::get("US/Eastern").unwrap(),
            )
            .unwrap(),
            "2026-01-05T14:30:00Z".parse::<Timestamp>().unwrap(),
        );
    }
}
