//! Conversions between TOML offset date-times, RFC 3339 strings, and system
//! times.

use std::time::{Duration, SystemTime};

/// Seconds from the Unix epoch to 10000-01-01T00:00:00Z, the first instant
/// that RFC 3339 cannot write in UTC.
const FIRST_UNWRITABLE_UTC_SECOND: i64 = 253_402_300_800;
/// The offset used for instants after year 9999 in UTC: -23:59.
const LATE_OFFSET_MINUTES: i64 = -(23 * 60 + 59);

/// Parses an RFC 3339 or TOML offset date-time. Returns `None` for text that
/// is not a date-time, for a local date, time, or date-time, and for instants
/// before the Unix epoch.
pub(crate) fn parse_offset_date_time(value: &str) -> Option<SystemTime> {
    value
        .parse::<toml::value::Datetime>()
        .ok()
        .and_then(offset_datetime_to_system_time)
}

/// Converts a TOML offset date-time to a system time. Returns `None` for a
/// local date, time, or date-time, and for instants before the Unix epoch.
pub(crate) fn offset_datetime_to_system_time(
    datetime: toml::value::Datetime,
) -> Option<SystemTime> {
    let (Some(date), Some(time), Some(offset)) = (datetime.date, datetime.time, datetime.offset)
    else {
        return None;
    };
    let offset_minutes = match offset {
        toml::value::Offset::Z => 0,
        toml::value::Offset::Custom { minutes } => i64::from(minutes),
    };
    let days = days_from_civil(
        i64::from(date.year),
        i64::from(date.month),
        i64::from(date.day),
    );
    let seconds = days * 86_400
        + i64::from(time.hour) * 3_600
        + i64::from(time.minute) * 60
        + i64::from(time.second.unwrap_or(0))
        - offset_minutes * 60;
    let seconds = u64::try_from(seconds).ok()?;
    let nanoseconds = time.nanosecond.unwrap_or(0);
    if nanoseconds >= 1_000_000_000 {
        return None;
    }
    SystemTime::UNIX_EPOCH.checked_add(Duration::new(seconds, nanoseconds))
}

/// Formats an instant as RFC 3339 in UTC with `Z`, with the fractional
/// seconds it needs. Instants after year 9999 in UTC, which validation
/// accepts when written with a negative offset, use the offset `-23:59`.
/// Instants before the epoch are written with their proleptic year.
pub(crate) fn format_rfc3339(time: SystemTime) -> String {
    let (seconds, nanoseconds) = match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(elapsed) => (
            i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX),
            elapsed.subsec_nanos(),
        ),
        Err(error) => {
            let before = error.duration();
            let mut seconds = -i64::try_from(before.as_secs()).unwrap_or(i64::MAX);
            let mut nanoseconds = before.subsec_nanos();
            if nanoseconds > 0 {
                seconds -= 1;
                nanoseconds = 1_000_000_000 - nanoseconds;
            }
            (seconds, nanoseconds)
        }
    };
    let offset_minutes = if seconds >= FIRST_UNWRITABLE_UTC_SECOND {
        LATE_OFFSET_MINUTES
    } else {
        0
    };
    let local = seconds.saturating_add(offset_minutes * 60);
    let (year, month, day) = civil_from_days(local.div_euclid(86_400));
    let second_of_day = local.rem_euclid(86_400);
    let fraction = if nanoseconds == 0 {
        String::new()
    } else {
        let digits = format!("{nanoseconds:09}");
        format!(".{}", digits.trim_end_matches('0'))
    };
    let offset = if offset_minutes == 0 {
        "Z".to_owned()
    } else {
        format!(
            "-{:02}:{:02}",
            offset_minutes.abs() / 60,
            offset_minutes.abs() % 60
        )
    };
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}{fraction}{offset}",
        second_of_day / 3_600,
        second_of_day / 60 % 60,
        second_of_day % 60,
    )
}

/// Days from 1970-01-01 to the proleptic Gregorian `year`-`month`-`day`.
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    // Count years from March so that the leap day ends the year.
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month_from_march = (month + 9) % 12;
    let day_of_year = (153 * month_from_march + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The proleptic Gregorian date `days` after 1970-01-01; the inverse of
/// [`days_from_civil`].
pub(crate) fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unix_seconds(time: Option<SystemTime>) -> (u64, u32) {
        let elapsed = time
            .unwrap()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap();
        (elapsed.as_secs(), elapsed.subsec_nanos())
    }

    #[test]
    fn offset_date_times_convert_to_unix_time() {
        for (value, expected) in [
            ("1970-01-01T00:00:00Z", (0, 0)),
            ("1970-01-01T01:00:00+01:00", (0, 0)),
            ("1969-12-31T23:00:00-01:00", (0, 0)),
            ("2000-02-29T12:00:00Z", (951_825_600, 0)),
            // A leap day with a negative offset crosses into March in UTC.
            ("2024-02-29T23:30:00-02:00", (1_709_256_600, 0)),
            ("2026-12-10T08:15:30+05:45", (1_796_869_830, 0)),
            ("2027-03-01T00:00:00Z", (1_803_859_200, 0)),
            ("2038-01-19T03:14:08.25Z", (2_147_483_648, 250_000_000)),
            ("2038-01-19 03:14:08Z", (2_147_483_648, 0)),
            ("9999-12-31T23:59:59Z", (253_402_300_799, 0)),
        ] {
            let datetime: toml::value::Datetime = value.parse().unwrap();
            assert_eq!(
                unix_seconds(offset_datetime_to_system_time(datetime)),
                expected,
                "{value}"
            );
            assert_eq!(
                unix_seconds(parse_offset_date_time(value)),
                expected,
                "{value}"
            );
        }
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(1969, 12, 31), -1);
        assert_eq!(days_from_civil(1900, 3, 1), -25_508);
        assert_eq!(
            days_from_civil(2000, 3, 1) - days_from_civil(2000, 2, 28),
            2
        );
        assert_eq!(
            days_from_civil(2100, 3, 1) - days_from_civil(2100, 2, 28),
            1
        );
    }

    #[test]
    fn rejects_local_forms_pre_epoch_instants_and_other_text() {
        for value in [
            "2031-04-05T06:07:08",
            "2031-04-05",
            "06:07:08",
            "1969-12-31T23:59:59Z",
            "1969-12-31T23:59:59.999999999Z",
            "1970-01-01T00:30:00+01:00",
            "",
            "now",
            "2031-04-05T06:07:08Z ",
            "2031-13-05T06:07:08Z",
        ] {
            assert_eq!(parse_offset_date_time(value), None, "{value:?}");
        }
    }

    #[test]
    fn civil_dates_round_trip_through_days() {
        for days in (-800_000..800_000)
            .step_by(997)
            .chain([-1, 0, 1, 59, 60, 2_932_896])
        {
            let (year, month, day) = civil_from_days(days);
            assert_eq!(days_from_civil(year, month, day), days, "{days}");
        }
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(2_932_896), (9999, 12, 31));
    }

    #[test]
    fn formats_rfc3339_in_utc_and_round_trips() {
        for (value, expected) in [
            ("1970-01-01T00:00:00Z", "1970-01-01T00:00:00Z"),
            ("2026-12-10T08:15:30+05:45", "2026-12-10T02:30:30Z"),
            ("2024-02-29T23:30:00-02:00", "2024-03-01T01:30:00Z"),
            ("2038-01-19T03:14:08.25Z", "2038-01-19T03:14:08.25Z"),
            (
                "2026-01-01T00:00:00.000000001Z",
                "2026-01-01T00:00:00.000000001Z",
            ),
            ("9999-12-31T23:59:59.999Z", "9999-12-31T23:59:59.999Z"),
            // After year 9999 in UTC, the latest negative offset keeps the year.
            ("9999-12-31T23:59:59.5-01:00", "9999-12-31T01:00:59.5-23:59"),
            ("9999-12-31T23:59:59-23:59", "9999-12-31T23:59:59-23:59"),
        ] {
            let time = parse_offset_date_time(value).unwrap();
            let formatted = format_rfc3339(time);
            assert_eq!(formatted, expected, "{value}");
            assert_eq!(parse_offset_date_time(&formatted), Some(time), "{value}");
        }
        assert_eq!(
            format_rfc3339(SystemTime::UNIX_EPOCH - Duration::from_millis(1500)),
            "1969-12-31T23:59:58.5Z"
        );
    }
}
