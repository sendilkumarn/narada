//! UTC calendar periods for budgets and quotas.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::Period;

const SECONDS_PER_DAY: u64 = 86_400;

/// The period containing `now`, as a stable key, and the seconds until it
/// ends (rounded up, at least 1; `None` for `Total`).
///
/// Keys are days since the Unix epoch for `Daily`, `year * 12 + month0` for
/// `Monthly`, and 0 for `Total`. Times before the epoch count as the epoch.
pub(crate) fn current(period: Period, now: SystemTime) -> (u64, Option<u64>) {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO);
    let day = since_epoch.as_secs() / SECONDS_PER_DAY;
    let (key, end_day) = match period {
        Period::Total => return (0, None),
        Period::Daily => (day, day.saturating_add(1)),
        Period::Monthly => {
            let (year, month0) = civil_from_days(day);
            let (next_year, next_month0) = if month0 == 11 {
                (year.saturating_add(1), 0)
            } else {
                (year, month0 + 1)
            };
            (
                year.saturating_mul(12).saturating_add(month0),
                days_from_civil(next_year, next_month0),
            )
        }
    };
    let end = Duration::from_secs(end_day.saturating_mul(SECONDS_PER_DAY));
    let remaining = end.saturating_sub(since_epoch);
    let seconds = remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0);
    (key, Some(seconds.max(1)))
}

/// The start of the period containing `now`: midnight UTC of the current
/// day or of the first day of the current month; `None` for `Total`, which
/// has no start. Times before the epoch count as the epoch.
#[allow(
    dead_code,
    reason = "used by storage seeding once the snapshot swap lands"
)]
pub(crate) fn start(period: Period, now: SystemTime) -> Option<SystemTime> {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO);
    let day = since_epoch.as_secs() / SECONDS_PER_DAY;
    let start_day = match period {
        Period::Total => return None,
        Period::Daily => day,
        Period::Monthly => {
            let (year, month0) = civil_from_days(day);
            days_from_civil(year, month0)
        }
    };
    UNIX_EPOCH.checked_add(Duration::from_secs(
        start_day.saturating_mul(SECONDS_PER_DAY),
    ))
}

/// The proleptic Gregorian year and zero-based month of a day since the
/// epoch (Howard Hinnant's `civil_from_days`, for non-negative days).
fn civil_from_days(days: u64) -> (u64, u64) {
    // Shift the epoch to 0000-03-01 so leap days fall at the end of an era year.
    let z = days.saturating_add(719_468);
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let year = year_of_era + era * 400;
    if month_from_march < 10 {
        (year, month_from_march + 2)
    } else {
        (year + 1, month_from_march - 10)
    }
}

/// Days since the epoch of the first day of `year`-`month0` (Howard
/// Hinnant's `days_from_civil`, for years from 1970).
fn days_from_civil(year: u64, month0: u64) -> u64 {
    let (year, month_from_march) = if month0 >= 2 {
        (year, month0 - 2)
    } else {
        (year.saturating_sub(1), month0 + 10)
    };
    let era = year / 400;
    let year_of_era = year % 400;
    let day_of_year = (153 * month_from_march + 2) / 5;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    (era * 146_097 + day_of_era).saturating_sub(719_468)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(seconds: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(seconds)
    }

    /// Seconds since the epoch of midnight UTC on `year`-`month`-`day`.
    fn midnight(year: u64, month: u64, day: u64) -> u64 {
        (days_from_civil(year, month - 1) + day - 1) * SECONDS_PER_DAY
    }

    #[test]
    fn civil_conversions_round_trip_known_dates() {
        assert_eq!(days_from_civil(1970, 0), 0);
        assert_eq!(days_from_civil(2000, 2), 11_017);
        assert_eq!(days_from_civil(2024, 1), 19_754);
        for day in [0, 59, 365, 11_016, 11_017, 19_782, 47_540, 100_000] {
            let (year, month0) = civil_from_days(day);
            let first = days_from_civil(year, month0);
            assert!(first <= day && day - first < 31, "day {day}");
        }
    }

    #[test]
    fn daily_periods_are_utc_days() {
        let start = midnight(2026, 12, 10);
        assert_eq!(
            current(Period::Daily, at(start)),
            (start / SECONDS_PER_DAY, Some(86_400))
        );
        assert_eq!(
            current(Period::Daily, at(start + 86_399)),
            (start / SECONDS_PER_DAY, Some(1))
        );
        assert_eq!(
            current(Period::Daily, at(start + 86_400)),
            (start / SECONDS_PER_DAY + 1, Some(86_400))
        );
        // Sub-second remainders round up.
        let late = at(start + 86_398) + Duration::from_millis(1);
        assert_eq!(current(Period::Daily, late).1, Some(2));
        let last = at(start + 86_399) + Duration::from_nanos(999_999_999);
        assert_eq!(current(Period::Daily, last).1, Some(1));
    }

    #[test]
    fn monthly_periods_end_at_calendar_month_boundaries() {
        for (year, month, days_in_month) in [
            (2024, 2, 29), // Leap year.
            (2026, 2, 28), // Common year.
            (2000, 2, 29), // Divisible by 400.
            (2100, 2, 28), // Century, not divisible by 400.
            (2000, 4, 30),
            (2026, 1, 31),
            (2026, 12, 31),
        ] {
            let start = midnight(year, month, 1);
            let key = year * 12 + month - 1;
            let length = days_in_month * SECONDS_PER_DAY;
            assert_eq!(
                current(Period::Monthly, at(start)),
                (key, Some(length)),
                "{year}-{month}"
            );
            assert_eq!(
                current(Period::Monthly, at(start + length - 1)),
                (key, Some(1)),
                "{year}-{month}"
            );
            assert_eq!(
                current(Period::Monthly, at(start + length)).0,
                key + 1,
                "{year}-{month}"
            );
        }
    }

    #[test]
    fn december_rolls_over_to_january() {
        let new_year = midnight(2027, 1, 1);
        assert_eq!(
            current(Period::Monthly, at(new_year - 1)),
            (2026 * 12 + 11, Some(1))
        );
        assert_eq!(
            current(Period::Monthly, at(new_year)),
            (2027 * 12, Some(31 * SECONDS_PER_DAY))
        );
    }

    #[test]
    fn starts_are_utc_midnights_of_the_day_or_month() {
        let day = midnight(2026, 12, 10);
        for offset in [0, 1, 43_200, 86_399] {
            assert_eq!(start(Period::Daily, at(day + offset)), Some(at(day)));
        }
        assert_eq!(
            start(
                Period::Daily,
                at(day + 86_399) + Duration::from_nanos(999_999_999)
            ),
            Some(at(day))
        );
        assert_eq!(
            start(Period::Daily, at(day + 86_400)),
            Some(at(day + 86_400))
        );

        for (year, month, days_in_month) in [
            (2024, 2, 29), // Leap year.
            (2026, 2, 28), // Common year.
            (2000, 2, 29), // Divisible by 400.
            (2100, 2, 28), // Century, not divisible by 400.
            (2024, 3, 31),
            (2026, 12, 31),
        ] {
            let first = midnight(year, month, 1);
            let length = days_in_month * SECONDS_PER_DAY;
            assert_eq!(start(Period::Monthly, at(first)), Some(at(first)));
            assert_eq!(
                start(Period::Monthly, at(first + length - 1)),
                Some(at(first)),
                "{year}-{month}"
            );
            assert_eq!(
                start(Period::Monthly, at(first + length)),
                Some(at(first + length)),
                "{year}-{month}"
            );
        }
        // Leap day belongs to February.
        let leap_day = midnight(2024, 2, 29) + 3_600;
        assert_eq!(
            start(Period::Monthly, at(leap_day)),
            Some(at(midnight(2024, 2, 1)))
        );
        assert_eq!(
            start(Period::Daily, at(leap_day)),
            Some(at(midnight(2024, 2, 29)))
        );
        // December rolls over into January of the next year.
        let new_year = midnight(2027, 1, 1);
        assert_eq!(
            start(Period::Monthly, at(new_year - 1)),
            Some(at(midnight(2026, 12, 1)))
        );
        assert_eq!(start(Period::Monthly, at(new_year)), Some(at(new_year)));
    }

    #[test]
    fn total_has_no_start_and_early_times_start_at_the_epoch() {
        assert_eq!(start(Period::Total, at(0)), None);
        assert_eq!(start(Period::Total, at(4_000_000_000)), None);
        let before_epoch = UNIX_EPOCH - Duration::from_secs(10);
        assert_eq!(start(Period::Daily, before_epoch), Some(UNIX_EPOCH));
        assert_eq!(start(Period::Monthly, before_epoch), Some(UNIX_EPOCH));
        // Each start is consistent with the period key.
        for seconds in [0, 59 * SECONDS_PER_DAY, 1_700_000_000, 4_102_444_799] {
            for period in [Period::Daily, Period::Monthly] {
                let begin = start(period, at(seconds)).unwrap();
                assert!(begin <= at(seconds));
                assert_eq!(current(period, begin).0, current(period, at(seconds)).0);
                let before = begin.checked_sub(Duration::from_secs(1));
                if let Some(before) = before.filter(|before| *before >= UNIX_EPOCH) {
                    assert_ne!(current(period, before).0, current(period, at(seconds)).0);
                }
            }
        }
    }

    #[test]
    fn total_never_ends_and_early_times_count_as_the_epoch() {
        assert_eq!(current(Period::Total, at(0)), (0, None));
        assert_eq!(current(Period::Total, at(4_000_000_000)), (0, None));
        let before_epoch = UNIX_EPOCH - Duration::from_secs(10);
        assert_eq!(current(Period::Daily, before_epoch), (0, Some(86_400)));
        assert_eq!(
            current(Period::Monthly, before_epoch),
            (1970 * 12, Some(31 * SECONDS_PER_DAY))
        );
    }
}
