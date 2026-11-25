//! When a scheduled job fires: standard five-field cron, resolved against the
//! configured clock offset.
//!
//! `minute hour day-of-month month day-of-week`, each field a list of numbers,
//! ranges (`1-5`) and steps (`*/15`, `0-30/10`). Day of week accepts 0 or 7 for
//! Sunday. When both day-of-month and day-of-week are restricted, either one
//! matching is enough — the same rule as Vixie cron, so `0 0 1 * 1` means the
//! first of the month *or* every Monday.

use anyhow::{Result, anyhow, bail};

use crate::clock::Clock;

/// A parsed expression. The original text is kept so a job can show exactly
/// what was agreed to, even after a parser change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    spec: String,
    minutes: u64,
    hours: u32,
    days: u32,
    months: u16,
    weekdays: u8,
    day_restricted: bool,
    weekday_restricted: bool,
}

const MAX_JUMPS: usize = 400_000;

impl Schedule {
    pub fn parse(spec: &str) -> Result<Self> {
        let raw = spec.trim();
        if raw.is_empty() {
            bail!("empty cron expression (expected five fields, like `0 9 * * *`)");
        }
        let fields: Vec<&str> = raw.split_whitespace().collect();
        if fields.len() != 5 {
            bail!(
                "cron expression `{raw}` needs five fields (minute hour day month weekday), got {}",
                fields.len()
            );
        }

        let minutes = field(fields[0], 0, 59)?;
        let hours = field(fields[1], 0, 23)? as u32;
        let days = field(fields[2], 1, 31)? as u32;
        let months = field(fields[3], 1, 12)? as u16;
        let mut weekdays = field(fields[4], 0, 7)? as u8;
        if weekdays & (1 << 7) != 0 {
            // 7 is another way to write Sunday.
            weekdays |= 1 << 0;
            weekdays &= !(1 << 7);
        }

        Ok(Self {
            spec: raw.to_string(),
            minutes,
            hours,
            days,
            months,
            weekdays,
            // Vixie cron treats a field that starts with `*` as unrestricted,
            // so `*/2` still pairs with the other day field rather than "or"-ing.
            day_restricted: !fields[2].trim().starts_with('*'),
            weekday_restricted: !fields[4].trim().starts_with('*'),
        })
    }

    pub fn spec(&self) -> &str {
        &self.spec
    }

    /// The first firing strictly after `from_ms`.
    pub fn next_after(&self, from_ms: i64, clock: &Clock) -> Result<i64> {
        let nanos = i128::from(from_ms) * 1_000_000;
        let now = time::OffsetDateTime::from_unix_timestamp_nanos(nanos)
            .map_err(|err| anyhow!("cannot read {from_ms} as a time: {err}"))?;
        let mut cursor =
            truncate_to_minute(now.to_offset(clock.offset()))? + time::Duration::minutes(1);

        for _ in 0..MAX_JUMPS {
            let month = cursor.month() as u16;
            if self.months & (1 << month) == 0 {
                cursor = first_minute_of_next_month(cursor)?;
                continue;
            }
            if !self.day_matches(cursor) {
                cursor = first_minute_of_next_day(cursor)?;
                continue;
            }
            let hour = cursor.hour() as u32;
            if self.hours & (1 << hour) == 0 {
                cursor = first_minute_of_next_hour(cursor)?;
                continue;
            }
            let minute = cursor.minute() as u64;
            if self.minutes & (1 << minute) == 0 {
                cursor += time::Duration::minutes(1);
                continue;
            }
            return Ok(cursor.unix_timestamp() * 1_000);
        }

        bail!(
            "cron expression `{}` has no firing time in the next few years",
            self.spec
        )
    }

    fn day_matches(&self, at: time::OffsetDateTime) -> bool {
        let day = self.days & (1 << at.day()) != 0;
        // Sunday is 0 in cron; `time` uses Monday = 1 .. Sunday = 7.
        let weekday = match at.weekday() {
            time::Weekday::Sunday => 0,
            other => other.number_days_from_monday() as u8 + 1,
        };
        let dow = self.weekdays & (1 << weekday) != 0;
        match (self.day_restricted, self.weekday_restricted) {
            (true, true) => day || dow,
            (true, false) => day,
            (false, true) => dow,
            (false, false) => true,
        }
    }
}

fn truncate_to_minute(at: time::OffsetDateTime) -> Result<time::OffsetDateTime> {
    at.replace_second(0)
        .and_then(|at| at.replace_nanosecond(0))
        .map_err(|err| anyhow!("cannot round {at} down to the minute: {err}"))
}

fn first_minute_of_next_hour(at: time::OffsetDateTime) -> Result<time::OffsetDateTime> {
    let top = truncate_to_minute(at)?
        .replace_minute(0)
        .map_err(|err| anyhow!("cannot start an hour at {at}: {err}"))?;
    truncate_to_minute(top + time::Duration::hours(1))
}

fn first_minute_of_next_day(at: time::OffsetDateTime) -> Result<time::OffsetDateTime> {
    let midnight = at
        .replace_hour(0)
        .and_then(|at| at.replace_minute(0))
        .and_then(|at| at.replace_second(0))
        .and_then(|at| at.replace_nanosecond(0))
        .map_err(|err| anyhow!("cannot start a day at {at}: {err}"))?;
    Ok(midnight + time::Duration::days(1))
}

fn first_minute_of_next_month(at: time::OffsetDateTime) -> Result<time::OffsetDateTime> {
    let month = at.month();
    let day = at.day();
    // Step back to the first of this month, then jump a whole month.
    let first = at
        .replace_day(1)
        .and_then(|at| at.replace_hour(0))
        .and_then(|at| at.replace_minute(0))
        .and_then(|at| at.replace_second(0))
        .and_then(|at| at.replace_nanosecond(0))
        .map_err(|err| anyhow!("cannot start {day} of {month} as a month: {err}"))?;
    Ok(first + time::Duration::days(days_in_month(at.year(), month)))
}

fn days_in_month(year: i32, month: time::Month) -> i64 {
    let next = if month == time::Month::December {
        time::Date::from_calendar_date(year + 1, time::Month::January, 1)
    } else {
        time::Date::from_calendar_date(year, month.next(), 1)
    };
    match next {
        Ok(next) => {
            let this =
                time::Date::from_calendar_date(year, month, 1).expect("first of a real month");
            (next - this).whole_days()
        }
        Err(_) => 31,
    }
}

fn field(text: &str, min: u8, max: u8) -> Result<u64> {
    let mut bits: u64 = 0;
    for item in text.split(',') {
        let item = item.trim();
        if item.is_empty() {
            bail!("empty list item in cron field `{text}`");
        }
        let (range, step) = match item.split_once('/') {
            Some((range, step)) => {
                let step: u8 = step
                    .parse()
                    .map_err(|_| anyhow!("cron step `{step}` in `{text}` is not a number"))?;
                if step == 0 {
                    bail!("cron step in `{text}` must be greater than zero");
                }
                (range.trim(), step)
            }
            None => (item, 1),
        };
        let (low, high) = if range == "*" {
            (min, max)
        } else if let Some((low, high)) = range.split_once('-') {
            (number(low, text)?, number(high, text)?)
        } else {
            let low = number(range, text)?;
            if step > 1 { (low, max) } else { (low, low) }
        };
        if low < min || high > max || low > high {
            bail!("cron field `{text}` has `{range}` outside {min}-{max}");
        }
        let mut value = low;
        while value <= high {
            bits |= 1u64 << value;
            value = match value.checked_add(step) {
                Some(next) => next,
                None => break,
            };
        }
    }
    Ok(bits)
}

fn number(text: &str, field: &str) -> Result<u8> {
    text.trim()
        .parse()
        .map_err(|_| anyhow!("cron field `{field}` has `{text}` where a number belongs"))
}
#[cfg(test)]
mod tests {
    use super::*;

    fn shanghai() -> Clock {
        Clock::parse("+08:00").unwrap()
    }

    /// A local wall-clock time in +08:00.
    fn at(clock: &Clock, month: u8, day: u8, hour: u8, minute: u8) -> i64 {
        let month = time::Month::try_from(month).unwrap();
        time::Date::from_calendar_date(2026, month, day)
            .unwrap()
            .with_hms(hour, minute, 0)
            .unwrap()
            .assume_offset(clock.offset())
            .unix_timestamp()
            * 1_000
    }

    fn next(spec: &str, from: i64) -> i64 {
        Schedule::parse(spec)
            .unwrap()
            .next_after(from, &shanghai())
            .unwrap()
    }

    #[test]
    fn a_daily_expression_fires_today_then_tomorrow() {
        let clock = shanghai();
        assert_eq!(
            next("0 9 * * *", at(&clock, 11, 25, 8, 0)),
            at(&clock, 11, 25, 9, 0)
        );
        assert_eq!(
            next("0 9 * * *", at(&clock, 11, 25, 9, 0)),
            at(&clock, 11, 26, 9, 0)
        );
        assert_eq!(
            next("30 9 * * *", at(&clock, 11, 25, 9, 31)),
            at(&clock, 11, 26, 9, 30)
        );
    }

    #[test]
    fn a_step_is_counted_from_the_previous_firing() {
        let clock = shanghai();
        assert_eq!(
            next("*/15 * * * *", at(&clock, 11, 25, 8, 7)),
            at(&clock, 11, 25, 8, 15)
        );
        assert_eq!(
            next("*/15 * * * *", at(&clock, 11, 25, 8, 15)),
            at(&clock, 11, 25, 8, 30)
        );
        assert_eq!(
            next("5-55/10 * * * *", at(&clock, 11, 25, 8, 0)),
            at(&clock, 11, 25, 8, 5)
        );
    }

    #[test]
    fn weekdays_skip_the_weekend() {
        let clock = shanghai();
        // 2026-11-27 is a Friday; the next weekday firing is Monday the 30th.
        assert_eq!(
            next("0 3 * * 1-5", at(&clock, 11, 27, 4, 0)),
            at(&clock, 11, 30, 3, 0)
        );
    }

    #[test]
    fn seven_is_also_sunday() {
        let clock = shanghai();
        assert_eq!(
            next("0 12 * * 7", at(&clock, 11, 25, 0, 0)),
            at(&clock, 11, 29, 12, 0)
        );
        assert_eq!(
            next("0 12 * * 0", at(&clock, 11, 25, 0, 0)),
            at(&clock, 11, 29, 12, 0)
        );
    }

    #[test]
    fn a_restricted_day_and_weekday_either_matches() {
        let clock = shanghai();
        // First of the month *or* a Monday: Monday the 30th comes first.
        assert_eq!(
            next("0 0 1 * 1", at(&clock, 11, 25, 0, 0)),
            at(&clock, 11, 30, 0, 0)
        );
    }

    #[test]
    fn a_leap_day_finds_the_next_leap_year() {
        let clock = shanghai();
        let leap = time::Date::from_calendar_date(2028, time::Month::February, 29)
            .unwrap()
            .with_hms(0, 0, 0)
            .unwrap()
            .assume_offset(clock.offset())
            .unix_timestamp()
            * 1_000;
        assert_eq!(next("0 0 29 2 *", at(&clock, 3, 1, 0, 0)), leap);
    }

    #[test]
    fn nonsense_expressions_say_what_they_wanted() {
        assert_eq!(
            Schedule::parse("").unwrap_err().to_string(),
            "empty cron expression (expected five fields, like `0 9 * * *`)"
        );
        assert_eq!(
            Schedule::parse("0 9 * *").unwrap_err().to_string(),
            "cron expression `0 9 * *` needs five fields (minute hour day month weekday), got 4"
        );
        assert_eq!(
            Schedule::parse("60 9 * * *").unwrap_err().to_string(),
            "cron field `60` has `60` outside 0-59"
        );
        assert_eq!(
            Schedule::parse("0 9 * 13 *").unwrap_err().to_string(),
            "cron field `13` has `13` outside 1-12"
        );
        assert_eq!(
            Schedule::parse("*/0 9 * * *").unwrap_err().to_string(),
            "cron step in `*/0` must be greater than zero"
        );
        assert_eq!(
            Schedule::parse("x 9 * * *").unwrap_err().to_string(),
            "cron field `x` has `x` where a number belongs"
        );
    }
}
