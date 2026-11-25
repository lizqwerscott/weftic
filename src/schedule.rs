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
            other => other.number_days_from_monday() + 1,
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

/// How a job repeats.
///
/// A five-field expression answers "when does it fire next", but it cannot say
/// "in two minutes" — and a reminder written as `11 23 26 11 *` would come back
/// next year. Reminders that must happen exactly once, or at a fixed interval
/// that cron cannot express, get their own shape here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Recurrence {
    Cron(Schedule),
    Once { at: i64 },
    Every { secs: u64 },
}

/// The shortest interval a job may repeat at: anything faster outruns the
/// ticker and would let one job occupy the process.
pub const MIN_EVERY_SECS: u64 = 60;

impl Recurrence {
    pub fn cron(spec: &str) -> Result<Self> {
        Ok(Self::Cron(Schedule::parse(spec)?))
    }

    /// `+90s`, `+3m`, `+2h`, `+1d`, a clock time like `22:00` meaning the next
    /// time it comes around, or a date like `2026-11-26 09:00` read in the
    /// configured zone.
    pub fn once(text: &str, now_ms: i64, clock: &Clock) -> Result<Self> {
        let raw = text.trim();
        if raw.is_empty() {
            bail!("empty `at` (expected +2m, 22:00, or 2026-11-26 09:00)");
        }
        let at = match raw.strip_prefix('+') {
            Some(offset) => now_ms + duration_ms(offset)? as i64,
            None => wall_clock_ms(raw, now_ms, clock)?,
        };
        if at <= now_ms {
            bail!("`at` {raw:?} is not in the future");
        }
        Ok(Self::Once { at })
    }

    /// `90s`, `5m`, `2h`, `1d`.
    pub fn every(text: &str) -> Result<Self> {
        let raw = text.trim();
        let ms = duration_ms(raw)?;
        let secs = ms / 1_000;
        if secs < MIN_EVERY_SECS {
            bail!("every repeats no faster than {MIN_EVERY_SECS}s, got {raw:?}");
        }
        Ok(Self::Every { secs })
    }

    /// The next firing after `base_ms`, or `None` when the job has no future.
    pub fn next_after(&self, base_ms: i64, clock: &Clock) -> Result<Option<i64>> {
        match self {
            Self::Cron(schedule) => Ok(Some(schedule.next_after(base_ms, clock)?)),
            Self::Once { at } => Ok((*at > base_ms).then_some(*at)),
            Self::Every { secs } => Ok(Some(base_ms + (*secs as i64) * 1_000)),
        }
    }

    /// What the row stores in `schedule`, so a job shows what was agreed to.
    pub fn spec(&self) -> String {
        match self {
            Self::Cron(schedule) => schedule.spec().to_string(),
            Self::Once { at } => format!("once@{at}"),
            Self::Every { secs } => format!("every {secs}s"),
        }
    }
}

/// `90s` / `5m` / `2h` / `1d` into milliseconds.
fn duration_ms(raw: &str) -> Result<u64> {
    let text = raw.trim();
    let Some(unit) = text.chars().last() else {
        bail!("empty duration (expected 30s, 5m, 2h)");
    };
    let scale = match unit {
        's' => 1_000u64,
        'm' => 60 * 1_000,
        'h' => 60 * 60 * 1_000,
        'd' => 24 * 60 * 60 * 1_000,
        other => bail!("duration {text:?} needs a unit: s, m, h or d (got {other:?})"),
    };
    let amount: u64 = text[..text.len() - unit.len_utf8()]
        .trim()
        .parse()
        .map_err(|err| anyhow!("duration {text:?} is not a number: {err}"))?;
    if amount == 0 {
        bail!("duration {text:?} is zero");
    }
    Ok(amount * scale)
}

/// `2026-11-26 09:00` (or with a `T`) read in the clock's zone, or `22:00`
/// meaning the next time that clock time comes around.
fn wall_clock_ms(raw: &str, now_ms: i64, clock: &Clock) -> Result<i64> {
    if let Ok(at) = time::Time::parse(raw, time::macros::format_description!("[hour]:[minute]")) {
        let now = time::OffsetDateTime::from_unix_timestamp(now_ms.div_euclid(1_000))?
            .to_offset(clock.offset());
        let date = now.date();
        let today = date.with_time(at).assume_offset(clock.offset());
        // The next time 22:00 comes around is today if it is still ahead, and
        // tomorrow once it has passed — so "tonight at ten" needs no date.
        let date = if today.unix_timestamp() * 1_000 > now_ms {
            date
        } else {
            date.next_day()
                .ok_or_else(|| anyhow!("`at` {raw:?} is past the end of the calendar"))?
        };
        return Ok(date
            .with_time(at)
            .assume_offset(clock.offset())
            .unix_timestamp()
            * 1_000);
    }
    let formats = [
        time::macros::format_description!("[year]-[month]-[day] [hour]:[minute]"),
        time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]"),
    ];
    for format in formats {
        if let Ok(parsed) = time::PrimitiveDateTime::parse(raw, format) {
            let local = parsed.assume_offset(clock.offset());
            return Ok(local.unix_timestamp() * 1_000);
        }
    }
    bail!("`at` {raw:?} is neither +2m, 22:00, nor a date like 2026-11-26 09:00");
}
#[cfg(test)]
mod recurrence_tests {
    use super::*;

    fn clock() -> Clock {
        Clock::parse("+08:00").unwrap()
    }

    #[test]
    fn a_one_off_reminder_is_pinned_to_an_instant() {
        let now = 1_790_000_000_000i64;
        let once = Recurrence::once("+2m", now, &clock()).unwrap();
        assert_eq!(once, Recurrence::Once { at: now + 120_000 });
        assert_eq!(once.next_after(now, &clock()).unwrap(), Some(now + 120_000));
        // Once it has fired there is no next time: the row stops instead of
        // coming back next year.
        assert_eq!(once.next_after(now + 120_000, &clock()).unwrap(), None);
    }

    #[test]
    fn a_one_off_in_the_past_is_refused() {
        let now = 1_790_000_000_000i64;
        assert_eq!(
            Recurrence::once("2026-01-01 09:00", now, &clock())
                .unwrap_err()
                .to_string(),
            "`at` \"2026-01-01 09:00\" is not in the future"
        );
        assert_eq!(
            Recurrence::once("tomorrow", now, &clock())
                .unwrap_err()
                .to_string(),
            "`at` \"tomorrow\" is neither +2m, 22:00, nor a date like 2026-11-26 09:00"
        );
    }

    #[test]
    fn a_clock_time_is_read_as_the_next_time_it_comes_around() {
        let clock = clock();
        let morning = time::macros::datetime!(2026-11-26 08:00 +8).unix_timestamp() * 1_000;
        assert_eq!(
            Recurrence::once("22:00", morning, &clock).unwrap(),
            Recurrence::Once {
                at: time::macros::datetime!(2026-11-26 22:00 +8).unix_timestamp() * 1_000
            }
        );
        let night = time::macros::datetime!(2026-11-26 23:30 +8).unix_timestamp() * 1_000;
        assert_eq!(
            Recurrence::once("22:00", night, &clock).unwrap(),
            Recurrence::Once {
                at: time::macros::datetime!(2026-11-27 22:00 +8).unix_timestamp() * 1_000
            }
        );
    }

    #[test]
    fn a_wall_clock_one_off_is_read_in_the_configured_zone() {
        let expected = time::macros::datetime!(2026-11-26 09:00 +8).unix_timestamp() * 1_000;
        let now = expected - 3_600_000;
        let once = Recurrence::once("2026-11-26 09:00", now, &clock()).unwrap();
        assert_eq!(once, Recurrence::Once { at: expected });
    }

    #[test]
    fn an_interval_needs_a_unit_and_a_minute() {
        assert_eq!(
            Recurrence::every("5m").unwrap(),
            Recurrence::Every { secs: 300 }
        );
        assert_eq!(
            Recurrence::every("30s").unwrap_err().to_string(),
            "every repeats no faster than 60s, got \"30s\""
        );
        assert_eq!(
            Recurrence::every("5").unwrap_err().to_string(),
            "duration \"5\" needs a unit: s, m, h or d (got '5')"
        );
    }

    #[test]
    fn an_interval_steps_from_the_run_it_follows() {
        let base = 1_790_000_000_000i64;
        let every = Recurrence::every("1h").unwrap();
        assert_eq!(
            every.next_after(base, &clock()).unwrap(),
            Some(base + 3_600_000)
        );
        assert_eq!(every.spec(), "every 3600s");
    }
}
