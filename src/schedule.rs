//! When a scheduled job fires next.
//!
//! Two shapes only, because they are the two a person actually asks for: a
//! fixed interval (`every 30m`) and a daily wall-clock time (`daily at 09:00`).
//! Both resolve against the configured clock offset, so nine in the morning
//! means nine where the owner lives, not nine UTC.

use anyhow::{Result, anyhow, bail};

use crate::clock::Clock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Schedule {
    /// Fixed interval, in seconds.
    Every { seconds: i64 },
    /// Once a day at a local wall-clock time.
    Daily { hour: u8, minute: u8 },
}

impl Schedule {
    pub fn parse(spec: &str) -> Result<Self> {
        let raw = spec.trim();
        if raw.is_empty() {
            bail!("empty schedule (expected `every 30m` or `daily at 09:00`)");
        }
        let lower = raw.to_ascii_lowercase();

        if let Some(rest) = lower.strip_prefix("every ") {
            let rest = rest.trim();
            let split = rest
                .find(|c: char| !c.is_ascii_digit())
                .ok_or_else(|| anyhow!("schedule `{raw}` needs a unit, like `every 30m`"))?;
            let (digits, unit) = rest.split_at(split);
            let count: i64 = digits
                .parse()
                .map_err(|_| anyhow!("schedule `{raw}` starts with a number, like `every 30m`"))?;
            if count <= 0 {
                bail!("schedule `{raw}` must be a positive interval");
            }
            let seconds = match unit.trim() {
                "s" | "sec" | "secs" | "second" | "seconds" => count,
                "m" | "min" | "mins" | "minute" | "minutes" => count * 60,
                "h" | "hr" | "hrs" | "hour" | "hours" => count * 3_600,
                "d" | "day" | "days" => count * 86_400,
                other => bail!("schedule `{raw}` has an unknown unit `{other}` (use s, m, h or d)"),
            };
            return Ok(Self::Every { seconds });
        }

        if let Some(rest) = lower.strip_prefix("daily") {
            let rest = rest.trim().trim_start_matches("at ").trim();
            let (hour, minute) = rest
                .split_once(':')
                .ok_or_else(|| anyhow!("schedule `{raw}` needs a time, like `daily at 09:00`"))?;
            let hour: u8 = hour
                .trim()
                .parse()
                .map_err(|_| anyhow!("schedule `{raw}` has an hour that is not a number"))?;
            let minute: u8 = minute
                .trim()
                .parse()
                .map_err(|_| anyhow!("schedule `{raw}` has a minute that is not a number"))?;
            if hour > 23 || minute > 59 {
                bail!("schedule `{raw}` is not a real time of day");
            }
            return Ok(Self::Daily { hour, minute });
        }

        bail!("schedule `{raw}` is not understood (use `every 30m` or `daily at 09:00`)")
    }

    /// The first firing strictly after `from_ms`.
    pub fn next_after(&self, from_ms: i64, clock: &Clock) -> Result<i64> {
        match *self {
            Self::Every { seconds } => Ok(from_ms.saturating_add(seconds.saturating_mul(1_000))),
            Self::Daily { hour, minute } => {
                let nanos = i128::from(from_ms) * 1_000_000;
                let now = time::OffsetDateTime::from_unix_timestamp_nanos(nanos)
                    .map_err(|err| anyhow!("cannot read {from_ms} as a time: {err}"))?;
                let local = now.to_offset(clock.offset());
                let candidate = local
                    .replace_hour(hour)
                    .map_err(|err| anyhow!("bad hour {hour}: {err}"))?
                    .replace_minute(minute)
                    .map_err(|err| anyhow!("bad minute {minute}: {err}"))?
                    .replace_second(0)
                    .map_err(|err| anyhow!("bad second: {err}"))?
                    .replace_nanosecond(0)
                    .map_err(|err| anyhow!("bad nanosecond: {err}"))?;
                let candidate_ms = candidate.unix_timestamp() * 1_000;
                if candidate_ms > from_ms {
                    Ok(candidate_ms)
                } else {
                    Ok((candidate + time::Duration::days(1)).unix_timestamp() * 1_000)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plus_eight() -> Clock {
        Clock::parse("+08:00").unwrap()
    }

    /// 2026-11-25 at a local wall-clock time, in +08:00.
    fn local(clock: &Clock, hour: u8, minute: u8) -> i64 {
        let date = time::macros::date!(2026 - 11 - 25);
        date.with_hms(hour, minute, 0)
            .unwrap()
            .assume_offset(clock.offset())
            .unix_timestamp()
            * 1_000
    }

    #[test]
    fn an_interval_is_counted_in_seconds() {
        assert_eq!(
            Schedule::parse("every 30m").unwrap(),
            Schedule::Every { seconds: 1_800 }
        );
        assert_eq!(
            Schedule::parse("every 2h").unwrap(),
            Schedule::Every { seconds: 7_200 }
        );
        assert_eq!(
            Schedule::parse("every 90s")
                .unwrap()
                .next_after(1_000, &plus_eight())
                .unwrap(),
            91_000
        );
    }

    #[test]
    fn a_daily_time_lands_on_the_next_occurrence() {
        let clock = plus_eight();
        let daily = Schedule::parse("daily at 09:00").unwrap();
        let eight = local(&clock, 8, 0);
        let nine = local(&clock, 9, 0);

        assert_eq!(daily.next_after(eight, &clock).unwrap(), nine);
        assert_eq!(
            daily.next_after(nine, &clock).unwrap(),
            local(&clock, 9, 0) + 86_400_000
        );
    }

    #[test]
    fn a_daily_time_is_local_not_utc() {
        let shanghai = plus_eight();
        let daily = Schedule::parse("daily at 09:00").unwrap();
        // Midnight in Shanghai is 16:00 the day before in UTC.
        let midnight = local(&shanghai, 0, 0);

        assert_eq!(
            daily.next_after(midnight, &shanghai).unwrap() - midnight,
            9 * 3_600_000
        );
        assert_eq!(
            daily.next_after(midnight, &Clock::utc()).unwrap() - midnight,
            17 * 3_600_000
        );
    }

    #[test]
    fn nonsense_schedules_say_what_they_wanted() {
        assert_eq!(
            Schedule::parse("").unwrap_err().to_string(),
            "empty schedule (expected `every 30m` or `daily at 09:00`)"
        );
        assert_eq!(
            Schedule::parse("every 30").unwrap_err().to_string(),
            "schedule `every 30` needs a unit, like `every 30m`"
        );
        assert_eq!(
            Schedule::parse("every 5w").unwrap_err().to_string(),
            "schedule `every 5w` has an unknown unit `w` (use s, m, h or d)"
        );
        assert_eq!(
            Schedule::parse("every 0h").unwrap_err().to_string(),
            "schedule `every 0h` must be a positive interval"
        );
        assert_eq!(
            Schedule::parse("daily 9").unwrap_err().to_string(),
            "schedule `daily 9` needs a time, like `daily at 09:00`"
        );
        assert_eq!(
            Schedule::parse("daily at 25:00").unwrap_err().to_string(),
            "schedule `daily at 25:00` is not a real time of day"
        );
        assert_eq!(
            Schedule::parse("monthly").unwrap_err().to_string(),
            "schedule `monthly` is not understood (use `every 30m` or `daily at 09:00`)"
        );
    }
}
