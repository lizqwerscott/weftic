//! The clock every model-facing timestamp is rendered with.
//!
//! The model has no other source of "now": both the `<msg t="…">` headers and
//! the `runtime-context` time line come from here, so they must agree. The
//! offset is fixed by config (`[clock].utc_offset`) rather than read from the
//! host: a gateway may run anywhere, and a stable zone is what §11.2 asks for —
//! DST transitions inside one conversation are more confusing than useful.

use std::sync::OnceLock;

use anyhow::{Result, anyhow};
use time::macros::format_description;
use time::{OffsetDateTime, UtcOffset, Weekday};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Clock {
    offset: UtcOffset,
}

impl Default for Clock {
    fn default() -> Self {
        Self::utc()
    }
}

/// The process-wide clock, installed once at startup from `[clock]`.
///
/// Renderers that carry no service of their own (batch cards, worker input
/// headers) read it from here, so every model-facing timestamp agrees on one
/// zone. Unset means UTC, which is what tests get.
static PROCESS_CLOCK: OnceLock<Clock> = OnceLock::new();

/// Install the configured clock. A later call is ignored: one process renders
/// in one zone.
pub fn install(clock: Clock) {
    let _ = PROCESS_CLOCK.set(clock);
}

/// The installed clock, or UTC when startup installed none.
pub fn process() -> Clock {
    PROCESS_CLOCK.get().copied().unwrap_or_else(Clock::utc)
}

impl Clock {
    /// UTC — the default when `[clock]` is absent.
    pub const fn utc() -> Self {
        Self {
            offset: UtcOffset::UTC,
        }
    }

    /// The fixed offset this clock renders and schedules in.
    pub const fn offset(&self) -> UtcOffset {
        self.offset
    }

    /// Parse a fixed offset: `UTC` / `Z`, `+08:00`, `-05:30`, `UTC+8`, `+0800`.
    pub fn parse(spec: &str) -> Result<Self> {
        let raw = spec.trim();
        if raw.is_empty() {
            return Err(anyhow!(
                "empty clock offset (expected `UTC` or a fixed offset like `+08:00`)"
            ));
        }

        let upper = raw.to_ascii_uppercase();
        if matches!(upper.as_str(), "UTC" | "GMT" | "Z") {
            return Ok(Self::utc());
        }

        let rest = upper
            .strip_prefix("UTC")
            .or_else(|| upper.strip_prefix("GMT"))
            .unwrap_or(&upper);

        let sign = match rest.as_bytes().first() {
            Some(b'+') => 1,
            Some(b'-') => -1,
            _ => {
                return Err(anyhow!(
                    "`{spec}` is not a UTC offset (expected `UTC` or something like `+08:00`)"
                ));
            }
        };
        let body = &rest[1..];
        let (hours, minutes) = match body.split_once(':') {
            Some((hours, minutes)) => (hours, minutes),
            None if body.len() == 4 => (&body[..2], &body[2..]),
            None => (body, "0"),
        };

        let hours: i32 = hours
            .parse()
            .map_err(|_| anyhow!("`{spec}` has a malformed hour part"))?;
        let minutes: i32 = minutes
            .parse()
            .map_err(|_| anyhow!("`{spec}` has a malformed minute part"))?;

        if !(0..=23).contains(&hours) || !(0..=59).contains(&minutes) {
            return Err(anyhow!(
                "`{spec}` is out of range (hours 0-23, minutes 0-59)"
            ));
        }

        let seconds = sign * (hours * 3600 + minutes * 60);
        let offset = UtcOffset::from_whole_seconds(seconds)
            .map_err(|error| anyhow!("`{spec}` is not a valid UTC offset: {error}"))?;

        Ok(Self { offset })
    }

    pub fn now(&self) -> OffsetDateTime {
        OffsetDateTime::now_utc().to_offset(self.offset)
    }

    /// The `runtime-context` time line body: `2026-10-17 18:11:03 (UTC+08:00)`.
    pub fn now_line(&self) -> String {
        let time = self
            .now()
            .format(format_description!(
                "[year]-[month]-[day] [hour]:[minute]:[second]"
            ))
            .unwrap_or_else(|_| "unknown".to_string());

        format!("{time} ({})", self.label())
    }

    /// A block header's short stamp, in this clock's zone.
    pub fn format_time(&self, millis: i64) -> String {
        let Some(datetime) = self.datetime(millis) else {
            return "--:--:--".to_string();
        };

        datetime
            .format(format_description!("[hour]:[minute]:[second]"))
            .unwrap_or_else(|_| "--:--:--".to_string())
    }

    /// A worker-facing stamp: date and time in this clock's zone.
    pub fn format_stamp(&self, millis: i64) -> String {
        self.day_line(millis)
    }

    /// `14:08` — a batch card's same-day stamp.
    pub fn format_hm(&self, millis: i64) -> String {
        let Some(datetime) = self.datetime(millis) else {
            return "--:--".to_string();
        };

        datetime
            .format(format_description!("[hour]:[minute]"))
            .unwrap_or_else(|_| "--:--".to_string())
    }

    /// `12-13 21:04` — a card stamp from another day, without the year.
    pub fn format_day_hm(&self, millis: i64) -> String {
        let Some(datetime) = self.datetime(millis) else {
            return "--:--".to_string();
        };

        datetime
            .format(format_description!("[month]-[day] [hour]:[minute]"))
            .unwrap_or_else(|_| "--:--".to_string())
    }

    /// Whether two instants fall on the same calendar day in this zone.
    pub fn same_day(&self, left: i64, right: i64) -> bool {
        match (self.datetime(left), self.datetime(right)) {
            (Some(left), Some(right)) => left.date() == right.date(),
            _ => false,
        }
    }

    /// One instant, as every model-facing surface prints it: `14:07 (49s ago)`
    /// on the same day, `12-13 21:04 (17h ago)` across days, and the wall clock
    /// alone when the gap is under a second or the instant is still ahead.
    pub fn at_stamp(&self, at: i64, now: i64) -> String {
        let absolute = if self.same_day(at, now) {
            self.format_hm(at)
        } else {
            self.format_day_hm(at)
        };
        let ago = now.saturating_sub(at);
        if ago < 1_000 {
            absolute
        } else {
            format!("{absolute} ({})", ago_label(ago))
        }
    }

    /// The batch header's `now:` line: `2026-12-14 14:08:02 (周日, UTC+08:00)`.
    pub fn stamp_line(&self, millis: i64) -> String {
        let Some(datetime) = self.datetime(millis) else {
            return "unknown time".to_string();
        };

        format!(
            "{} ({}, {})",
            self.day_line(millis),
            weekday_label(datetime.weekday()),
            self.label()
        )
    }

    fn day_line(&self, millis: i64) -> String {
        let Some(datetime) = self.datetime(millis) else {
            return "unknown time".to_string();
        };

        datetime
            .format(format_description!(
                "[year]-[month]-[day] [hour]:[minute]:[second]"
            ))
            .unwrap_or_else(|_| "unknown time".to_string())
    }

    fn datetime(&self, millis: i64) -> Option<OffsetDateTime> {
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(millis) * 1_000_000)
            .ok()
            .map(|datetime| datetime.to_offset(self.offset))
    }

    /// `UTC`, `UTC+08:00`, `UTC-05:30`.
    pub fn label(&self) -> String {
        let minutes = self.offset.whole_minutes();

        if minutes == 0 {
            "UTC".to_string()
        } else {
            let sign = if minutes < 0 { '-' } else { '+' };
            let absolute = minutes.abs();
            format!("UTC{sign}{:02}:{:02}", absolute / 60, absolute % 60)
        }
    }
}

/// The weekday label a batch header prints beside the date.
fn weekday_label(weekday: Weekday) -> &'static str {
    match weekday {
        Weekday::Monday => "周一",
        Weekday::Tuesday => "周二",
        Weekday::Wednesday => "周三",
        Weekday::Thursday => "周四",
        Weekday::Friday => "周五",
        Weekday::Saturday => "周六",
        Weekday::Sunday => "周日",
    }
}

/// `49s ago` / `5m ago` / `3h ago` / `2d ago`.
fn ago_label(delta_ms: i64) -> String {
    let seconds = delta_ms / 1_000;
    if seconds < 60 {
        format!("{seconds}s ago")
    } else if seconds < 3_600 {
        format!("{}m ago", seconds / 60)
    } else if seconds < 86_400 {
        format!("{}h ago", seconds / 3_600)
    } else {
        format!("{}d ago", seconds / 86_400)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offsets_parse_in_the_documented_forms() {
        assert_eq!(Clock::parse("UTC").unwrap().label(), "UTC");
        assert_eq!(Clock::parse("z").unwrap().label(), "UTC");
        assert_eq!(Clock::parse("+08:00").unwrap().label(), "UTC+08:00");
        assert_eq!(Clock::parse("UTC+8").unwrap().label(), "UTC+08:00");
        assert_eq!(Clock::parse("GMT-05:30").unwrap().label(), "UTC-05:30");
        assert_eq!(Clock::parse("+0800").unwrap().label(), "UTC+08:00");
    }

    #[test]
    fn malformed_offsets_are_rejected_with_the_input_in_the_message() {
        assert_eq!(
            Clock::parse("Asia/Shanghai").unwrap_err().to_string(),
            "`Asia/Shanghai` is not a UTC offset (expected `UTC` or something like `+08:00`)"
        );
        assert_eq!(
            Clock::parse("+8:99").unwrap_err().to_string(),
            "`+8:99` is out of range (hours 0-23, minutes 0-59)"
        );
        assert_eq!(
            Clock::parse("").unwrap_err().to_string(),
            "empty clock offset (expected `UTC` or a fixed offset like `+08:00`)"
        );
    }

    #[test]
    fn the_same_instant_renders_in_the_clock_zone() {
        // 2023-11-14T22:13:20Z
        let millis = 1_700_000_000_000;

        assert_eq!(Clock::utc().format_time(millis), "22:13:20");
        assert_eq!(
            Clock::parse("+08:00").unwrap().format_time(millis),
            "06:13:20"
        );
        assert_eq!(
            Clock::parse("-05:30").unwrap().format_time(millis),
            "16:43:20"
        );
    }

    #[test]
    fn an_out_of_range_timestamp_degrades_to_dashes() {
        assert_eq!(Clock::utc().format_time(i64::MIN), "--:--:--");
    }

    #[test]
    fn short_stamps_are_time_of_day_and_month_day() {
        // 2026-01-01T00:00:00Z
        let millis = 1_767_225_600_000;
        assert_eq!(Clock::utc().format_hm(millis), "00:00");
        assert_eq!(Clock::utc().format_day_hm(millis), "01-01 00:00");
        assert_eq!(Clock::parse("+08:00").unwrap().format_hm(millis), "08:00");
    }

    #[test]
    fn same_day_compares_calendar_days_in_the_clock_zone() {
        // 1970-01-01T00:00:00Z, and 16h later.
        assert!(Clock::utc().same_day(0, 16 * 3_600_000));
        assert!(!Clock::parse("+08:00").unwrap().same_day(0, 16 * 3_600_000));
    }

    #[test]
    fn the_header_line_names_the_weekday_and_the_zone() {
        // 2026-01-01T00:00:00Z, a Thursday.
        assert_eq!(
            Clock::parse("+08:00")
                .unwrap()
                .stamp_line(1_767_225_600_000),
            "2026-01-01 08:00:00 (周四, UTC+08:00)"
        );
    }

    #[test]
    fn the_process_clock_falls_back_to_utc() {
        assert_eq!(process().label(), "UTC");
    }

    #[test]
    fn a_stamp_names_the_wall_clock_and_the_gap() {
        // 2026-01-01T00:00:00Z
        let millis = 1_767_225_600_000;
        let clock = Clock::utc();
        assert_eq!(clock.at_stamp(millis, millis + 30_000), "00:00 (30s ago)");
        assert_eq!(
            clock.at_stamp(millis, millis + 5 * 60_000 + 4_000),
            "00:00 (5m ago)"
        );
        assert_eq!(
            clock.at_stamp(millis, millis + 3 * 3_600_000),
            "00:00 (3h ago)"
        );
        assert_eq!(
            clock.at_stamp(millis, millis + 26 * 3_600_000),
            "01-01 00:00 (1d ago)"
        );
        // Under a second, or still ahead: the wall clock alone.
        assert_eq!(clock.at_stamp(millis, millis), "00:00");
        assert_eq!(clock.at_stamp(millis + 5_000, millis), "00:00");
    }
}
