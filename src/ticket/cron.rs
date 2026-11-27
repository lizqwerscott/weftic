//! Scheduled work in the Ticket architecture, from `docs/design/ticket-model.md` §7.9.
//!
//! A job is a row in `cron_jobs`; each firing is a `cron_runs` row. The
//! scheduler in `cron_service.rs` owns the transition between the two.

use anyhow::{Result, bail};

use crate::schedule::{Recurrence, Schedule};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CronJobKind {
    Shell,
    Remind,
    Task,
}

impl CronJobKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shell => "shell",
            Self::Remind => "remind",
            Self::Task => "task",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "shell" => Ok(Self::Shell),
            "remind" => Ok(Self::Remind),
            "task" => Ok(Self::Task),
            other => bail!("unknown cron kind {other}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CronNotify {
    Always,
    OnFailure,
    OnChange,
    Never,
}

impl CronNotify {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::OnFailure => "on_failure",
            Self::OnChange => "on_change",
            Self::Never => "never",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "always" => Ok(Self::Always),
            "on_failure" => Ok(Self::OnFailure),
            "on_change" => Ok(Self::OnChange),
            "never" => Ok(Self::Never),
            other => bail!("unknown cron notify policy {other}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CronOverlap {
    Skip,
    Queue,
    Replace,
    Parallel,
}

impl CronOverlap {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Skip => "skip",
            Self::Queue => "queue",
            Self::Replace => "replace",
            Self::Parallel => "parallel",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "skip" => Ok(Self::Skip),
            "queue" => Ok(Self::Queue),
            "replace" => Ok(Self::Replace),
            "parallel" => Ok(Self::Parallel),
            other => bail!("unknown cron overlap policy {other}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CronRunStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    Skipped,
    Cancelled,
}

impl CronRunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "skipped" => Ok(Self::Skipped),
            "cancelled" => Ok(Self::Cancelled),
            other => bail!("unknown cron run status {other}"),
        }
    }

    pub fn is_active(self) -> bool {
        matches!(self, Self::Pending | Self::Running)
    }
}

/// One scheduled job. `rrule` holds `Recurrence::spec()`: a five-field cron
/// expression, `once@<epoch-ms>`, or `every <secs>s`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TicketCronJob {
    pub id: String,
    pub source: String,
    pub conversation_id: String,
    pub scope: String,
    pub kind: CronJobKind,
    pub notify: CronNotify,
    pub rrule: String,
    pub next_at: i64,
    pub overlap_policy: CronOverlap,
    pub enabled: bool,
    pub command: Option<String>,
    pub script_path: Option<String>,
    pub interpreter: Option<String>,
    pub workdir: Option<String>,
    pub prompt: Option<String>,
    pub brief: Option<String>,
    pub name: Option<String>,
    pub timezone: String,
    pub max_runs: Option<i64>,
    pub runs: i64,
    pub last_result: Option<String>,
    pub fail_count: i64,
    pub meta: String,
}

impl TicketCronJob {
    pub fn new(
        id: impl Into<String>,
        conversation_id: impl Into<String>,
        scope: impl Into<String>,
        kind: CronJobKind,
        notify: CronNotify,
        rrule: impl Into<String>,
        next_at: i64,
    ) -> Self {
        Self {
            id: id.into(),
            source: "cron".to_string(),
            conversation_id: conversation_id.into(),
            scope: scope.into(),
            kind,
            notify,
            rrule: rrule.into(),
            next_at,
            overlap_policy: CronOverlap::Skip,
            enabled: true,
            command: None,
            script_path: None,
            interpreter: None,
            workdir: None,
            prompt: None,
            brief: None,
            name: None,
            timezone: "local".to_string(),
            max_runs: None,
            runs: 0,
            last_result: None,
            fail_count: 0,
            meta: "{}".to_string(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.id.is_empty() {
            bail!("cron job id must not be empty");
        }
        if self.conversation_id.is_empty() {
            bail!("cron job {} must name a conversation", self.id);
        }
        if self.scope.is_empty() {
            bail!("cron job {} must name a scope", self.id);
        }
        if self.rrule.trim().is_empty() {
            bail!("cron job {} must have a recurrence", self.id);
        }
        match self.kind {
            CronJobKind::Shell if self.command.is_none() && self.script_path.is_none() => {
                bail!("shell cron job {} needs command or script", self.id);
            }
            CronJobKind::Remind if self.prompt.as_deref().unwrap_or_default().trim().is_empty() => {
                bail!("remind cron job {} needs prompt", self.id);
            }
            CronJobKind::Task if self.brief.as_deref().unwrap_or_default().trim().is_empty() => {
                bail!("task cron job {} needs brief", self.id);
            }
            _ => {}
        }
        Ok(())
    }

    pub fn recurrence(&self) -> Result<Recurrence> {
        if let Some(raw) = self.rrule.strip_prefix("once@") {
            let at = raw
                .parse::<i64>()
                .map_err(|_| anyhow::anyhow!("cron job {} has a bad once rrule", self.id))?;
            return Ok(Recurrence::Once { at });
        }
        if let Some(raw) = self.rrule.strip_prefix("every ") {
            let secs = raw
                .strip_suffix('s')
                .and_then(|raw| raw.parse::<u64>().ok())
                .ok_or_else(|| anyhow::anyhow!("cron job {} has a bad every rrule", self.id))?;
            return Ok(Recurrence::Every { secs });
        }
        Ok(Recurrence::Cron(Schedule::parse(&self.rrule)?))
    }

    pub fn from_recurrence(
        id: impl Into<String>,
        conversation_id: impl Into<String>,
        scope: impl Into<String>,
        kind: CronJobKind,
        notify: CronNotify,
        recurrence: Recurrence,
        next_at: i64,
    ) -> Self {
        Self::new(
            id,
            conversation_id,
            scope,
            kind,
            notify,
            recurrence.spec(),
            next_at,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TicketCronRun {
    pub id: String,
    pub job_id: String,
    pub trigger_id: Option<String>,
    pub status: CronRunStatus,
    pub scheduled_at: i64,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub output: Option<String>,
    pub error: Option<String>,
    pub meta: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job() -> TicketCronJob {
        TicketCronJob::new(
            "c1",
            "conv:1",
            "chat:1",
            CronJobKind::Remind,
            CronNotify::Always,
            "0 9 * * *",
            100,
        )
    }

    #[test]
    fn a_job_validates_its_kind_payload() {
        let mut job = job();
        assert_eq!(
            job.validate().unwrap_err().to_string(),
            "remind cron job c1 needs prompt"
        );
        job.prompt = Some("stand up".to_string());
        job.validate().unwrap();
    }

    #[test]
    fn rrule_round_trips_all_recurrences() {
        let mut job = job();
        assert_eq!(
            job.recurrence().unwrap(),
            Recurrence::Cron(Schedule::parse("0 9 * * *").unwrap())
        );
        job.rrule = "every 90s".to_string();
        assert_eq!(job.recurrence().unwrap(), Recurrence::Every { secs: 90 });
        job.rrule = "once@1700".to_string();
        assert_eq!(job.recurrence().unwrap(), Recurrence::Once { at: 1700 });
    }

    #[test]
    fn enum_parsers_reject_unknown_values() {
        assert_eq!(
            CronJobKind::parse("nope").unwrap_err().to_string(),
            "unknown cron kind nope"
        );
        assert_eq!(
            CronNotify::parse("nope").unwrap_err().to_string(),
            "unknown cron notify policy nope"
        );
        assert_eq!(
            CronOverlap::parse("nope").unwrap_err().to_string(),
            "unknown cron overlap policy nope"
        );
        assert_eq!(
            CronRunStatus::parse("nope").unwrap_err().to_string(),
            "unknown cron run status nope"
        );
    }
}
