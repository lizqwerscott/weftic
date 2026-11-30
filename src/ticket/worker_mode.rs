//! How a Worker treats one delivery: a question about existing work, or work to do.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerMode {
    /// Read-only: answer, ask for missing information, or hand the input back.
    Query,
    /// Execute: use the full worker tool set and finish with a report.
    Work,
}

impl WorkerMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Work => "work",
        }
    }
}
