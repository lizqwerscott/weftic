use anyhow::Result;
use serde::Deserialize;

/// Host-level escape hatch for the owner. Disabled by default: when enabled,
/// owner sessions get an unsandboxed admin_bash tool that runs on the host.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct AdminConfig {
    #[serde(default)]
    pub enabled: bool,
}

impl AdminConfig {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }
}
