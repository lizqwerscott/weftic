use std::{
    env, fs,
    path::{Path, PathBuf},
    sync::OnceLock,
};

use anyhow::{Result, anyhow, bail};

use crate::workspace::Workspace;

/// System directories every sandboxed command may read but never write.
const READ_ONLY_SYSTEM_DIRS: &[&str] = &["/usr", "/etc", "/opt", "/nix/store"];
/// Top-level paths that are usually symlinks into /usr.
const SYSTEM_LINKS: &[&str] = &["/bin", "/sbin", "/lib", "/lib64"];

static BWRAP: OnceLock<Option<PathBuf>> = OnceLock::new();

/// The bubblewrap binary, discovered once. WEFTIC_BWRAP overrides PATH.
pub fn bwrap() -> Option<&'static PathBuf> {
    BWRAP.get_or_init(find_bwrap).as_ref()
}

/// Whether Exec tools can run at all on this host.
pub fn available() -> bool {
    bwrap().is_some()
}

fn find_bwrap() -> Option<PathBuf> {
    if let Some(explicit) = env::var_os("WEFTIC_BWRAP") {
        let explicit = PathBuf::from(explicit);
        if explicit.is_file() {
            return Some(explicit);
        }
    }
    let path = env::var_os("PATH")?;
    env::split_paths(&path)
        .map(|dir| dir.join("bwrap"))
        .find(|candidate| candidate.is_file())
}

/// A bubblewrap invocation that exposes only the workspace roots as writable.
///
/// The sandbox deliberately keeps the network namespace shared: jobs are build
/// and test processes, and cutting the network would break most of them. It does
/// cut PID visibility and mounts, so the host home and neighbouring workspaces
/// are not reachable by path.
#[derive(Debug, Clone)]
pub struct Sandbox {
    program: PathBuf,
    roots: Vec<PathBuf>,
}

impl Sandbox {
    /// Build a sandbox for one session's workspace. Fails closed when bubblewrap
    /// is missing, and refuses a workspace rooted at / because binding it
    /// read-write would expose the whole host.
    pub fn for_workspace(workspace: &Workspace) -> Result<Self> {
        let program = bwrap().cloned().ok_or_else(|| {
            anyhow!(
                "bash is unavailable: bubblewrap (bwrap) was not found on PATH; install bubblewrap to enable shell commands"
            )
        })?;
        let roots = workspace.roots().to_vec();
        if roots.iter().any(|root| root == Path::new("/")) {
            bail!("bash is unavailable: refusing to sandbox a workspace rooted at /");
        }
        Ok(Self { program, roots })
    }

    /// The interpreter to execute. Kept separate so tests can inspect the
    /// argument list without launching a process.
    pub fn program(&self) -> &Path {
        &self.program
    }

    /// Arguments up to (but not including) the command to execute.
    pub fn arguments(&self, workdir: &Path) -> Vec<std::ffi::OsString> {
        let mut args: Vec<std::ffi::OsString> = Vec::new();

        for dir in READ_ONLY_SYSTEM_DIRS {
            let path = Path::new(dir);
            if path.exists() {
                args.push("--ro-bind".into());
                args.push(path.as_os_str().to_owned());
                args.push(path.as_os_str().to_owned());
            }
        }

        for link in SYSTEM_LINKS {
            let path = Path::new(link);
            let Ok(metadata) = fs::symlink_metadata(path) else {
                continue;
            };
            if metadata.file_type().is_symlink() {
                if let Ok(target) = fs::read_link(path) {
                    args.push("--symlink".into());
                    args.push(target.into_os_string());
                    args.push(path.as_os_str().to_owned());
                }
            } else {
                args.push("--ro-bind".into());
                args.push(path.as_os_str().to_owned());
                args.push(path.as_os_str().to_owned());
            }
        }

        for arg in ["--dev", "/dev", "--proc", "/proc", "--tmpfs", "/tmp"] {
            args.push(arg.into());
        }

        for root in &self.roots {
            args.push("--bind".into());
            args.push(root.as_os_str().to_owned());
            args.push(root.as_os_str().to_owned());
        }

        for arg in ["--unshare-pid", "--die-with-parent", "--chdir"] {
            args.push(arg.into());
        }
        args.push(workdir.as_os_str().to_owned());

        args
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sandbox(roots: Vec<PathBuf>) -> Sandbox {
        Sandbox {
            program: PathBuf::from("/usr/bin/bwrap"),
            roots,
        }
    }

    #[test]
    fn roots_are_bound_read_write_and_the_workdir_is_selected() {
        let root = PathBuf::from("/work/chats/telegram/direct/default/1");
        let args = sandbox(vec![root.clone()]).arguments(&root);
        let rendered: Vec<String> = args
            .iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();

        let bind = rendered
            .windows(3)
            .find(|window| window[0] == "--bind")
            .expect("a read-write bind");
        assert_eq!(bind[1], root.to_string_lossy());
        assert_eq!(bind[2], root.to_string_lossy());
        assert_eq!(rendered.last().unwrap(), &root.to_string_lossy());
        assert!(rendered.contains(&"--unshare-pid".to_owned()));
        assert!(rendered.contains(&"--die-with-parent".to_owned()));
    }

    #[test]
    fn the_host_home_is_not_mounted() {
        let root = PathBuf::from("/work");
        let rendered: Vec<String> = sandbox(vec![root.clone()])
            .arguments(&root)
            .iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();

        assert!(!rendered.iter().any(|arg| arg == "/home"));
        assert!(!rendered.iter().any(|arg| arg == "/root"));
    }

    #[tokio::test]
    async fn a_sandboxed_shell_cannot_see_the_host_home() {
        if !available() {
            return;
        }
        let base = crate::workspace::temp_base("sandbox-home");
        let workspace = Workspace::new(&crate::workspace::WorkspacePolicy::new(&base))
            .expect("temporary workspace");
        let sandbox = Sandbox::for_workspace(&workspace).expect("sandbox");

        let mut command = tokio::process::Command::new(sandbox.program());
        command
            .args(sandbox.arguments(workspace.cwd()))
            .arg("bash")
            .arg("-c")
            .arg("test ! -e /home && test ! -e /root && touch marker && printf done");
        let output = command.output().await.expect("bwrap runs");

        assert!(
            output.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&output.stdout), "done");
        assert!(base.join("marker").exists());
    }
}
