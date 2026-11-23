use std::{
    ffi::OsStr,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, bail};
use path_clean::PathClean;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

use crate::database::Database;
use crate::thread::ChatId;

/// The directories one session may touch, and the directory its relative paths
/// are resolved against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspacePolicy {
    home: PathBuf,
    roots: Vec<PathBuf>,
    cwd: PathBuf,
}

impl WorkspacePolicy {
    /// A workspace whose home is also its only root and its cwd.
    pub fn new(home: impl Into<PathBuf>) -> Self {
        let home = home.into();
        Self {
            cwd: home.clone(),
            roots: vec![home.clone()],
            home,
        }
    }

    pub fn with_roots(mut self, roots: impl IntoIterator<Item = PathBuf>) -> Self {
        self.roots = roots.into_iter().collect();
        self
    }

    /// Relative paths resolve here. It is still created and confined.
    pub fn with_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.cwd = cwd.into();
        self
    }

    pub fn home(&self) -> &Path {
        &self.home
    }
}

#[derive(Debug)]
pub struct Workspace {
    home: PathBuf,
    roots: Vec<PathBuf>,
    cwd: PathBuf,
}

impl Workspace {
    /// Create every directory the policy names and canonicalise them once, so
    /// later path checks never compare against a symlinked spelling.
    pub fn new(policy: &WorkspacePolicy) -> Result<Self> {
        let home = prepare_dir(&policy.home, "workspace home")?;

        let mut roots = Vec::with_capacity(policy.roots.len() + 1);
        roots.push(home.clone());
        for root in &policy.roots {
            roots.push(prepare_dir(root, "workspace root")?);
        }
        let roots = dedupe_roots(roots);

        let cwd = prepare_dir(&policy.cwd, "workspace cwd")?;
        ensure_inside(&roots, &cwd)?;

        Ok(Self { home, roots, cwd })
    }

    /// Resolve a tool-supplied path. Relative paths start at the cwd; absolute
    /// paths are allowed only inside one of the roots.
    pub fn resolve(&self, raw: &str) -> Result<PathBuf> {
        let raw_path = Path::new(raw);

        let candidate = if raw_path.is_absolute() {
            raw_path.to_path_buf()
        } else {
            self.cwd.join(raw_path)
        };

        let candidate = candidate.clean();

        let mut ancestor: &Path = &candidate;
        let mut missing: Vec<&OsStr> = Vec::new();

        while !ancestor.exists() {
            let name = ancestor.file_name().ok_or_else(|| {
                anyhow::anyhow!("no existing ancestor for {}", candidate.display())
            })?;
            missing.push(name);
            ancestor = ancestor.parent().ok_or_else(|| {
                anyhow::anyhow!("no existing ancestor for {}", candidate.display())
            })?;
        }

        let canonical_ancestor = ancestor.canonicalize()?;

        let mut final_path = canonical_ancestor;
        for comp in missing.iter().rev() {
            final_path.push(comp);
        }

        ensure_inside(&self.roots, &final_path)?;

        Ok(final_path)
    }

    /// The durable home of this workspace. Files written here survive scratch
    /// cleanup.
    pub fn home(&self) -> &Path {
        &self.home
    }

    /// Every directory this workspace may read or write.
    pub fn roots(&self) -> &[PathBuf] {
        &self.roots
    }

    /// Where relative paths resolve.
    pub fn cwd(&self) -> &Path {
        &self.cwd
    }
}

fn prepare_dir(path: &Path, what: &str) -> Result<PathBuf> {
    if !path.exists() {
        fs::create_dir_all(path).with_context(|| format!("creating {what} {}", path.display()))?;
    }

    if !path.is_dir() {
        bail!("{what} is not a directory: {}", path.display());
    }

    path.canonicalize()
        .with_context(|| format!("resolving {what} {}", path.display()))
}

fn ensure_inside(roots: &[PathBuf], path: &Path) -> Result<()> {
    if roots.iter().any(|root| path.starts_with(root)) {
        Ok(())
    } else {
        Err(anyhow::anyhow!(
            "path escapes workspace: {}",
            path.display()
        ))
    }
}

fn dedupe_roots(roots: Vec<PathBuf>) -> Vec<PathBuf> {
    let mut sorted = roots;
    sorted.sort();
    sorted.dedup();

    let mut res: Vec<PathBuf> = Vec::new();

    'outer: for p in sorted {
        for r in &res {
            if p.starts_with(r) {
                continue 'outer;
            }
        }
        res.push(p);
    }

    res
}

/// Which of a workspace's directories a session should start in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Room {
    /// A normal chat session: its cwd is the scope home.
    Session,
    /// The scope router's scratch directory.
    Router,
    /// One worker's private scratch directory.
    Worker(String),
}

/// A resolved scope: where its files live and which directories it may see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceView {
    pub home: PathBuf,
    pub roots: Vec<PathBuf>,
    pub cwd: PathBuf,
}

impl WorkspaceView {
    pub fn policy(&self) -> WorkspacePolicy {
        WorkspacePolicy::new(self.home.clone())
            .with_roots(self.roots.clone())
            .with_cwd(self.cwd.clone())
    }
}

/// Turn a scope into directories, materialising bindings on first use.
///
/// The database, not this type, is the authority: once a chat has been bound
/// its directory is read back rather than re-derived, so a restart (or a
/// migration that moved the files) cannot silently hand it a new one.
pub struct WorkspaceResolver {
    base: PathBuf,
    database: Arc<Database>,
}

impl WorkspaceResolver {
    pub fn new(base: impl Into<PathBuf>, database: Arc<Database>) -> Self {
        Self {
            base: base.into(),
            database,
        }
    }

    #[allow(dead_code)]
    pub fn base(&self) -> &Path {
        &self.base
    }

    /// Resolve a chat's current scope, then its view.
    #[allow(dead_code)]
    pub async fn for_chat(&self, chat: &ChatId, room: Room) -> Result<WorkspaceView> {
        let scope = match self.database.chat_scope(chat.as_str()).await? {
            Some(record) => record.scope,
            None => format!("chat:{}", chat.as_str()),
        };

        self.for_scope(&scope, room).await
    }

    /// Resolve a scope to its home, roots, and the cwd for `room`.
    ///
    /// One chat means its own workspace is the home. Two or more mean a scope
    /// directory is the home and every chat workspace is an extra root. Either
    /// way the view is persisted, so a later merge only moves bindings, never
    /// files.
    pub async fn for_scope(&self, scope: &str, room: Room) -> Result<WorkspaceView> {
        let scope = self.database.resolve_scope(scope).await?;
        let chats = self.database.chats_in_scope(&scope).await?;

        let mut keep = Vec::with_capacity(chats.len());
        for chat in &chats {
            let path = self.chat_path(&chat.chat_id)?;
            let id = format!("chat:{}", chat.chat_id);
            self.database.ensure_workspace(&id, &path, "chat").await?;
            self.database
                .bind_chat_workspace(&chat.chat_id, &id)
                .await?;
            self.database.add_scope_workspace(&scope, &id).await?;
            keep.push(id);
        }

        let home_id = if keep.len() == 1 {
            keep[0].clone()
        } else {
            let id = format!("scope:{scope}");
            let path = self.scope_home_path(&scope);
            self.database.ensure_workspace(&id, &path, "scope").await?;
            self.database.add_scope_workspace(&scope, &id).await?;
            id
        };

        self.database
            .prune_scope_chat_workspaces(&scope, &keep)
            .await?;
        self.database.set_scope_home(&scope, &home_id).await?;

        let entries = self.database.scope_workspaces(&scope).await?;
        let home = entries
            .iter()
            .find(|entry| entry.is_home)
            .map(|entry| entry.path.clone())
            .ok_or_else(|| anyhow::anyhow!("scope {scope} has no home workspace"))?;
        let roots = entries.into_iter().map(|entry| entry.path).collect();

        let cwd = cwd_for(&home, &room);

        Ok(WorkspaceView { home, roots, cwd })
    }

    /// A view narrowed to one workspace of the scope: its home and its only
    /// root are that workspace. A router uses this when it dispatches a worker
    /// for one repository instead of the whole audience.
    pub async fn for_workspace(
        &self,
        scope: &str,
        workspace_id: &str,
        room: Room,
    ) -> Result<WorkspaceView> {
        let scope = self.database.resolve_scope(scope).await?;
        let entries = self.database.scope_workspaces(&scope).await?;
        let home = entries
            .into_iter()
            .find(|entry| entry.workspace_id == workspace_id)
            .map(|entry| entry.path)
            .ok_or_else(|| anyhow::anyhow!("workspace {workspace_id} is not in scope {scope}"))?;
        let cwd = cwd_for(&home, &room);

        Ok(WorkspaceView {
            roots: vec![home.clone()],
            home,
            cwd,
        })
    }

    fn chat_path(&self, chat_id: &str) -> Result<PathBuf> {
        Ok(chat_workspace_path(&self.base, chat_id))
    }

    fn scope_home_path(&self, scope: &str) -> PathBuf {
        let encoded = safe_component(scope);
        let name = if encoded.len() <= 96 {
            encoded
        } else {
            format!("{}-{:016x}", &encoded[..96], fnv1a(scope.as_bytes()))
        };

        self.base.join("scopes").join(name)
    }
}

/// How long a worker's private scratch directory is kept after its last write.
pub const WORKER_ROOM_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Remove worker scratch directories older than [`WORKER_ROOM_TTL`].
///
/// Worker rooms are scratch, not storage: deliverables must be written under
/// the scope home or one of its roots. The sweep is depth-limited and does not
/// follow symlinks, so a symlinked `.weftic` cannot reach outside `base`.
pub fn sweep_worker_rooms(base: &Path) -> usize {
    sweep_worker_rooms_at(base, WORKER_ROOM_TTL, SystemTime::now())
}

fn sweep_worker_rooms_at(base: &Path, ttl: Duration, now: SystemTime) -> usize {
    let cutoff = now.checked_sub(ttl).unwrap_or(SystemTime::UNIX_EPOCH);
    let mut removed = 0;
    let mut frontier = vec![(base.to_path_buf(), 0usize)];

    while let Some((dir, depth)) = frontier.pop() {
        if depth > 8 {
            continue;
        }

        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };

        for entry in entries.flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if !kind.is_dir() {
                continue;
            }

            let path = entry.path();
            if entry.file_name() == ".weftic" {
                removed += prune_rooms(&path.join("workers"), cutoff);
                continue;
            }

            frontier.push((path, depth + 1));
        }
    }

    removed
}

fn prune_rooms(workers: &Path, cutoff: SystemTime) -> usize {
    let Ok(entries) = fs::read_dir(workers) else {
        return 0;
    };

    let mut removed = 0;
    for entry in entries.flatten() {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if !kind.is_dir() {
            continue;
        }

        let path = entry.path();
        let old = entry
            .metadata()
            .and_then(|metadata| metadata.modified())
            .map(|modified| modified < cutoff)
            .unwrap_or(false);
        if old && fs::remove_dir_all(&path).is_ok() {
            removed += 1;
        }
    }

    removed
}

fn cwd_for(home: &Path, room: &Room) -> PathBuf {
    match room {
        Room::Session => home.to_path_buf(),
        Room::Router => home.join(".weftic").join("router"),
        Room::Worker(id) => home
            .join(".weftic")
            .join("workers")
            .join(safe_component(id)),
    }
}

/// A chat's durable directory inside `base`.
///
/// A canonical [`ChatId`] is four percent-encoded fields, so its segments are
/// already safe path components and are used as-is; anything else is encoded
/// as one component. Using the segments directly keeps `telegram:group:...`
/// readable instead of encoding the `%` of every field a second time.
pub(crate) fn chat_workspace_path(base: &Path, chat_id: &str) -> PathBuf {
    let mut path = base.join("chats");
    let parts: Vec<&str> = chat_id.split(':').collect();

    if parts.len() == 4
        && parts
            .iter()
            .all(|part| !part.is_empty() && is_encoded_segment(part))
    {
        for part in parts {
            path.push(part);
        }
    } else {
        path.push(safe_component(chat_id));
    }

    path
}

/// Already percent-encoded, with no character that could change the path.
fn is_encoded_segment(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'%')
}

fn safe_component(value: &str) -> String {
    utf8_percent_encode(value, NON_ALPHANUMERIC).to_string()
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// A unique, non-colliding directory under the system temp dir, for tests that
/// need a legal workspace base for `Workspace::new` to create roots under.
#[cfg(test)]
pub(crate) fn temp_base(tag: &str) -> PathBuf {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);

    std::env::temp_dir().join(format!("weftic-{tag}-{}-{n}", std::process::id()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn workspace(cwd: &Path) -> Workspace {
        Workspace::new(&WorkspacePolicy::new(cwd)).expect("workspace")
    }

    #[test]
    fn relative_paths_resolve_under_the_cwd() {
        let cwd = temp_base("ws-rel");
        let ws = workspace(&cwd);

        assert_eq!(
            ws.resolve("sub/file.txt").unwrap(),
            cwd.join("sub/file.txt")
        );
    }

    #[test]
    fn an_absolute_path_inside_a_root_is_allowed() {
        let home = temp_base("ws-home");
        let other = temp_base("ws-other");
        let ws = Workspace::new(
            &WorkspacePolicy::new(home.clone()).with_roots([home.clone(), other.clone()]),
        )
        .expect("workspace");
        let inside = other.join("inside.txt");

        assert_eq!(ws.resolve(inside.to_str().unwrap()).unwrap(), inside);
    }

    #[test]
    fn a_dot_dot_escape_is_rejected() {
        let cwd = temp_base("ws-dotdot");
        let ws = workspace(&cwd);

        let error = ws.resolve("../outside.txt").unwrap_err().to_string();

        assert_eq!(
            error,
            format!(
                "path escapes workspace: {}",
                cwd.parent().unwrap().join("outside.txt").display()
            )
        );
    }

    #[test]
    fn an_absolute_path_outside_the_roots_is_rejected() {
        let ws = workspace(&temp_base("ws-outside"));

        let error = ws.resolve("/etc/hosts").unwrap_err().to_string();

        assert_eq!(error, "path escapes workspace: /etc/hosts");
    }

    #[test]
    fn a_cwd_outside_the_roots_is_rejected_at_construction() {
        let home = temp_base("ws-cwd-home");
        let outside = temp_base("ws-cwd-outside");
        fs::create_dir_all(&outside).unwrap();

        let error = Workspace::new(&WorkspacePolicy::new(home).with_cwd(outside.clone()))
            .unwrap_err()
            .to_string();

        assert_eq!(
            error,
            format!("path escapes workspace: {}", outside.display())
        );
    }

    async fn resolver_base(
        tag: &str,
    ) -> (
        WorkspaceResolver,
        PathBuf,
        std::sync::Arc<crate::database::Database>,
    ) {
        let base = temp_base(tag);
        let database = std::sync::Arc::new(
            crate::database::Database::in_memory()
                .await
                .expect("database"),
        );
        let resolver = WorkspaceResolver::new(base.clone(), database.clone());
        (resolver, base, database)
    }

    #[tokio::test]
    async fn one_chat_scope_uses_the_chat_workspace_as_home() {
        let (resolver, base, database) = resolver_base("resolver-single").await;
        database
            .record_chat_scope(
                "telegram:direct:default:1",
                "chat:telegram:direct:default:1",
                "chat",
            )
            .await
            .unwrap();

        let view = resolver
            .for_scope("chat:telegram:direct:default:1", Room::Session)
            .await
            .unwrap();

        let home = base.join("chats/telegram/direct/default/1");
        assert_eq!(view.home, home);
        assert_eq!(view.roots, vec![home.clone()]);
        assert_eq!(view.cwd, home);
    }

    #[tokio::test]
    async fn two_chats_in_one_scope_put_a_scope_home_first() {
        let (resolver, base, database) = resolver_base("resolver-union").await;
        for chat in ["telegram:direct:default:1", "qq:direct:default:2"] {
            database
                .record_chat_scope(chat, "dm:p1", "person")
                .await
                .unwrap();
        }

        let view = resolver.for_scope("dm:p1", Room::Router).await.unwrap();

        let home = base.join("scopes").join("dm%3Ap1");
        assert_eq!(view.home, home);
        assert!(
            view.roots
                .contains(&base.join("chats/telegram/direct/default/1"))
        );
        assert!(view.roots.contains(&base.join("chats/qq/direct/default/2")));
        assert_eq!(view.cwd, home.join(".weftic/router"));
    }

    #[tokio::test]
    async fn a_scope_that_shrinks_keeps_its_old_home_as_a_root() {
        let (resolver, base, database) = resolver_base("resolver-shrink").await;
        database
            .record_chat_scope("telegram:direct:default:1", "dm:p1", "person")
            .await
            .unwrap();
        database
            .record_chat_scope("qq:direct:default:2", "dm:p1", "person")
            .await
            .unwrap();
        resolver.for_scope("dm:p1", Room::Session).await.unwrap();

        database
            .record_chat_scope("qq:direct:default:2", "chat:qq:direct:default:2", "chat")
            .await
            .unwrap();
        let view = resolver.for_scope("dm:p1", Room::Session).await.unwrap();

        assert_eq!(view.home, base.join("chats/telegram/direct/default/1"));
        assert!(view.roots.contains(&base.join("scopes").join("dm%3Ap1")));
    }

    #[tokio::test]
    async fn a_merge_keeps_the_old_scope_home_as_a_root() {
        let (resolver, base, database) = resolver_base("resolver-merge").await;
        for chat in ["telegram:direct:default:1", "qq:direct:default:2"] {
            database
                .record_chat_scope(chat, "dm:p1", "person")
                .await
                .unwrap();
        }
        database
            .record_chat_scope("telegram:group:default:room1", "owner", "owner")
            .await
            .unwrap();
        resolver.for_scope("dm:p1", Room::Session).await.unwrap();
        resolver.for_scope("owner", Room::Session).await.unwrap();

        database.merge_scope("dm:p1", "owner").await.unwrap();
        let view = resolver.for_scope("owner", Room::Session).await.unwrap();

        assert_eq!(view.home, base.join("scopes/owner"));
        assert!(view.roots.contains(&base.join("scopes/dm%3Ap1")));
        assert!(
            view.roots
                .contains(&base.join("chats/telegram/direct/default/1"))
        );
        assert!(view.roots.contains(&base.join("chats/qq/direct/default/2")));
    }

    #[tokio::test]
    async fn an_unmerged_scope_does_not_inherit_the_canonical_home() {
        let (resolver, base, database) = resolver_base("resolver-unmerge").await;
        for chat in ["telegram:direct:default:1", "qq:direct:default:2"] {
            database
                .record_chat_scope(chat, "dm:p1", "person")
                .await
                .unwrap();
        }
        database
            .record_chat_scope("telegram:group:default:room1", "owner", "owner")
            .await
            .unwrap();
        resolver.for_scope("dm:p1", Room::Session).await.unwrap();
        resolver.for_scope("owner", Room::Session).await.unwrap();
        database.merge_scope("dm:p1", "owner").await.unwrap();

        database.unmerge_scope("dm:p1").await.unwrap();
        let split = resolver.for_scope("dm:p1", Room::Session).await.unwrap();

        assert_eq!(split.home, base.join("scopes/dm%3Ap1"));
        assert!(!split.roots.contains(&base.join("scopes/owner")));
        let joined = resolver.for_scope("owner", Room::Session).await.unwrap();
        assert_eq!(joined.home, base.join("chats/telegram/group/default/room1"));
        assert!(joined.roots.contains(&base.join("scopes/dm%3Ap1")));
    }

    #[tokio::test]
    async fn a_narrowed_workspace_has_only_itself_as_its_root() {
        let (resolver, base, database) = resolver_base("resolver-narrow").await;
        for chat in ["telegram:direct:default:1", "qq:direct:default:2"] {
            database
                .record_chat_scope(chat, "dm:p1", "person")
                .await
                .unwrap();
        }
        resolver.for_scope("dm:p1", Room::Session).await.unwrap();

        let view = resolver
            .for_workspace(
                "dm:p1",
                "chat:telegram:direct:default:1",
                Room::Worker("w1".to_owned()),
            )
            .await
            .unwrap();

        assert_eq!(view.home, base.join("chats/telegram/direct/default/1"));
        assert_eq!(view.roots, vec![view.home.clone()]);
        assert_eq!(view.cwd, view.home.join(".weftic/workers/w1"));
    }

    #[tokio::test]
    async fn a_workspace_outside_the_scope_is_rejected() {
        let (resolver, _, database) = resolver_base("resolver-foreign").await;
        database
            .record_chat_scope("telegram:direct:default:1", "owner", "owner")
            .await
            .unwrap();
        database
            .record_chat_scope("qq:direct:default:2", "chat:qq:direct:default:2", "chat")
            .await
            .unwrap();
        resolver.for_scope("owner", Room::Session).await.unwrap();

        let error = resolver
            .for_workspace("owner", "chat:qq:direct:default:2", Room::Session)
            .await
            .unwrap_err()
            .to_string();

        assert_eq!(
            error,
            "workspace chat:qq:direct:default:2 is not in scope owner"
        );
    }

    #[test]
    fn old_worker_rooms_are_swept_but_fresh_ones_survive() {
        let base = temp_base("ws-sweep");
        let home = base.join("chats/telegram/direct/default/1");
        let old = home.join(".weftic/workers/w1");
        let fresh = home.join(".weftic/workers/w2");
        let router = home.join(".weftic/router");
        for dir in [&old, &fresh, &router] {
            fs::create_dir_all(dir).unwrap();
        }
        fs::write(old.join("notes.txt"), "scratch").unwrap();
        fs::File::open(&old)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(8 * 24 * 60 * 60))
            .unwrap();

        assert_eq!(sweep_worker_rooms(&base), 1);
        assert!(!old.exists());
        assert!(fresh.exists());
        assert!(router.exists());
    }

    #[test]
    fn a_symlink_out_of_a_root_is_rejected() {
        let home = temp_base("ws-link-home");
        let outside = temp_base("ws-link-outside");
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, home.join("escape")).unwrap();

        let ws = Workspace::new(&WorkspacePolicy::new(home.clone())).expect("workspace");
        let error = ws.resolve("escape/secret.txt").unwrap_err().to_string();

        assert_eq!(
            error,
            format!(
                "path escapes workspace: {}",
                outside.join("secret.txt").display()
            )
        );
    }
}
