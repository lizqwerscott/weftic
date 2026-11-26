//! Where produced images live on disk.
//!
//! One flat directory per scope home: `<home>/images/<sha256>.png`. The file
//! name *is* the handle: `image_id` is the digest stem, so turning an id back
//! into a path is `dir.join(id + ".png")` and nothing has to be remembered
//! between turns. Content addressing makes a repeated image free to store.
//!
//! Nothing here resolves paths through [`crate::workspace::Workspace`]: the
//! caller passes `ctx.workspace.home().join(image_dir)`, which is already
//! inside the roots.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};

pub const EXTENSION: &str = "png";
/// A sha256 digest, in lowercase hex.
const ID_LEN: usize = 64;

/// One image on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredImage {
    /// The content digest; also the file stem and the `image_id` the model sees.
    pub id: String,
    pub path: PathBuf,
}

/// The content digest of `bytes`, lowercase hex.
pub fn id_of(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(ID_LEN);
    for byte in digest {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

/// Write `bytes` into `dir` under its digest. An image already there is left
/// alone: same bytes, same name, no second write.
pub fn save(dir: &Path, bytes: &[u8]) -> Result<StoredImage> {
    if bytes.is_empty() {
        bail!("refusing to save an empty image into `{}`", dir.display());
    }
    fs::create_dir_all(dir)
        .with_context(|| format!("creating the image directory `{}`", dir.display()))?;

    let id = id_of(bytes);
    let path = dir.join(format!("{id}.{EXTENSION}"));
    if !path.exists() {
        fs::write(&path, bytes)
            .with_context(|| format!("writing the image `{}`", path.display()))?;
    }
    Ok(StoredImage { id, path })
}

/// Whether `id` can be a digest stem: 64 lowercase hex characters and nothing
/// else, which also rules out `..` and absolute paths.
pub fn id_is_valid(id: &str) -> bool {
    id.len() == ID_LEN
        && id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Resolve an `image_id` to a file that exists right now.
pub fn path_of(dir: &Path, id: &str) -> Option<PathBuf> {
    if !id_is_valid(id) {
        return None;
    }
    let path = dir.join(format!("{id}.{EXTENSION}"));
    path.is_file().then_some(path)
}

/// Delete the oldest images beyond `keep`, newest first. Returns how many went.
pub fn prune(dir: &Path, keep: usize) -> Result<usize> {
    if !dir.is_dir() {
        return Ok(0);
    }
    let mut images: Vec<(SystemTime, PathBuf)> = fs::read_dir(dir)
        .with_context(|| format!("reading the image directory `{}`", dir.display()))?
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == EXTENSION))
        .filter_map(|entry| {
            let modified = entry.metadata().ok()?.modified().ok()?;
            Some((modified, entry.path()))
        })
        .collect();
    if images.len() <= keep {
        return Ok(0);
    }
    images.sort_by_key(|(modified, _)| std::cmp::Reverse(*modified));
    let mut removed = 0;
    for (_, path) in images.into_iter().skip(keep) {
        if fs::remove_file(&path).is_ok() {
            removed += 1;
        }
    }
    Ok(removed)
}
