//! Process-local hand-off for memory capture digests that are still being
//! computed on a blocking follower thread.
//!
//! The capture writes `mem_image.json` before the digest is ready, marking the
//! new lower with its file size and an empty digest. Publishing or resuming
//! reads the pending handle by the layer's path, waits only where the digest is
//! actually needed, and rewrites the config atomically with digest and size so
//! no reader ever sees an incomplete configuration. A process that restarts
//! before completion falls back to hashing the local layer file.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use overlaybd::config::{load_image_config, ImageConfig};
use tracing::warn;

use crate::digest::{FileDigest, PendingDigest};

const PENDING_ENTRY_TTL: Duration = Duration::from_secs(60 * 60);

#[derive(Clone)]
struct Entry {
    pending: PendingDigest,
    created: Instant,
}

fn registry() -> &'static Mutex<HashMap<PathBuf, Entry>> {
    static REGISTRY: OnceLock<Mutex<HashMap<PathBuf, Entry>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn registry_key(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Registers a pending capture digest and arranges for `mem_image.json` to be
/// completed as soon as the digest resolves.
pub(crate) fn register_pending_capture_digest(
    config_path: PathBuf,
    layer_path: PathBuf,
    pending: PendingDigest,
) {
    let key = registry_key(&layer_path);
    {
        let mut map = registry().lock().unwrap_or_else(PoisonError::into_inner);
        map.retain(|_, entry| {
            entry.created.elapsed() < PENDING_ENTRY_TTL || !entry.pending.is_ready()
        });
        map.insert(
            key,
            Entry {
                pending: pending.clone(),
                created: Instant::now(),
            },
        );
    }
    let task_pending = pending;
    let config_path_task = config_path;
    let layer_path_task = layer_path;
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            if let Ok(descriptor) = task_pending.resolve().await {
                if let Err(error) =
                    complete_mem_image_lower(&config_path_task, &layer_path_task, &descriptor).await
                {
                    warn!(
                        config = %config_path_task.display(),
                        layer = %layer_path_task.display(),
                        error = %error,
                        "failed to complete mem image config after capture digest resolved"
                    );
                }
            }
        });
    }
}

/// Takes the pending digest registered for `layer_path`, if any.
pub(crate) fn take_pending_capture_digest(layer_path: &Path) -> Option<PendingDigest> {
    registry()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&registry_key(layer_path))
        .map(|entry| entry.pending)
}

/// Rewrites `mem_image.json` with the resolved descriptor for `layer_path`.
pub(crate) async fn complete_mem_image_lower(
    config_path: &Path,
    layer_path: &Path,
    descriptor: &FileDigest,
) -> Result<()> {
    let mut config = load_image_config(config_path)
        .with_context(|| format!("load mem image config '{}'", config_path.display()))?;
    let mut changed = false;
    for lower in &mut config.lowers {
        if lower.file.is_empty() || !same_path(Path::new(&lower.file), layer_path) {
            continue;
        }
        if lower.digest != descriptor.sha256 || lower.size != descriptor.size {
            lower.digest = descriptor.sha256.clone();
            lower.size = descriptor.size;
            changed = true;
        }
    }
    if changed {
        write_mem_image_config(config_path, &config)?;
    }
    Ok(())
}

/// Completes every marker lower of `config_path` before a local resume reads
/// the configuration. A missing pending handle (process restart) falls back to
/// hashing the local layer file on a blocking thread.
pub(crate) async fn complete_incomplete_mem_image_config(config_path: &Path) -> Result<()> {
    let mut config = load_image_config(config_path)
        .with_context(|| format!("load mem image config '{}'", config_path.display()))?;
    let mut changed = false;
    for lower in &mut config.lowers {
        if lower.file.is_empty() || !lower.digest.is_empty() || lower.size == 0 {
            continue;
        }
        let path = PathBuf::from(&lower.file);
        let descriptor = match take_pending_capture_digest(&path) {
            Some(pending) => pending.resolve().await.with_context(|| {
                format!("await capture digest for memory layer '{}'", path.display())
            })?,
            None => {
                let path_for_hash = path.clone();
                tokio::task::spawn_blocking(move || FileDigest::describe_blocking(&path_for_hash))
                    .await
                    .map_err(|error| anyhow::anyhow!("join memory layer digest task: {error}"))?
                    .with_context(|| {
                        format!(
                            "describe memory layer '{}' while completing mem image config",
                            path.display()
                        )
                    })?
            }
        };
        lower.digest = descriptor.sha256;
        lower.size = descriptor.size;
        changed = true;
    }
    if changed {
        write_mem_image_config(config_path, &config)?;
    }
    Ok(())
}

/// Writes the completed `mem_image.json` atomically with the same pretty JSON
/// shape the capture writes.
pub(crate) fn write_mem_image_config(config_path: &Path, config: &ImageConfig) -> Result<()> {
    let bytes =
        serde_json::to_vec_pretty(config).context("serialize completed mem image config")?;
    crate::overlaybd::write_file_atomically_with_hook(config_path, &bytes, "mem image config", None)
}

fn same_path(left: &Path, right: &Path) -> bool {
    if left == right {
        return true;
    }
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::digest::{manual_pending_digest, sha256_digest};

    fn write_marker_config(config_path: &Path, layer_path: &Path, size: u64) {
        let value = serde_json::json!({
            "repoBlobUrl": "",
            "lowers": [{
                "file": layer_path.display().to_string(),
                "digest": "",
                "size": size,
            }],
            "upper": {},
            "resultFile": "",
        });
        std::fs::write(config_path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
    }

    #[tokio::test]
    async fn complete_incomplete_config_waits_for_pending_digest_and_writes_descriptor() {
        let temp = tempfile::tempdir().unwrap();
        let layer_path = temp.path().join("overlaybd.commit");
        let data = b"memory layer bytes".to_vec();
        std::fs::write(&layer_path, &data).unwrap();
        let config_path = temp.path().join("mem_image.json");
        write_marker_config(&config_path, &layer_path, data.len() as u64);

        let (pending, control) = manual_pending_digest();
        register_pending_capture_digest(config_path.clone(), layer_path.clone(), pending);

        let config_for_task = config_path.clone();
        let completion =
            tokio::spawn(
                async move { complete_incomplete_mem_image_config(&config_for_task).await },
            );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !completion.is_finished(),
            "completion must wait for the capture digest before reading the config"
        );

        let descriptor = FileDigest {
            size: data.len() as u64,
            sha256: sha256_digest(&data),
        };
        control.complete(descriptor.clone());
        completion.await.unwrap().expect("complete mem config");

        let config = load_image_config(&config_path).expect("load completed config");
        assert_eq!(config.lowers[0].digest, descriptor.sha256);
        assert_eq!(config.lowers[0].size, descriptor.size);
    }

    #[tokio::test]
    async fn complete_incomplete_config_falls_back_to_hashing_after_restart() {
        let temp = tempfile::tempdir().unwrap();
        let layer_path = temp.path().join("overlaybd.commit");
        let data = b"memory layer bytes after restart".to_vec();
        std::fs::write(&layer_path, &data).unwrap();
        let config_path = temp.path().join("mem_image.json");
        write_marker_config(&config_path, &layer_path, data.len() as u64);

        complete_incomplete_mem_image_config(&config_path)
            .await
            .expect("complete config without a live handle");

        let config = load_image_config(&config_path).expect("load completed config");
        assert_eq!(config.lowers[0].digest, sha256_digest(&data));
        assert_eq!(config.lowers[0].size, data.len() as u64);
    }
}
