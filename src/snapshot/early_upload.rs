//! Memory-layer uploads started while the capture writer is still producing
//! the layer file.
//!
//! The caller decides explicitly whether a capture is only node-local or is
//! followed by a publication ([`SnapshotCaptureMode`]). For a publication, a
//! repository that can stream a growing file starts a provisional upload in
//! `staging-layers/`; the publication claims the handle by layer path, waits
//! for the capture digest, validates and promotes it. A provisional upload no
//! publication ever claims is cancelled and removed by its guard.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tracing::{info, warn};

use crate::digest::{FollowerSignal, PendingDigest};
use crate::overlaybd::OverlaybdCompactOutput;
use crate::repository::{GrowingLayerFile, InFlightLayerUpload, LayerRole, Repository};

/// Caller's explicit decision about whether a snapshot capture is only
/// node-local or is going to be published.
#[derive(Clone)]
pub enum SnapshotCaptureMode {
    /// Node-local capture: nothing is uploaded while the capture runs.
    LocalOnly,
    /// The capture is followed by a publication; a repository able to stream
    /// the growing layer receives bytes while the capture writer confirms
    /// them.
    ForPublication { repository: Arc<dyn Repository> },
}

impl std::fmt::Debug for SnapshotCaptureMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LocalOnly => f.write_str("LocalOnly"),
            Self::ForPublication { .. } => f.write_str("ForPublication"),
        }
    }
}

const EARLY_UPLOAD_CAPTURE_METRIC: &str = "agentenv_snapshot_early_layer_upload_capture_total";
const MEMORY_UPLOAD_PATH_METRIC: &str = "agentenv_snapshot_memory_layer_upload_path_total";

fn record_capture_outcome(outcome: &'static str) {
    metrics::counter!(EARLY_UPLOAD_CAPTURE_METRIC, "outcome" => outcome).increment(1);
}

/// Records which upload path was used for one memory layer. Labels are a
/// bounded set of static strings.
pub(crate) fn record_memory_upload_path(path: &'static str, reason: &'static str) {
    metrics::counter!(
        MEMORY_UPLOAD_PATH_METRIC,
        "path" => path,
        "reason" => reason,
    )
    .increment(1);
}

/// Starts an early upload of the growing memory layer when the caller chose
/// publication and the environment supports it. Any refusal here falls back to
/// the regular upload-after-capture path without failing the capture.
pub(crate) async fn start_memory_layer_upload(
    capture_mode: &SnapshotCaptureMode,
    output_mode: OverlaybdCompactOutput,
    final_layer_path: &Path,
    growing_file_path: &Path,
    signal: Arc<FollowerSignal>,
    digest: PendingDigest,
) -> Option<EarlyUploadGuard> {
    let SnapshotCaptureMode::ForPublication { repository } = capture_mode else {
        record_capture_outcome("local_only");
        return None;
    };
    if !matches!(output_mode, OverlaybdCompactOutput::Raw) {
        record_capture_outcome("capture_output_compressed");
        info!(
            layer = %final_layer_path.display(),
            "memory layer capture output is compressed; uploading after capture"
        );
        return None;
    }
    if repository.publish_policy().compression.enabled {
        record_capture_outcome("publish_compression");
        info!(
            layer = %final_layer_path.display(),
            "publish compression is enabled; uploading memory layer after capture"
        );
        return None;
    }
    let growing = match GrowingLayerFile::open(growing_file_path, signal) {
        Ok(growing) => growing,
        Err(error) => {
            record_capture_outcome("open_error");
            warn!(
                layer = %final_layer_path.display(),
                error = %error,
                "cannot open growing memory layer for early upload; uploading after capture"
            );
            return None;
        }
    };
    match repository
        .start_growing_layer_upload(LayerRole::Memory, final_layer_path, growing, digest)
        .await
    {
        Ok(Some(upload)) => {
            record_capture_outcome("started");
            info!(
                layer = %final_layer_path.display(),
                "started memory layer upload during capture"
            );
            Some(EarlyUploadGuard::register(
                final_layer_path.to_path_buf(),
                upload,
            ))
        }
        Ok(None) => {
            record_capture_outcome("backend_unsupported");
            info!(
                layer = %final_layer_path.display(),
                "repository cannot follow a growing layer; uploading after capture"
            );
            None
        }
        Err(error) => {
            record_capture_outcome("start_error");
            warn!(
                layer = %final_layer_path.display(),
                error = %error,
                "failed to start early memory layer upload; uploading after capture"
            );
            None
        }
    }
}

struct Entry {
    token: u64,
    upload: InFlightLayerUpload,
}

fn registry() -> &'static Mutex<HashMap<PathBuf, Entry>> {
    static REGISTRY: std::sync::OnceLock<Mutex<HashMap<PathBuf, Entry>>> =
        std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn next_token() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::SeqCst)
}

/// Keeps an early upload registered until a publication claims it. Dropping
/// the guard first removes the entry and cancels the upload and its
/// provisional object.
#[derive(Debug)]
pub(crate) struct EarlyUploadGuard {
    layer_path: PathBuf,
    token: u64,
}

impl EarlyUploadGuard {
    pub(crate) fn register(layer_path: PathBuf, upload: InFlightLayerUpload) -> Self {
        let token = next_token();
        registry()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(layer_path.clone(), Entry { token, upload });
        Self { layer_path, token }
    }
}

impl Drop for EarlyUploadGuard {
    fn drop(&mut self) {
        let entry = {
            let mut map = registry().lock().unwrap_or_else(PoisonError::into_inner);
            match map.get(&self.layer_path) {
                Some(entry) if entry.token == self.token => map.remove(&self.layer_path),
                _ => None,
            }
        };
        if let Some(entry) = entry {
            entry.upload.cancel();
        }
    }
}

/// Takes the early upload registered for `layer_path`, if any. Removing the
/// entry marks it claimed, so the capture guard no longer cancels it.
pub(crate) fn take_early_layer_upload(layer_path: &Path) -> Option<InFlightLayerUpload> {
    registry()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(layer_path)
        .map(|entry| entry.upload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cfg::SnapshotImageStoragePolicy;
    use crate::cfg::{OverlaybdCompressionAlgorithm, SnapshotPublishCompressionConfig};
    use crate::digest::{manual_pending_digest, FollowerSignal};
    use crate::repository::backends::oss::fake_gcs::FakeGcs;
    use crate::repository::backends::oss::OssClient;
    use crate::repository::backends::OssRepository;
    use object_store_operator::GcsAuth;

    fn oss_repository(
        fake: &FakeGcs,
        compression: SnapshotPublishCompressionConfig,
    ) -> Arc<dyn Repository> {
        let client = OssClient::new_gcs(
            "snapshots".to_string(),
            fake.endpoint.clone(),
            "p".to_string(),
            GcsAuth::Anonymous,
        );
        Arc::new(OssRepository::new(
            Arc::new(client),
            SnapshotImageStoragePolicy::ObjectStorage,
            &compression,
        ))
    }

    #[tokio::test]
    async fn local_only_capture_never_opens_or_uploads_a_growing_layer() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("overlaybd.commit.tmp");
        let final_path = temp.path().join("overlaybd.commit");
        let signal = Arc::new(FollowerSignal::new());
        let (pending, _control) = manual_pending_digest();
        let guard = start_memory_layer_upload(
            &SnapshotCaptureMode::LocalOnly,
            OverlaybdCompactOutput::Raw,
            &final_path,
            &source,
            signal,
            pending,
        )
        .await;
        assert!(guard.is_none());
        assert!(take_early_layer_upload(&final_path).is_none());
    }

    #[tokio::test]
    async fn compressed_capture_output_and_publish_compression_skip_early_upload() {
        let fake = FakeGcs::start().await;
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("overlaybd.commit.tmp");
        std::fs::write(&source, b"").unwrap();
        let final_path = temp.path().join("overlaybd.commit");
        let signal = Arc::new(FollowerSignal::new());
        let (pending, _control) = manual_pending_digest();
        let raw_repository = oss_repository(&fake, SnapshotPublishCompressionConfig::default());

        let compressed_capture = start_memory_layer_upload(
            &SnapshotCaptureMode::ForPublication {
                repository: Arc::clone(&raw_repository),
            },
            OverlaybdCompactOutput::ZFile {
                algorithm: OverlaybdCompressionAlgorithm::Lz4,
                workers: 1,
            },
            &final_path,
            &source,
            Arc::clone(&signal),
            pending.clone(),
        )
        .await;
        assert!(compressed_capture.is_none());

        let compressed_publish = oss_repository(
            &fake,
            SnapshotPublishCompressionConfig {
                enabled: true,
                algorithm: OverlaybdCompressionAlgorithm::Lz4,
                workers: 1,
            },
        );
        let skipped = start_memory_layer_upload(
            &SnapshotCaptureMode::ForPublication {
                repository: compressed_publish,
            },
            OverlaybdCompactOutput::Raw,
            &final_path,
            &source,
            signal,
            pending,
        )
        .await;
        assert!(skipped.is_none());
        assert!(
            fake.requests().is_empty(),
            "no upload may start for a compressed or non-raw capture: {:?}",
            fake.requests()
        );
        assert!(take_early_layer_upload(&final_path).is_none());
    }

    use std::fs::OpenOptions;
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    use crate::digest::{sha256_digest, FileDigest};
    use crate::repository::{GrowingLayerFile, InFlightLayerUpload};
    use crate::snapshot::store::store_snapshot;
    use crate::snapshot::{SandboxSnapshotManifest, SnapshotPublishMetadata};
    use object_store_operator::gcs_object_key;

    fn raw_oss_repository(fake: &FakeGcs, prefix: &str) -> OssRepository {
        let client = OssClient::new_gcs(
            "snapshots".to_string(),
            fake.endpoint.clone(),
            prefix.to_string(),
            GcsAuth::Anonymous,
        );
        OssRepository::new(
            Arc::new(client),
            SnapshotImageStoragePolicy::ObjectStorage,
            &SnapshotPublishCompressionConfig {
                enabled: false,
                ..Default::default()
            },
        )
    }

    struct SimulatedCapture {
        writer: std::fs::File,
        offset: u64,
        signal: Arc<FollowerSignal>,
    }

    impl SimulatedCapture {
        fn new(source: &Path, signal: Arc<FollowerSignal>) -> Self {
            let writer = OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(source)
                .expect("create growing capture file");
            Self {
                writer,
                offset: 0,
                signal,
            }
        }

        fn append(&mut self, bytes: &[u8]) {
            let start = self.offset;
            self.writer.write_all(bytes).expect("write capture chunk");
            self.writer.flush().expect("flush capture chunk");
            self.signal.reserve_write(start, bytes.len() as u64);
            self.signal.confirm_write(start, bytes.len() as u64);
            self.offset += bytes.len() as u64;
        }

        fn finish(&self, source: &Path, final_path: &Path) {
            self.signal.mark_finished();
            std::fs::rename(source, final_path).expect("rename finished capture file");
        }
    }

    struct StartedUpload {
        upload: InFlightLayerUpload,
        control: crate::digest::ManualPendingDigest,
        signal: Arc<FollowerSignal>,
    }

    async fn start_upload(
        repository: &OssRepository,
        dir: &Path,
    ) -> (StartedUpload, PathBuf, PathBuf) {
        let source = dir.join("overlaybd.commit.tmp");
        let final_path = dir.join("overlaybd.commit");
        let signal = Arc::new(FollowerSignal::new());
        std::fs::write(&source, b"").expect("create empty source");
        let growing = GrowingLayerFile::open(&source, Arc::clone(&signal)).expect("open growing");
        let (pending, control) = manual_pending_digest();
        let upload = repository
            .start_growing_layer_upload_with_parts(
                LayerRole::Memory,
                &final_path,
                growing,
                pending.clone(),
                64 * 1024,
                2,
            )
            .await
            .expect("start growing upload");
        (
            StartedUpload {
                upload,
                control,
                signal,
            },
            source,
            final_path,
        )
    }

    async fn wait_until(timeout: Duration, mut condition: impl FnMut() -> bool, what: &str) {
        let deadline = Instant::now() + timeout;
        loop {
            if condition() {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn pattern(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|index| ((index * 31 + usize::from(seed)) % 251) as u8)
            .collect()
    }

    fn descriptor(data: &[u8]) -> FileDigest {
        FileDigest {
            size: data.len() as u64,
            sha256: sha256_digest(data),
        }
    }

    #[tokio::test]
    async fn dropping_the_capture_guard_without_publication_removes_the_provisional_object() {
        let fake = FakeGcs::start().await;
        let repository = raw_oss_repository(&fake, "p");
        let dir = tempfile::tempdir().unwrap();
        let data = pattern(192 * 1024, 23);
        let (started, source, final_path) = start_upload(&repository, dir.path()).await;
        let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
        capture.append(&data);
        capture.finish(&source, &final_path);
        // The streamed bytes reach staging and wait there for a publication that
        // never arrives.
        wait_until(
            Duration::from_secs(10),
            || {
                fake.object_names()
                    .iter()
                    .any(|name| name.contains("staging-layers/"))
            },
            "provisional staging object",
        )
        .await;
        let guard = EarlyUploadGuard::register(final_path.clone(), started.upload.clone());
        drop(guard);
        wait_until(
            Duration::from_secs(10),
            || {
                fake.object_names()
                    .iter()
                    .all(|name| !name.contains("staging-layers/"))
            },
            "provisional object cleanup",
        )
        .await;
        wait_until(
            Duration::from_secs(5),
            || !started.upload.reader_running(),
            "follower reader thread to stop",
        )
        .await;
        assert!(fake
            .object_names()
            .iter()
            .all(|name| !name.contains("managed-layers/")));
    }

    fn write_store_manifest(
        root: &Path,
        memory_path: &Path,
        memory_descriptor: &FileDigest,
    ) -> SandboxSnapshotManifest {
        let rootfs_path = root.join("rootfs-raw.commit");
        std::fs::write(&rootfs_path, b"rootfs-layer-bytes").expect("write rootfs");
        let rootfs_descriptor =
            crate::digest::FileDigest::describe_blocking(&rootfs_path).expect("describe rootfs");
        let rootfs_config = root.join("rootfs-image.json");
        std::fs::write(
            &rootfs_config,
            serde_json::to_vec(&serde_json::json!({
                "lowers": [{
                    "file": rootfs_path.display().to_string(),
                    "digest": rootfs_descriptor.sha256,
                    "size": rootfs_descriptor.size,
                }]
            }))
            .unwrap(),
        )
        .expect("write rootfs config");
        let memory_config = root.join("mem_image.json");
        std::fs::write(
            &memory_config,
            serde_json::to_vec(&serde_json::json!({
                "lowers": [{
                    "file": memory_path.display().to_string(),
                    "digest": memory_descriptor.sha256,
                    "size": memory_descriptor.size,
                }]
            }))
            .unwrap(),
        )
        .expect("write memory config");
        let vm_state = root.join("vm_state.bin");
        std::fs::write(&vm_state, b"vm-state-bytes").expect("write vm state");
        let mut manifest = SandboxSnapshotManifest::for_test(4096, &[]);
        manifest.rootfs.image_config_path = rootfs_config;
        manifest.memory.image_config_path = memory_config;
        manifest.vm_state.path = vm_state;
        manifest
    }

    #[tokio::test]
    async fn publication_uses_an_upload_started_during_capture_and_stores_the_final_bytes() {
        let fake = FakeGcs::start().await;
        let repository = raw_oss_repository(&fake, "p");
        let root = tempfile::tempdir().unwrap();
        let memory_dir = root.path().join("mem_image");
        std::fs::create_dir_all(&memory_dir).unwrap();
        let memory_path = memory_dir.join("overlaybd.commit");
        let data = pattern(16 * 1024 * 1024, 41);
        let expected = descriptor(&data);
        let manifest = write_store_manifest(root.path(), &memory_path, &expected);

        let dir = tempfile::tempdir().unwrap();
        let (started, source, final_path) = start_upload(&repository, dir.path()).await;
        let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
        let mut offset = 0;
        while offset < data.len() && fake.requests_matching("staging-layers/") == 0 {
            let end = (offset + 1024 * 1024).min(data.len());
            capture.append(&data[offset..end]);
            offset = end;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if offset < data.len() {
            capture.append(&data[offset..]);
        }
        capture.finish(&source, &final_path);
        wait_until(
            Duration::from_secs(10),
            || fake.requests_matching("staging-layers/") > 0,
            "the capture-side upload to reach staging before publication",
        )
        .await;
        // The layer the publication reads lives at the path the capture wrote.
        std::fs::create_dir_all(memory_path.parent().unwrap()).unwrap();
        std::fs::rename(&final_path, &memory_path).expect("move captured layer into place");
        started.control.complete(expected.clone());
        let guard = EarlyUploadGuard::register(memory_path.clone(), started.upload.clone());

        let metadata = SnapshotPublishMetadata::mock();
        let stored = store_snapshot(&repository, &metadata, &manifest)
            .await
            .expect("store snapshot through early upload");
        assert_eq!(stored.memory_layers.len(), 1);
        assert_eq!(stored.memory_layers[0].digest, expected.sha256);
        assert_eq!(stored.layers_uploaded, 2, "rootfs and memory were uploaded");
        let final_key = gcs_object_key(&format!("p/managed-layers/{}", expected.sha256));
        assert_eq!(fake.object(&final_key).expect("memory layer"), data);
        assert!(fake
            .object_names()
            .iter()
            .all(|name| !name.contains("staging-layers/")));
        drop(guard);
    }

    #[tokio::test]
    async fn publication_falls_back_after_broken_order_and_still_commits_the_layer() {
        let fake = FakeGcs::start().await;
        let repository = raw_oss_repository(&fake, "p");
        let root = tempfile::tempdir().unwrap();
        let memory_dir = root.path().join("mem_image");
        std::fs::create_dir_all(&memory_dir).unwrap();
        let memory_path = memory_dir.join("overlaybd.commit");
        let data = pattern(192 * 1024, 43);
        let expected = descriptor(&data);
        let manifest = write_store_manifest(root.path(), &memory_path, &expected);

        let dir = tempfile::tempdir().unwrap();
        let (started, source, final_path) = start_upload(&repository, dir.path()).await;
        let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
        capture.append(&data[..128 * 1024]);
        // The writer keeps producing a valid final file, but its writes are not in
        // order; the early follower reports that and the publication must fall back.
        started.signal.reserve_write(7, 1);
        capture.append(&data[128 * 1024..]);
        capture.finish(&source, &final_path);
        std::fs::rename(&final_path, &memory_path).expect("move captured layer into place");
        started.control.complete(expected.clone());
        let guard = EarlyUploadGuard::register(memory_path.clone(), started.upload.clone());

        let metadata = SnapshotPublishMetadata::mock();
        let stored = store_snapshot(&repository, &metadata, &manifest)
            .await
            .expect("store snapshot with fallback upload");
        assert_eq!(stored.memory_layers.len(), 1);
        assert_eq!(stored.memory_layers[0].digest, expected.sha256);
        let final_key = gcs_object_key(&format!("p/managed-layers/{}", expected.sha256));
        assert_eq!(fake.object(&final_key).expect("memory layer"), data);
        assert!(fake
            .object_names()
            .iter()
            .all(|name| !name.contains("staging-layers/")));
        drop(guard);
    }

    #[tokio::test]
    async fn capture_failure_cancels_the_early_upload_and_stops_the_reader() {
        let fake = FakeGcs::start().await;
        let repository = raw_oss_repository(&fake, "p");
        let dir = tempfile::tempdir().unwrap();
        let data = pattern(16 * 1024 * 1024, 47);
        let (started, source, final_path) = start_upload(&repository, dir.path()).await;
        let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
        let mut offset = 0;
        while offset < data.len() && fake.requests_matching("staging-layers/") == 0 {
            let end = (offset + 1024 * 1024).min(data.len());
            capture.append(&data[offset..end]);
            offset = end;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        wait_until(
            Duration::from_secs(10),
            || fake.requests_matching("staging-layers/") > 0,
            "staging request before capture failure",
        )
        .await;
        let guard = EarlyUploadGuard::register(final_path, started.upload.clone());

        // A failed capture drops its writer, which cancels the shared signal.
        started.signal.cancel();
        wait_until(
            Duration::from_secs(10),
            || !started.upload.reader_running(),
            "reader thread to stop after capture cancellation",
        )
        .await;
        // The failed capture also drops its guard, removing the entry.
        drop(guard);
        wait_until(
            Duration::from_secs(10),
            || {
                fake.object_names().iter().all(|name| {
                    !name.contains("staging-layers/") && !name.contains("managed-layers/")
                })
            },
            "all provisional and final objects absent",
        )
        .await;
    }
}
