//! Layer uploads started during a snapshot capture that will be published.
//!
//! The caller decides explicitly whether a capture is only node-local or is
//! followed by a publication ([`SnapshotCaptureMode`]). For a publication, a
//! repository that can stream a layer starts a provisional upload in
//! `staging-layers/` while the capture is still running: the memory layer
//! follows its growing capture file, and each sealed disk layer streams its
//! finished file once, computing the descriptor during the upload. The
//! publication claims the handle by layer path, validates size and digest and
//! promotes it. A provisional upload no publication ever claims is cancelled
//! and removed by its guard.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tracing::{debug, info, warn};

use crate::cfg::SnapshotImageStoragePolicy;
use crate::digest::{FollowerSignal, PendingDigest};
use crate::overlaybd::OverlaybdCompactOutput;
use crate::repository::{GrowingLayerFile, InFlightLayerUpload, LayerRole, Repository};
use crate::snapshot::published_layers::PublishedLayers;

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
const DISK_UPLOAD_PATH_METRIC: &str = "agentenv_snapshot_disk_layer_upload_path_total";

fn role_label(role: LayerRole) -> &'static str {
    match role {
        LayerRole::Rootfs => "rootfs",
        LayerRole::AttachedDrive => "attached_drive",
        LayerRole::Memory => "memory",
    }
}

fn record_capture_outcome(role: LayerRole, outcome: &'static str) {
    metrics::counter!(
        EARLY_UPLOAD_CAPTURE_METRIC,
        "role" => role_label(role),
        "outcome" => outcome,
    )
    .increment(1);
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

/// Records which upload path was used for one disk (rootfs or attached drive)
/// layer. Labels are a bounded set of static strings.
pub(crate) fn record_disk_upload_path(role: LayerRole, path: &'static str, reason: &'static str) {
    metrics::counter!(
        DISK_UPLOAD_PATH_METRIC,
        "role" => role_label(role),
        "path" => path,
        "reason" => reason,
    )
    .increment(1);
}

fn capture_repository(
    role: LayerRole,
    capture_mode: &SnapshotCaptureMode,
) -> Option<&Arc<dyn Repository>> {
    match capture_mode {
        SnapshotCaptureMode::LocalOnly => {
            record_capture_outcome(role, "local_only");
            None
        }
        SnapshotCaptureMode::ForPublication { repository } => Some(repository),
    }
}

/// Starts an early upload of a growing layer when the caller chose
/// publication and the environment supports it. Any refusal here falls back to
/// the regular upload-after-capture path without failing the capture.
pub(crate) async fn start_layer_upload(
    role: LayerRole,
    capture_mode: &SnapshotCaptureMode,
    output_mode: OverlaybdCompactOutput,
    final_layer_path: &Path,
    growing_file_path: &Path,
    signal: Arc<FollowerSignal>,
    digest: PendingDigest,
) -> Option<EarlyUploadGuard> {
    let repository = capture_repository(role, capture_mode)?;
    if !matches!(output_mode, OverlaybdCompactOutput::Raw) {
        record_capture_outcome(role, "capture_output_compressed");
        info!(
            role = role_label(role),
            layer = %final_layer_path.display(),
            "layer capture output is compressed; uploading after capture"
        );
        return None;
    }
    if repository.publish_policy().compression.enabled {
        record_capture_outcome(role, "publish_compression");
        info!(
            role = role_label(role),
            layer = %final_layer_path.display(),
            "publish compression is enabled; uploading layer after capture"
        );
        return None;
    }
    if has_early_layer_upload(final_layer_path) {
        record_capture_outcome(role, "already_started");
        return None;
    }
    let growing = match GrowingLayerFile::open(growing_file_path, signal) {
        Ok(growing) => growing,
        Err(error) => {
            record_capture_outcome(role, "open_error");
            warn!(
                role = role_label(role),
                layer = %final_layer_path.display(),
                error = %error,
                "cannot open growing layer for early upload; uploading after capture"
            );
            return None;
        }
    };
    match repository
        .start_growing_layer_upload(role, final_layer_path, growing, digest)
        .await
    {
        Ok(Some(upload)) => {
            record_capture_outcome(role, "started");
            info!(
                role = role_label(role),
                layer = %final_layer_path.display(),
                "started layer upload during capture"
            );
            Some(EarlyUploadGuard::register(
                role,
                final_layer_path.to_path_buf(),
                upload,
            ))
        }
        Ok(None) => {
            record_capture_outcome(role, "backend_unsupported");
            info!(
                role = role_label(role),
                layer = %final_layer_path.display(),
                "repository cannot follow a growing layer; uploading after capture"
            );
            None
        }
        Err(error) => {
            record_capture_outcome(role, "start_error");
            warn!(
                role = role_label(role),
                layer = %final_layer_path.display(),
                error = %error,
                "failed to start early layer upload; uploading after capture"
            );
            None
        }
    }
}

/// Starts an early upload of the growing memory layer when the caller chose
/// publication and the environment supports it.
pub(crate) async fn start_memory_layer_upload(
    capture_mode: &SnapshotCaptureMode,
    output_mode: OverlaybdCompactOutput,
    final_layer_path: &Path,
    growing_file_path: &Path,
    signal: Arc<FollowerSignal>,
    digest: PendingDigest,
) -> Option<EarlyUploadGuard> {
    start_layer_upload(
        LayerRole::Memory,
        capture_mode,
        output_mode,
        final_layer_path,
        growing_file_path,
        signal,
        digest,
    )
    .await
}

/// Starts an early upload of a sealed disk layer (rootfs or attached drive) as
/// soon as the file is sealed. The upload computes size and digest from the
/// same bytes it streams, so the layer is read once.
pub(crate) async fn start_disk_layer_upload(
    role: LayerRole,
    capture_mode: &SnapshotCaptureMode,
    final_layer_path: &Path,
) -> Option<EarlyUploadGuard> {
    let repository = capture_repository(role, capture_mode)?;
    let policy = repository.publish_policy();
    if policy.compression.enabled {
        record_capture_outcome(role, "publish_compression");
        info!(
            role = role_label(role),
            layer = %final_layer_path.display(),
            "publish compression is enabled; uploading disk layer after capture"
        );
        return None;
    }
    if matches!(
        policy.image_storage,
        SnapshotImageStoragePolicy::SourceRegistry
    ) {
        record_capture_outcome(role, "source_registry");
        info!(
            role = role_label(role),
            layer = %final_layer_path.display(),
            "source-registry disk publication uses the upload-after-capture path"
        );
        return None;
    }
    // The next pause adopts a sealed layer by hard link. The publication still
    // probes the repository for it and uploads it again if it was collected.
    if PublishedLayers::shared().holds_raw(final_layer_path) {
        record_capture_outcome(role, "already_published");
        return None;
    }
    if has_early_layer_upload(final_layer_path) {
        record_capture_outcome(role, "already_started");
        return None;
    }
    match repository
        .start_sealed_layer_upload(role, final_layer_path)
        .await
    {
        Ok(Some(upload)) => {
            record_capture_outcome(role, "started");
            info!(
                role = role_label(role),
                layer = %final_layer_path.display(),
                "started disk layer upload after sealing"
            );
            Some(EarlyUploadGuard::register(
                role,
                final_layer_path.to_path_buf(),
                upload,
            ))
        }
        Ok(None) => {
            record_capture_outcome(role, "backend_unsupported");
            info!(
                role = role_label(role),
                layer = %final_layer_path.display(),
                "repository cannot stream a sealed layer; uploading after capture"
            );
            None
        }
        Err(error) => {
            record_capture_outcome(role, "start_error");
            warn!(
                role = role_label(role),
                layer = %final_layer_path.display(),
                error = %error,
                "failed to start early disk layer upload; uploading after capture"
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

/// Whether an early upload is already registered for `layer_path`.
pub(crate) fn has_early_layer_upload(layer_path: &Path) -> bool {
    registry()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains_key(layer_path)
}

/// Keeps an early upload registered until a publication claims it. Dropping
/// the guard first removes the entry and cancels the upload and its
/// provisional object.
#[derive(Debug)]
pub(crate) struct EarlyUploadGuard {
    role: LayerRole,
    layer_path: PathBuf,
    token: u64,
}

impl EarlyUploadGuard {
    pub(crate) fn register(
        role: LayerRole,
        layer_path: PathBuf,
        upload: InFlightLayerUpload,
    ) -> Self {
        let token = next_token();
        let previous = registry()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(layer_path.clone(), Entry { token, upload });
        if let Some(previous) = previous {
            warn!(
                role = role_label(role),
                layer = %layer_path.display(),
                "replacing an early layer upload already registered for this path"
            );
            previous.upload.cancel();
        }
        Self {
            role,
            layer_path,
            token,
        }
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
            debug!(
                role = role_label(self.role),
                layer = %self.layer_path.display(),
                "cancelling early layer upload whose capture was not published"
            );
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
        let guard = EarlyUploadGuard::register(
            LayerRole::Memory,
            final_path.clone(),
            started.upload.clone(),
        );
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

    fn write_store_manifest_with_rootfs(
        root: &Path,
        memory_path: &Path,
        memory_descriptor: &FileDigest,
        rootfs_data: &[u8],
    ) -> SandboxSnapshotManifest {
        let rootfs_path = root.join("rootfs-raw.commit");
        std::fs::write(&rootfs_path, rootfs_data).expect("write rootfs");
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

    fn write_store_manifest(
        root: &Path,
        memory_path: &Path,
        memory_descriptor: &FileDigest,
    ) -> SandboxSnapshotManifest {
        write_store_manifest_with_rootfs(
            root,
            memory_path,
            memory_descriptor,
            b"rootfs-layer-bytes",
        )
    }

    fn compressed_oss_repository(fake: &FakeGcs, prefix: &str) -> OssRepository {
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
                enabled: true,
                algorithm: OverlaybdCompressionAlgorithm::Lz4,
                workers: 1,
            },
        )
    }

    fn source_registry_oss_repository(fake: &FakeGcs, prefix: &str) -> OssRepository {
        let client = OssClient::new_gcs(
            "snapshots".to_string(),
            fake.endpoint.clone(),
            prefix.to_string(),
            GcsAuth::Anonymous,
        );
        OssRepository::new(
            Arc::new(client),
            SnapshotImageStoragePolicy::SourceRegistry,
            &SnapshotPublishCompressionConfig {
                enabled: false,
                ..Default::default()
            },
        )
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
        let guard = EarlyUploadGuard::register(
            LayerRole::Memory,
            memory_path.clone(),
            started.upload.clone(),
        );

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
        let guard = EarlyUploadGuard::register(
            LayerRole::Memory,
            memory_path.clone(),
            started.upload.clone(),
        );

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
        let guard =
            EarlyUploadGuard::register(LayerRole::Memory, final_path, started.upload.clone());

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

    async fn write_dense_layer(path: &Path, byte: u8) {
        use overlaybd::backend::local::LocalFile;
        use overlaybd::index_file::{CommitArgs, LSMTFile};
        use overlaybd::virtual_file::VirtualFile;

        let data =
            Arc::new(LocalFile::new(path.with_extension("data")).expect("create layer data"));
        let index =
            Arc::new(LocalFile::new(path.with_extension("index")).expect("create layer index"));
        let layer = LSMTFile::create(data, Some(index), 2 * 4096, false)
            .await
            .expect("create dense layer");
        layer.write_at(0, &[byte; 4096]).await.expect("write layer");
        let output: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::new(path).expect("create layer output"));
        layer
            .commit_with_args(CommitArgs::new(output))
            .await
            .expect("commit dense layer");
    }

    async fn write_sparse_layer(path: &Path, byte: u8) {
        use overlaybd::backend::local::LocalFile;
        use overlaybd::index_file::LSMTFile;
        use overlaybd::virtual_file::VirtualFile;

        let data: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::new(path).expect("create sparse layer"));
        let layer = LSMTFile::create(data, None, 2 * 4096, true)
            .await
            .expect("create sparse layer");
        layer.write_at(0, &[byte; 4096]).await.expect("write layer");
        layer.close_seal().await.expect("seal sparse layer");
    }

    async fn wait_for_staging_object(fake: &FakeGcs) {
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
    }

    #[tokio::test]
    async fn local_only_capture_never_starts_a_disk_upload() {
        let dir = tempfile::tempdir().unwrap();
        let layer = dir.path().join("snapshot.commit");
        std::fs::write(&layer, b"sealed-disk-layer").unwrap();
        let guard =
            start_disk_layer_upload(LayerRole::Rootfs, &SnapshotCaptureMode::LocalOnly, &layer)
                .await;
        assert!(guard.is_none());
        assert!(take_early_layer_upload(&layer).is_none());
    }

    #[tokio::test]
    async fn compressed_or_source_registry_capture_skips_the_early_disk_upload() {
        let fake = FakeGcs::start().await;
        let dir = tempfile::tempdir().unwrap();
        let layer = dir.path().join("snapshot.commit");
        std::fs::write(&layer, b"sealed-disk-layer").unwrap();

        let compressed: Arc<dyn Repository> = Arc::new(compressed_oss_repository(&fake, "p"));
        let capture_mode = SnapshotCaptureMode::ForPublication {
            repository: compressed,
        };
        let compressed_guard =
            start_disk_layer_upload(LayerRole::Rootfs, &capture_mode, &layer).await;
        assert!(compressed_guard.is_none());

        let source_registry: Arc<dyn Repository> =
            Arc::new(source_registry_oss_repository(&fake, "p"));
        let source_registry_mode = SnapshotCaptureMode::ForPublication {
            repository: source_registry,
        };
        let source_registry_guard =
            start_disk_layer_upload(LayerRole::Rootfs, &source_registry_mode, &layer).await;
        assert!(source_registry_guard.is_none());
        assert!(
            fake.requests().is_empty(),
            "no upload may start for a compressed or source-registry capture: {:?}",
            fake.requests()
        );
        assert!(take_early_layer_upload(&layer).is_none());
    }

    #[tokio::test]
    async fn disk_upload_starts_while_memory_capture_runs_and_publishes_exact_bytes() {
        let fake = FakeGcs::start().await;
        let repository = raw_oss_repository(&fake, "p");
        let root = tempfile::tempdir().unwrap();
        let memory_dir = root.path().join("mem_image");
        std::fs::create_dir_all(&memory_dir).unwrap();
        let memory_path = memory_dir.join("overlaybd.commit");
        let rootfs_data = pattern(2 * 1024 * 1024, 43);
        let memory_data = pattern(4 * 1024 * 1024, 41);
        let expected_rootfs = descriptor(&rootfs_data);
        let expected_memory = descriptor(&memory_data);
        let manifest = write_store_manifest_with_rootfs(
            root.path(),
            &memory_path,
            &expected_memory,
            &rootfs_data,
        );
        let rootfs_path = root.path().join("rootfs-raw.commit");
        crate::digest::reset_hash_computations_for(&rootfs_path);

        // A memory capture that is still writing its growing layer.
        let (pending, control) = manual_pending_digest();
        let signal = Arc::new(FollowerSignal::new());
        let memory_source = memory_dir.join("overlaybd.commit.tmp");
        std::fs::write(&memory_source, b"").unwrap();
        let mut capture = SimulatedCapture::new(&memory_source, Arc::clone(&signal));
        let prefix = 1024 * 1024;
        capture.append(&memory_data[..prefix]);

        let capture_mode = SnapshotCaptureMode::ForPublication {
            repository: Arc::new(raw_oss_repository(&fake, "p")),
        };
        let disk_guard = start_disk_layer_upload(LayerRole::Rootfs, &capture_mode, &rootfs_path)
            .await
            .expect("disk early upload starts for publication");
        wait_for_staging_object(&fake).await;
        assert!(
            !signal.snapshot().finished,
            "the disk upload must start before the memory capture finishes"
        );

        let memory_guard = start_memory_layer_upload(
            &capture_mode,
            OverlaybdCompactOutput::Raw,
            &memory_path,
            &memory_source,
            Arc::clone(&signal),
            pending.clone(),
        )
        .await
        .expect("memory early upload starts during capture");
        capture.append(&memory_data[prefix..]);
        capture.finish(&memory_source, &memory_path);
        control.complete(expected_memory.clone());

        let metadata = SnapshotPublishMetadata::mock();
        let stored = store_snapshot(&repository, &metadata, &manifest)
            .await
            .expect("store snapshot with both early uploads");

        let crate::snapshot::OverlaybdLayerRef::Managed(rootfs_layer) = &stored.rootfs_layers[0]
        else {
            panic!("expected managed rootfs layer");
        };
        assert_eq!(rootfs_layer.digest, expected_rootfs.sha256);
        assert_eq!(rootfs_layer.size, expected_rootfs.size);
        let rootfs_key = gcs_object_key(&format!("p/managed-layers/{}", expected_rootfs.sha256));
        assert_eq!(
            fake.object(&rootfs_key).expect("published rootfs layer"),
            rootfs_data,
            "published bytes must match the sealed rootfs file"
        );
        assert_eq!(stored.memory_layers.len(), 1);
        assert_eq!(stored.memory_layers[0].digest, expected_memory.sha256);
        let memory_key = gcs_object_key(&format!("p/managed-layers/{}", expected_memory.sha256));
        assert_eq!(
            fake.object(&memory_key).expect("published memory layer"),
            memory_data
        );
        assert_eq!(
            crate::digest::hash_computations_for(&rootfs_path),
            1,
            "the sealed disk digest is computed once during the upload"
        );
        assert!(fake
            .object_names()
            .iter()
            .all(|name| !name.contains("staging-layers/")));
        drop(disk_guard);
        drop(memory_guard);
    }

    #[tokio::test]
    async fn dropping_the_disk_guard_after_sealing_cancels_the_upload_and_removes_the_provisional_object(
    ) {
        let fake = FakeGcs::start().await;
        let dir = tempfile::tempdir().unwrap();
        let layer = dir.path().join("snapshot.commit");
        std::fs::write(&layer, pattern(1024 * 1024, 47)).unwrap();
        let capture_mode = SnapshotCaptureMode::ForPublication {
            repository: Arc::new(raw_oss_repository(&fake, "p")),
        };
        let guard = start_disk_layer_upload(LayerRole::Rootfs, &capture_mode, &layer)
            .await
            .expect("disk early upload starts");
        wait_for_staging_object(&fake).await;
        assert!(
            fake.object_names()
                .iter()
                .all(|name| !name.contains("managed-layers/")),
            "an unclaimed early upload must stay provisional"
        );

        // A memory capture failure after the disk was sealed drops this guard.
        drop(guard);
        wait_until(
            Duration::from_secs(10),
            || {
                fake.object_names().iter().all(|name| {
                    !name.contains("staging-layers/") && !name.contains("managed-layers/")
                })
            },
            "provisional disk upload cleanup",
        )
        .await;
    }

    #[tokio::test]
    async fn dense_export_cancels_the_early_disk_upload_and_stores_the_dense_layer() {
        let fake = FakeGcs::start().await;
        let repository = raw_oss_repository(&fake, "p");
        let root = tempfile::tempdir().unwrap();
        let memory_path = root.path().join("mem_image").join("overlaybd.commit");
        std::fs::create_dir_all(memory_path.parent().unwrap()).unwrap();
        let memory_data = pattern(192 * 1024, 51);
        let expected_memory = descriptor(&memory_data);
        std::fs::write(&memory_path, &memory_data).unwrap();
        let manifest = write_store_manifest_with_rootfs(
            root.path(),
            &memory_path,
            &expected_memory,
            b"placeholder-rootfs",
        );
        let sparse_path = root.path().join("snapshot.commit");
        write_sparse_layer(&sparse_path, 0xAB).await;
        assert!(overlaybd::dense_export::should_dense_export_layer(
            &sparse_path
        ));
        std::fs::write(
            &manifest.rootfs.image_config_path,
            format!(r#"{{"lowers":[{{"file":"{}"}}]}}"#, sparse_path.display()),
        )
        .unwrap();
        let raw_descriptor = FileDigest::describe_blocking(&sparse_path).unwrap();

        let capture_mode = SnapshotCaptureMode::ForPublication {
            repository: Arc::new(raw_oss_repository(&fake, "p")),
        };
        let guard = start_disk_layer_upload(LayerRole::Rootfs, &capture_mode, &sparse_path)
            .await
            .expect("disk early upload starts");
        wait_for_staging_object(&fake).await;

        let metadata = SnapshotPublishMetadata::mock();
        let stored = store_snapshot(&repository, &metadata, &manifest)
            .await
            .expect("store snapshot through dense export");
        let crate::snapshot::OverlaybdLayerRef::Managed(layer) = &stored.rootfs_layers[0] else {
            panic!("expected managed rootfs layer");
        };
        assert_ne!(
            layer.digest, raw_descriptor.sha256,
            "dense export must publish the rewritten layer, not the sparse file"
        );
        let final_key = gcs_object_key(&format!("p/managed-layers/{}", layer.digest));
        assert!(fake.object(&final_key).is_some());
        wait_until(
            Duration::from_secs(10),
            || {
                fake.object_names()
                    .iter()
                    .all(|name| !name.contains("staging-layers/"))
            },
            "provisional disk upload cleanup after dense export",
        )
        .await;
        drop(guard);
    }

    #[tokio::test]
    async fn publish_compression_cancels_the_early_disk_upload_and_stores_the_compressed_layer() {
        let fake = FakeGcs::start().await;
        let root = tempfile::tempdir().unwrap();
        let memory_path = root.path().join("mem_image").join("overlaybd.commit");
        std::fs::create_dir_all(memory_path.parent().unwrap()).unwrap();
        write_dense_layer(&memory_path, 0x44).await;
        let expected_memory = FileDigest::describe_blocking(&memory_path).unwrap();
        let manifest = write_store_manifest_with_rootfs(
            root.path(),
            &memory_path,
            &expected_memory,
            b"placeholder-rootfs",
        );
        let rootfs_path = root.path().join("rootfs-raw.commit");
        write_dense_layer(&rootfs_path, 0x33).await;
        let raw_descriptor = FileDigest::describe_blocking(&rootfs_path).unwrap();
        std::fs::write(
            &manifest.rootfs.image_config_path,
            serde_json::to_vec(&serde_json::json!({
                "lowers": [{
                    "file": rootfs_path.display().to_string(),
                    "digest": raw_descriptor.sha256,
                    "size": raw_descriptor.size,
                }]
            }))
            .unwrap(),
        )
        .unwrap();

        let capture_mode = SnapshotCaptureMode::ForPublication {
            repository: Arc::new(raw_oss_repository(&fake, "p")),
        };
        let guard = start_disk_layer_upload(LayerRole::Rootfs, &capture_mode, &rootfs_path)
            .await
            .expect("disk early upload starts");
        wait_for_staging_object(&fake).await;

        let compressed = compressed_oss_repository(&fake, "p");
        let metadata = SnapshotPublishMetadata::mock();
        let stored = store_snapshot(&compressed, &metadata, &manifest)
            .await
            .expect("store snapshot with publish compression");
        let crate::snapshot::OverlaybdLayerRef::Managed(layer) = &stored.rootfs_layers[0] else {
            panic!("expected managed rootfs layer");
        };
        assert_ne!(
            layer.digest, raw_descriptor.sha256,
            "publish compression stores the recontainerized bytes"
        );
        let final_key = gcs_object_key(&format!("p/managed-layers/{}", layer.digest));
        assert!(fake.object(&final_key).is_some());
        wait_until(
            Duration::from_secs(10),
            || {
                fake.object_names()
                    .iter()
                    .all(|name| !name.contains("staging-layers/"))
            },
            "provisional disk upload cleanup after publish compression",
        )
        .await;
        drop(guard);
    }

    #[tokio::test]
    async fn descriptorless_disk_layer_uses_the_early_upload_and_hashes_once() {
        let fake = FakeGcs::start().await;
        let repository = raw_oss_repository(&fake, "p");
        let root = tempfile::tempdir().unwrap();
        let memory_path = root.path().join("mem_image").join("overlaybd.commit");
        std::fs::create_dir_all(memory_path.parent().unwrap()).unwrap();
        let memory_data = pattern(192 * 1024, 59);
        let expected_memory = descriptor(&memory_data);
        std::fs::write(&memory_path, &memory_data).unwrap();
        let manifest = write_store_manifest_with_rootfs(
            root.path(),
            &memory_path,
            &expected_memory,
            b"placeholder-rootfs",
        );
        let rootfs_path = root.path().join("snapshot.commit");
        write_dense_layer(&rootfs_path, 0x55).await;
        assert!(!overlaybd::dense_export::should_dense_export_layer(
            &rootfs_path
        ));
        std::fs::write(
            &manifest.rootfs.image_config_path,
            format!(r#"{{"lowers":[{{"file":"{}"}}]}}"#, rootfs_path.display()),
        )
        .unwrap();
        let rootfs_bytes = std::fs::read(&rootfs_path).unwrap();
        let expected_rootfs = FileDigest::describe_blocking(&rootfs_path).unwrap();
        crate::digest::reset_hash_computations_for(&rootfs_path);

        let capture_mode = SnapshotCaptureMode::ForPublication {
            repository: Arc::new(raw_oss_repository(&fake, "p")),
        };
        let guard = start_disk_layer_upload(LayerRole::Rootfs, &capture_mode, &rootfs_path)
            .await
            .expect("disk early upload starts");
        wait_for_staging_object(&fake).await;

        let metadata = SnapshotPublishMetadata::mock();
        let stored = store_snapshot(&repository, &metadata, &manifest)
            .await
            .expect("store descriptorless rootfs through early upload");
        let crate::snapshot::OverlaybdLayerRef::Managed(layer) = &stored.rootfs_layers[0] else {
            panic!("expected managed rootfs layer");
        };
        assert_eq!(layer.digest, expected_rootfs.sha256);
        assert_eq!(layer.size, expected_rootfs.size);
        let final_key = gcs_object_key(&format!("p/managed-layers/{}", layer.digest));
        assert_eq!(
            fake.object(&final_key).expect("published rootfs layer"),
            rootfs_bytes
        );
        assert_eq!(
            crate::digest::hash_computations_for(&rootfs_path),
            1,
            "the upload computes the descriptor once from the streamed bytes"
        );
        assert!(fake
            .object_names()
            .iter()
            .all(|name| !name.contains("staging-layers/")));
        drop(guard);
    }

    /// Sending an adopted layer again just to learn that it was stored took 10
    /// to 18 s for each 5 GB, on every pause.
    #[tokio::test]
    async fn an_adopted_disk_layer_already_published_is_neither_read_nor_sent_again() {
        let fake = FakeGcs::start().await;
        let repository = raw_oss_repository(&fake, "p");
        let root = tempfile::tempdir().unwrap();
        let memory_path = root.path().join("mem_image").join("overlaybd.commit");
        std::fs::create_dir_all(memory_path.parent().unwrap()).unwrap();
        let memory_data = pattern(192 * 1024, 61);
        let expected_memory = descriptor(&memory_data);
        std::fs::write(&memory_path, &memory_data).unwrap();
        let manifest = write_store_manifest_with_rootfs(
            root.path(),
            &memory_path,
            &expected_memory,
            b"placeholder-rootfs",
        );
        // Only this file name marks a delta sealed by the runtime.
        let captured = root.path().join("captured").join("snapshot.commit");
        std::fs::create_dir_all(captured.parent().unwrap()).unwrap();
        write_dense_layer(&captured, 0x66).await;
        let write_config = |layer: &Path| {
            std::fs::write(
                &manifest.rootfs.image_config_path,
                format!(r#"{{"lowers":[{{"file":"{}"}}]}}"#, layer.display()),
            )
            .unwrap();
        };
        let capture_mode = SnapshotCaptureMode::ForPublication {
            repository: Arc::new(raw_oss_repository(&fake, "p")),
        };
        write_config(&captured);
        let guard = start_disk_layer_upload(LayerRole::Rootfs, &capture_mode, &captured)
            .await
            .expect("the first capture uploads early");
        let first = store_snapshot(&repository, &SnapshotPublishMetadata::mock(), &manifest)
            .await
            .expect("first publication");
        drop(guard);

        let adopted = root.path().join("adopted").join("snapshot.commit");
        std::fs::create_dir_all(adopted.parent().unwrap()).unwrap();
        std::fs::hard_link(&captured, &adopted).unwrap();
        std::fs::remove_file(&captured).unwrap();
        write_config(&adopted);
        crate::digest::reset_hash_computations_for(&adopted);
        assert!(
            start_disk_layer_upload(LayerRole::Rootfs, &capture_mode, &adopted)
                .await
                .is_none(),
            "a layer already published starts no early upload"
        );
        let second = store_snapshot(&repository, &SnapshotPublishMetadata::mock(), &manifest)
            .await
            .expect("second publication");

        assert_eq!(second.rootfs_layers, first.rootfs_layers);
        assert_eq!(second.layers_uploaded, 0);
        assert_eq!(crate::digest::hash_computations_for(&adopted), 0);
    }
}
