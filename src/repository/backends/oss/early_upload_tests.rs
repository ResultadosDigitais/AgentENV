use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use object_store_operator::{gcs_object_key, GcsAuth};

use super::client::OssClient;
use super::fake_gcs::FakeGcs;
use super::repository::OssRepository;
use crate::cfg::{SnapshotImageStoragePolicy, SnapshotPublishCompressionConfig};
use crate::digest::{manual_pending_digest, sha256_digest, FileDigest, FollowerSignal};
use crate::repository::{
    EarlyUploadExpectation, EarlyUploadOutcome, GrowingLayerFile, InFlightLayerUpload,
    LayerDigestExpectation, LayerRole, Repository, RepositoryError,
};

const BUCKET: &str = "snapshots";
const PART_SIZE: usize = 64 * 1024;

fn client(fake: &FakeGcs, prefix: &str) -> OssClient {
    OssClient::new_gcs(
        BUCKET.to_owned(),
        fake.endpoint.clone(),
        prefix.to_owned(),
        GcsAuth::Anonymous,
    )
}

fn repository(fake: &FakeGcs, prefix: &str) -> OssRepository {
    OssRepository::new(
        Arc::new(client(fake, prefix)),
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

    fn write_out_of_order(&mut self, offset: u64, bytes: &[u8]) {
        self.writer
            .seek(SeekFrom::Start(offset))
            .expect("seek capture file");
        self.writer
            .write_all(bytes)
            .expect("write out-of-order chunk");
        self.writer.flush().expect("flush out-of-order chunk");
        self.signal.reserve_write(offset, bytes.len() as u64);
        self.signal.confirm_write(offset, bytes.len() as u64);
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

async fn start_upload(repository: &OssRepository, dir: &Path) -> (StartedUpload, PathBuf, PathBuf) {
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
            PART_SIZE,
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
async fn growing_upload_starts_before_capture_finishes_and_matches_final_file() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let data = pattern(16 * 1024 * 1024, 7);
    let (started, source, final_path) = start_upload(&repository, dir.path()).await;
    let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));

    // The capture is slower than the upload: it confirms chunks with pauses
    // while the uploader consumes them. GCS requires multipart parts of at
    // least 5 MiB, so the first part reaches the store once the confirmed
    // prefix crosses two parts and the capture still has data to write.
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
        "a staging upload request before capture end",
    )
    .await;
    assert!(
        offset < data.len(),
        "the capture must still have bytes left to write"
    );
    assert!(
        !started.signal.snapshot().finished,
        "the capture must still be running when the upload is already in staging"
    );
    assert!(
        fake.object_names()
            .iter()
            .all(|name| !name.contains("managed-layers/")),
        "the final layer must not be promoted before the capture finishes"
    );

    if offset < data.len() {
        capture.append(&data[offset..]);
    }
    capture.finish(&source, &final_path);
    let expected = descriptor(&data);
    started.control.complete(expected.clone());
    let outcome = started
        .upload
        .complete(EarlyUploadExpectation::Known(expected.clone()))
        .await
        .expect("complete early upload");
    match outcome {
        EarlyUploadOutcome::Stored(stored) => {
            assert_eq!(stored.digest, expected);
            assert!(!stored.reused);
        }
        other => panic!("expected stored layer, got {other:?}"),
    }
    let final_key = gcs_object_key(&format!("p/managed-layers/{}", expected.sha256));
    assert_eq!(fake.object(&final_key).expect("final object"), data);
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));
}

#[tokio::test]
async fn upload_slower_than_capture_still_stores_identical_content() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let data = pattern(256 * 1024, 11);
    let (started, source, final_path) = start_upload(&repository, dir.path()).await;
    let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));

    fake.set_upload_delay(Some(Duration::from_millis(40)));
    // Capture finishes immediately, while the slow network still has parts to
    // receive.
    capture.append(&data[..96 * 1024]);
    capture.append(&data[96 * 1024..]);
    capture.finish(&source, &final_path);
    assert!(
        fake.object_names()
            .iter()
            .all(|name| !name.contains("managed-layers/")),
        "the slow upload must still be running after the capture ended"
    );
    let expected = descriptor(&data);
    started.control.complete(expected.clone());
    let outcome = started
        .upload
        .complete(EarlyUploadExpectation::Known(expected.clone()))
        .await
        .expect("complete early upload");
    match outcome {
        EarlyUploadOutcome::Stored(stored) => {
            assert_eq!(stored.digest, expected);
            assert!(!stored.reused);
        }
        other => panic!("expected stored layer, got {other:?}"),
    }
    let final_key = gcs_object_key(&format!("p/managed-layers/{}", expected.sha256));
    assert_eq!(fake.object(&final_key).expect("final object"), data);
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));
}

#[tokio::test]
async fn out_of_order_write_falls_back_and_cleans_the_provisional_object() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let data = pattern(192 * 1024, 13);
    let (started, source, final_path) = start_upload(&repository, dir.path()).await;
    let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
    capture.append(&data[..128 * 1024]);
    capture.write_out_of_order(1024, &[0xAB; 4096]);
    let expected = descriptor(&data);
    started.control.complete(expected.clone());
    let outcome = started
        .upload
        .complete(EarlyUploadExpectation::Known(expected))
        .await
        .expect("broken early upload falls back");
    match outcome {
        EarlyUploadOutcome::Fallback { reason } => {
            assert!(
                reason == "reader_failed" || reason == "reader_cancelled",
                "unexpected fallback reason {reason}"
            );
        }
        other => panic!("expected fallback, got {other:?}"),
    }
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/") && !name.contains("managed-layers/")));
    let _ = final_path;
}

#[tokio::test]
async fn upload_error_falls_back_and_the_regular_upload_path_succeeds() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let data = pattern(160 * 1024, 17);
    fake.set_fail_uploads(true);
    let (started, source, final_path) = start_upload(&repository, dir.path()).await;
    let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
    capture.append(&data);
    capture.finish(&source, &final_path);
    let expected = descriptor(&data);
    started.control.complete(expected.clone());
    let outcome = tokio::time::timeout(
        Duration::from_secs(30),
        started
            .upload
            .complete(EarlyUploadExpectation::Known(expected.clone())),
    )
    .await
    .expect("upload error must settle")
    .expect("upload error falls back");
    match outcome {
        EarlyUploadOutcome::Fallback { reason } => {
            assert_eq!(reason, "upload_error");
        }
        other => panic!("expected fallback, got {other:?}"),
    }
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));

    // The regular post-capture path now stores the layer.
    fake.set_fail_uploads(false);
    let stored = repository
        .put_layer_file(
            LayerRole::Memory,
            &final_path,
            LayerDigestExpectation::Known(expected.clone()),
        )
        .await
        .expect("regular upload after fallback");
    assert_eq!(stored.digest, expected);
    let final_key = gcs_object_key(&format!("p/managed-layers/{}", expected.sha256));
    assert_eq!(fake.object(&final_key).expect("final object"), data);
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));
}

#[tokio::test]
async fn cancelling_during_streaming_stops_the_reader_and_leaves_nothing_readable() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let data = pattern(16 * 1024 * 1024, 19);
    let (started, source, _final_path) = start_upload(&repository, dir.path()).await;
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
        "staging request before cancellation",
    )
    .await;
    assert!(offset < data.len(), "capture must still be streaming");

    started.upload.cancel();
    wait_until(
        Duration::from_secs(5),
        || !started.upload.reader_running(),
        "follower reader thread to stop",
    )
    .await;
    assert!(
        !started.signal.snapshot().cancelled,
        "cancelling the upload must not cancel the capture writer"
    );
    if offset < data.len() {
        capture.append(&data[offset..]);
    }
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/") && !name.contains("managed-layers/")));
}

#[tokio::test]
async fn cancelling_while_publication_waits_for_digest_removes_provisional_and_stops_reader() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let data = pattern(192 * 1024, 29);
    let (started, source, final_path) = start_upload(&repository, dir.path()).await;
    let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
    capture.append(&data);
    capture.finish(&source, &final_path);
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
    let upload = started.upload.clone();
    let completion = tokio::spawn(async move {
        upload
            .complete(EarlyUploadExpectation::Unknown)
            .await
            .expect("cancelled completion falls back")
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!completion.is_finished(), "completion waits for the digest");
    started.upload.cancel();
    started.control.cancel();
    let outcome = tokio::time::timeout(Duration::from_secs(10), completion)
        .await
        .expect("cancelled completion settles")
        .expect("join completion");
    assert!(matches!(outcome, EarlyUploadOutcome::Fallback { .. }));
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

#[tokio::test]
async fn diverging_capture_descriptor_fails_without_promoting_and_cleans_staging() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let data = pattern(192 * 1024, 31);
    let (started, source, final_path) = start_upload(&repository, dir.path()).await;
    let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
    capture.append(&data);
    capture.finish(&source, &final_path);
    let expected = descriptor(&data);
    started.control.complete(expected.clone());
    let error = started
        .upload
        .complete(EarlyUploadExpectation::Known(FileDigest {
            size: expected.size,
            sha256: sha256_digest(b"different"),
        }))
        .await
        .expect_err("diverging descriptor must fail");
    assert!(
        matches!(error, RepositoryError::IntegrityMismatch { .. }),
        "unexpected error: {error:?}"
    );
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/") && !name.contains("managed-layers/")));

    // A size mismatch against the known capture size fails the same way.
    let (started, source, final_path) = start_upload(&repository, dir.path()).await;
    let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
    capture.append(&data);
    capture.finish(&source, &final_path);
    started.control.complete(expected.clone());
    let error = started
        .upload
        .complete(EarlyUploadExpectation::Size(expected.size + 1))
        .await
        .expect_err("size mismatch must fail");
    assert!(
        matches!(error, RepositoryError::Backend { .. }),
        "unexpected error: {error:?}"
    );
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/") && !name.contains("managed-layers/")));
}

#[tokio::test]
async fn existing_managed_layer_reuses_and_discards_the_provisional_object() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let data = pattern(192 * 1024, 37);
    let expected = descriptor(&data);
    let final_key = gcs_object_key(&format!("p/managed-layers/{}", expected.sha256));
    client(&fake, "p")
        .put_bytes(
            &format!("managed-layers/{}", expected.sha256),
            data.clone(),
            super::client::OssUploadArtifact::MemoryLayer,
        )
        .await
        .expect("seed existing layer");
    let (started, source, final_path) = start_upload(&repository, dir.path()).await;
    let mut capture = SimulatedCapture::new(&source, Arc::clone(&started.signal));
    capture.append(&data);
    capture.finish(&source, &final_path);
    started.control.complete(expected.clone());
    let outcome = started
        .upload
        .complete(EarlyUploadExpectation::Known(expected.clone()))
        .await
        .expect("reuse existing layer");
    match outcome {
        EarlyUploadOutcome::Stored(stored) => {
            assert_eq!(stored.digest, expected);
            assert!(stored.reused);
        }
        other => panic!("expected reused layer, got {other:?}"),
    }
    assert_eq!(fake.object(&final_key).expect("final object"), data);
    assert_eq!(
        fake.requests_matching("copyTo"),
        0,
        "an existing managed layer must not be copied again"
    );
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));
}
