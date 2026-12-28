//! `store_snapshot` against a POSIX repository, which links local files in
//! place where it can.

use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::Arc;

use overlaybd::backend::local::LocalFile;
use overlaybd::index_file::{CommitArgs, LSMTFile};
use overlaybd::virtual_file::VirtualFile;
use overlaybd::zfile::{is_zfile, CompressArgs, CompressOptions, ZFileCompactWriter};
use tempfile::TempDir;

use crate::cfg::OverlaybdCompressionAlgorithm;
use crate::digest::FileDigest;
use crate::overlaybd::OverlaybdCompactOutput;
use crate::repository::backends::PosixFsRepository;
use crate::repository::{BlobKey, LayerDigestExpectation, LayerRole};
use crate::snapshot::mock::write_mock_built_artifacts;
use crate::snapshot::store::{store_snapshot, LayerStore};
use crate::snapshot::{
    CommittedAttachedDrive, SnapshotId, SnapshotPublishMetadata, SNAPSHOT_ARTIFACT_LAYOUT,
};

fn test_repository(root: &std::path::Path) -> PosixFsRepository {
    PosixFsRepository::new(root.to_path_buf())
}

fn metadata(id: &SnapshotId) -> SnapshotPublishMetadata {
    SnapshotPublishMetadata {
        id: id.clone(),
        ..SnapshotPublishMetadata::mock()
    }
}

/// Where a POSIX repository stores a layer, relative to its root.
fn layer_file(digest: &str) -> PathBuf {
    PathBuf::from(
        BlobKey::Layer {
            digest: digest.to_owned(),
            role: LayerRole::Rootfs,
        }
        .posix_path(),
    )
}

fn assert_same_inode(left: &std::path::Path, right: &std::path::Path) {
    let left_metadata = fs::metadata(left).expect("left metadata");
    let right_metadata = fs::metadata(right).expect("right metadata");
    assert_eq!(left_metadata.dev(), right_metadata.dev());
    assert_eq!(left_metadata.ino(), right_metadata.ino());
}

#[tokio::test]
async fn attached_drive_rootfs_layers_are_derived_from_resolved_lower_paths() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let snapshot_id = SnapshotId::generate();
    let local_dir = tempdir.path().join("local");
    let (_, _, mut manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");

    // Create drive directory structure: local_dir/drives/data/
    let drive_dir = local_dir.join("drives").join("data");
    fs::create_dir_all(&drive_dir).expect("create drive dir");

    // Create layers dir through the layout API used by drive image configs.
    let layers_dir = local_dir.join(SNAPSHOT_ARTIFACT_LAYOUT.drive_layers_dir);
    fs::create_dir_all(&layers_dir).expect("create layers dir");
    let drive_layer = layers_dir.join("drive.commit");
    fs::write(&drive_layer, b"drive-layer").expect("drive lower");
    let drive_descriptor =
        FileDigest::describe_blocking(&drive_layer).expect("describe drive lower");

    // Write drive image.json with relative path to layers
    fs::write(
        drive_dir.join(SNAPSHOT_ARTIFACT_LAYOUT.overlaybd_image_config_file),
        format!(
            r#"{{
  "repoBlobUrl": "",
  "lowers": [{{ "file": "../layers/drive.commit", "digest": "{}", "size": {} }}],
  "upper": {{}},
  "resultFile": ""
}}"#,
            drive_descriptor.sha256, drive_descriptor.size
        ),
    )
    .expect("write drive image config");

    manifest = manifest
        .with_extra_drives(&[crate::types::ExtraDrive::Overlaybd {
            drive_id: "data".to_string(),
            image_config_path: local_dir
                .join(SNAPSHOT_ARTIFACT_LAYOUT.drives_dir)
                .join("data")
                .join(SNAPSHOT_ARTIFACT_LAYOUT.overlaybd_image_config_file),
            read_only: true,
            mount_path: crate::types::ExtraDrive::default_mount_path("data"),
            virtual_size: Some(4096),
            sub_path: None,
            snapshot_output_dir: None,
            volume: false,
        }])
        .expect("attached drive manifest should include virtual size");

    let built = store_snapshot(&repository, &metadata(&snapshot_id), &manifest)
        .await
        .expect("import built artifacts");

    let path = match &built.attached_drives[0] {
        CommittedAttachedDrive::Overlaybd { layers, .. } => {
            assert_eq!(layers.len(), 1);
            match &layers[0] {
                crate::snapshot::OverlaybdLayerRef::Managed(layer) => {
                    layer_file(&layer.digest).display().to_string()
                }
                crate::snapshot::OverlaybdLayerRef::External(_) => {
                    panic!("expected managed rootfs layer")
                }
            }
        }
    };
    assert!(path.contains("managed-layers"));
    assert!(tempdir.path().join(&path).exists());
}

#[tokio::test]
async fn store_snapshot_extracts_rootfs_layers_from_image_config() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let snapshot_id = SnapshotId::generate();
    let local_dir = tempdir.path().join("local");
    let (_, _, manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");
    let built = store_snapshot(&repository, &metadata(&snapshot_id), &manifest)
        .await
        .expect("collect built artifacts");

    assert_eq!(built.rootfs_layers.len(), 1);
    match &built.rootfs_layers[0] {
        crate::snapshot::OverlaybdLayerRef::Managed(layer) => {
            let path = layer_file(&layer.digest);
            assert!(path.display().to_string().contains("managed-layers"));
            assert!(tempdir.path().join(path).exists());
        }
        crate::snapshot::OverlaybdLayerRef::External(_) => {
            panic!("expected managed rootfs layer")
        }
    }
}

#[tokio::test]
async fn store_snapshot_hard_links_local_publish_artifacts_when_possible() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let snapshot_id = SnapshotId::generate();
    let local_dir = tempdir.path().join("local");
    let (rootfs_lower, memory_lower, manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");

    let built = store_snapshot(&repository, &metadata(&snapshot_id), &manifest)
        .await
        .expect("collect built artifacts");

    let snapshot_dir = tempdir
        .path()
        .join(BlobKey::posix_snapshot_dir(&snapshot_id));
    assert_same_inode(
        &manifest.vm_state.path,
        &snapshot_dir.join(SNAPSHOT_ARTIFACT_LAYOUT.vm_state),
    );

    match &built.rootfs_layers[0] {
        crate::snapshot::OverlaybdLayerRef::Managed(layer) => {
            assert_same_inode(
                &rootfs_lower,
                &tempdir.path().join(layer_file(&layer.digest)),
            );
        }
        crate::snapshot::OverlaybdLayerRef::External(_) => {
            panic!("expected managed rootfs layer")
        }
    }
    assert_same_inode(
        &memory_lower,
        &tempdir
            .path()
            .join(layer_file(&built.memory_layers[0].digest)),
    );
}

#[tokio::test]
async fn store_snapshot_uses_declared_local_layer_descriptor() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let snapshot_id = SnapshotId::generate();
    let local_dir = tempdir.path().join("local");
    let (rootfs_lower, _, manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");
    let declared = FileDigest::describe_blocking(&rootfs_lower).expect("describe declared rootfs");
    fs::write(
        &manifest.rootfs.image_config_path,
        format!(
            r#"{{
  "repoBlobUrl": "",
  "lowers": [{{ "file": "{}", "digest": "{}", "size": {} }}],
  "upper": {{}},
  "resultFile": ""
}}"#,
            rootfs_lower.display(),
            declared.sha256,
            declared.size
        ),
    )
    .expect("write descriptor rootfs image config");

    let built = store_snapshot(&repository, &metadata(&snapshot_id), &manifest)
        .await
        .expect("collect built artifacts");

    match &built.rootfs_layers[0] {
        crate::snapshot::OverlaybdLayerRef::Managed(layer) => {
            assert_eq!(layer.digest, declared.sha256);
            assert_eq!(layer.size, declared.size);
            let path = layer_file(&layer.digest);
            assert!(tempdir.path().join(path).exists());
        }
        crate::snapshot::OverlaybdLayerRef::External(_) => {
            panic!("expected managed rootfs layer")
        }
    }
}

#[tokio::test]
async fn store_snapshot_rejects_a_descriptor_whose_digest_diverges() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let snapshot_id = SnapshotId::generate();
    let local_dir = tempdir.path().join("local");
    let (rootfs_lower, _, manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");
    let size = fs::metadata(&rootfs_lower).expect("rootfs metadata").len();
    let declared_digest = crate::digest::sha256_digest(b"not-the-file");
    fs::write(
        &manifest.rootfs.image_config_path,
        format!(
            r#"{{
  "repoBlobUrl": "",
  "lowers": [{{ "file": "{}", "digest": "{}", "size": {} }}],
  "upper": {{}},
  "resultFile": ""
}}"#,
            rootfs_lower.display(),
            declared_digest,
            size
        ),
    )
    .expect("write divergent rootfs image config");

    let err = store_snapshot(&repository, &metadata(&snapshot_id), &manifest)
        .await
        .expect_err("a diverging digest must fail the publication");
    assert!(
        matches!(
            err,
            crate::repository::RepositoryError::IntegrityMismatch { .. }
        ),
        "expected IntegrityMismatch, got {err:?}"
    );
    assert!(
        !tempdir.path().join(layer_file(&declared_digest)).exists(),
        "the final key must not exist after a digest mismatch"
    );
}

#[tokio::test]
async fn store_snapshot_keeps_mem_image_config_local_only() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let snapshot_id = SnapshotId::generate();
    let local_dir = tempdir.path().join("local");
    let (_, _, manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");
    let built = store_snapshot(&repository, &metadata(&snapshot_id), &manifest)
        .await
        .expect("collect built artifacts");

    assert_eq!(built.memory_layers.len(), 1);
    let snapshot_dir = tempdir
        .path()
        .join(BlobKey::posix_snapshot_dir(&snapshot_id));
    let persisted_manifest: serde_json::Value = serde_json::from_slice(
        &fs::read(snapshot_dir.join(SNAPSHOT_ARTIFACT_LAYOUT.firecracker_manifest))
            .expect("read committed firecracker manifest"),
    )
    .expect("parse committed firecracker manifest");
    assert!(persisted_manifest["vmState"].get("path").is_none());
    assert!(persisted_manifest["memory"]
        .get("imageConfigPath")
        .is_none());
    assert!(persisted_manifest["rootfs"]
        .get("imageConfigPath")
        .is_none());
    assert!(
        !snapshot_dir
            .join(SNAPSHOT_ARTIFACT_LAYOUT.memory_image_config)
            .exists(),
        "committed snapshot dir should not persist mem_image.json"
    );
}

#[tokio::test]
async fn store_snapshot_links_dense_exports_in_from_staging() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let snapshot_id = SnapshotId::generate();
    let local_dir = tempdir.path().join("local");
    let (_, _, manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");
    // A captured sparse rootfs delta, which is dense-exported to be stored.
    let delta_path = local_dir.join("snapshot.commit");
    let data: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(&delta_path).expect("create delta"));
    let delta = LSMTFile::create(data, None, 2 * 4096, true)
        .await
        .expect("create sparse delta");
    delta.write_at(0, &[0xBC; 4096]).await.expect("write delta");
    delta.close_seal().await.expect("seal delta");
    drop(delta);
    fs::write(
        &manifest.rootfs.image_config_path,
        format!(r#"{{"lowers":[{{"file":"{}"}}]}}"#, delta_path.display()),
    )
    .expect("write rootfs image config");

    let built = store_snapshot(&repository, &metadata(&snapshot_id), &manifest)
        .await
        .expect("store snapshot");

    let crate::snapshot::OverlaybdLayerRef::Managed(layer) = &built.rootfs_layers[0] else {
        panic!("expected managed rootfs layer");
    };
    let staged = built
        .local_layers
        .iter()
        .find(|upload| upload.digest() == Some(layer.digest.as_str()))
        .expect("dense export kept for publication");
    let staging_dir = tempdir.path().join("staging");
    assert!(staged.path().starts_with(&staging_dir));
    assert_same_inode(
        staged.path(),
        &tempdir.path().join(layer_file(&layer.digest)),
    );
    drop(built);
    assert_eq!(fs::read_dir(&staging_dir).expect("staging dir").count(), 0);
}

/// Write a real ZFile-compressed sealed LSMT layer, mirroring a compressed
/// memory lower as found in repositories published while capture-time
/// compression existed (or produced by publish-time compression).
async fn write_zfile_lsmt_layer(path: &std::path::Path) {
    let data =
        Arc::new(LocalFile::new(path.with_extension("data")).expect("create layer data file"));
    let index =
        Arc::new(LocalFile::new(path.with_extension("index")).expect("create layer index file"));
    let layer = LSMTFile::create(data, Some(index), 2 * 4096, false)
        .await
        .expect("create layer");
    layer
        .write_at(0, &[0x5A; 4096])
        .await
        .expect("write layer page 0");
    layer
        .write_at(4096, &[0xA5; 4096])
        .await
        .expect("write layer page 1");
    let output = Arc::new(LocalFile::new(path).expect("create zfile layer output"));
    let compress_args = CompressArgs::new(CompressOptions::new(
        CompressOptions::LZ4,
        CompressOptions::DEFAULT_BLOCK_SIZE,
        0,
    ));
    let writer = Arc::new(
        ZFileCompactWriter::new(output, &compress_args)
            .await
            .expect("create zfile compact writer"),
    );
    layer
        .commit_with_args(CommitArgs::from_writer(writer))
        .await
        .expect("commit zfile layer");
}

#[tokio::test]
async fn store_snapshot_preserves_zfile_memory_lower_bytes() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let snapshot_id = SnapshotId::generate();
    let local_dir = tempdir.path().join("local");
    let (_, _, manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");

    // Replace the mock memory lower with a real ZFile layer. Production
    // mem image configs carry no digest/size for the freshly written
    // lower, so the import hashes the physical file.
    let zfile_lower = local_dir.join("mem.zfile.commit");
    write_zfile_lsmt_layer(&zfile_lower).await;
    let zfile_descriptor =
        FileDigest::describe_blocking(&zfile_lower).expect("describe zfile lower");
    fs::write(
        &manifest.memory.image_config_path,
        format!(r#"{{"lowers":[{{"file":"{}"}}]}}"#, zfile_lower.display()),
    )
    .expect("write zfile memory image config");

    let built = store_snapshot(&repository, &metadata(&snapshot_id), &manifest)
        .await
        .expect("import built artifacts");

    assert_eq!(built.memory_layers.len(), 1);
    let managed = &built.memory_layers[0];
    assert_eq!(managed.digest, zfile_descriptor.sha256);
    assert_eq!(managed.size, zfile_descriptor.size);
    // ZFile wraps the raw LSMT header, so no layer UUID is exposed.
    assert!(managed.uuid.is_none());

    let managed_path = tempdir.path().join(layer_file(&managed.digest));
    assert_eq!(
        fs::read(&managed_path).expect("read managed layer"),
        fs::read(&zfile_lower).expect("read source zfile lower"),
        "managed layer must preserve the physical ZFile bytes"
    );
    assert_eq!(
        fs::metadata(&managed_path)
            .expect("managed layer metadata")
            .len(),
        fs::metadata(&zfile_lower)
            .expect("source zfile metadata")
            .len()
    );
    // The stored bytes still probe as a ZFile with the source algorithm.
    let managed_file = Arc::new(LocalFile::open_ro(&managed_path).expect("open managed layer"));
    assert_eq!(
        is_zfile(managed_file).await.expect("probe managed layer"),
        1
    );
}

/// A first publication uploads its layers and reports zero reuse.
#[tokio::test]
async fn store_snapshot_receipt_counts_a_first_publication() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let local_dir = tempdir.path().join("local");
    let (_, _, manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");

    let built = store_snapshot(&repository, &metadata(&SnapshotId::generate()), &manifest)
        .await
        .expect("first publication");

    assert!(
        built.layers_uploaded >= 1,
        "a first publication uploads at least one managed layer"
    );
    assert_eq!(built.layers_reused, 0, "nothing exists to reuse yet");
    assert!(
        built.bytes_uploaded > 0,
        "the receipt counts the bytes written"
    );
    assert!(built.reused_digests.is_empty());
}

/// Republishing the same generation under a new snapshot id uploads no managed
/// layer twice: every layer is found by digest and reused, so the second
/// publication's bytes cover only the snapshot-scoped files.
#[tokio::test]
async fn store_snapshot_republish_reuses_every_managed_layer() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(tempdir.path());
    let local_dir = tempdir.path().join("local");
    let (_, _, manifest) =
        write_mock_built_artifacts(local_dir.as_path()).expect("mock built artifacts should write");

    let first = store_snapshot(&repository, &metadata(&SnapshotId::generate()), &manifest)
        .await
        .expect("first publication");
    let second = store_snapshot(&repository, &metadata(&SnapshotId::generate()), &manifest)
        .await
        .expect("second publication");

    assert_eq!(
        second.layers_uploaded, 0,
        "no managed layer is uploaded a second time"
    );
    assert_eq!(
        second.layers_reused, first.layers_uploaded,
        "every layer the first publication uploaded is reused"
    );
    assert_eq!(second.reused_digests.len() as u32, second.layers_reused);
    assert!(
        second.bytes_uploaded > 0,
        "the snapshot-scoped files are still written"
    );
}

/// A store that compresses what it publishes, as the OSS repository does.
fn compressing_store(repository: &PosixFsRepository) -> LayerStore<'_, PosixFsRepository> {
    let mut store = LayerStore::new(repository);
    store.compression = OverlaybdCompactOutput::ZFile {
        algorithm: OverlaybdCompressionAlgorithm::Lz4,
        workers: 1,
    };
    store
}

/// Writes a sealed raw layer whose first page is filled with `byte`: a sparse
/// one as a live delta leaves it, or a dense one as compaction does.
async fn write_sealed_layer(path: &std::path::Path, byte: u8, sparse: bool) {
    if sparse {
        let data: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(path).expect("create layer"));
        let layer = LSMTFile::create(data, None, 2 * 4096, true)
            .await
            .expect("create sparse layer");
        layer.write_at(0, &[byte; 4096]).await.expect("write layer");
        layer.close_seal().await.expect("seal layer");
        return;
    }
    let data = Arc::new(LocalFile::new(path.with_extension("data")).expect("create layer data"));
    let index = Arc::new(LocalFile::new(path.with_extension("index")).expect("create layer index"));
    let layer = LSMTFile::create(data, Some(index), 2 * 4096, false)
        .await
        .expect("create dense layer");
    layer.write_at(0, &[byte; 4096]).await.expect("write layer");
    let output: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(path).expect("create layer"));
    layer
        .commit_with_args(CommitArgs::new(output))
        .await
        .expect("commit layer");
}

/// The next pause adopts the layer by hard link, under another path. Only a
/// compression prepares an upload, so an empty list proves there was none.
#[tokio::test]
async fn a_published_layer_is_not_compressed_again_under_its_next_path() {
    for sparse in [false, true] {
        let tempdir = TempDir::new().expect("tempdir");
        let repository = test_repository(&tempdir.path().join("repository"));
        let captured = tempdir.path().join("captured.commit");
        write_sealed_layer(&captured, 0x11, sparse).await;
        let mut first = compressing_store(&repository);
        let published = first
            .store_descriptorless_layer(&captured, LayerRole::Rootfs)
            .await
            .expect("first publication");
        assert_eq!((first.layers_uploaded, first.local_layers.len()), (1, 1));

        let adopted = tempdir.path().join("adopted.commit");
        fs::hard_link(&captured, &adopted).expect("adopt layer");
        fs::remove_file(&captured).expect("drop the captured path");
        let mut second = compressing_store(&repository);
        let reused = second
            .store_descriptorless_layer(&adopted, LayerRole::Rootfs)
            .await
            .expect("second publication");

        assert_eq!(reused.digest, published.digest);
        assert_eq!(reused.size, published.size);
        assert_eq!(second.reused_digests, vec![published.digest]);
        assert_eq!((second.layers_uploaded, second.bytes_uploaded), (0, 0));
        assert!(second.local_layers.is_empty(), "nothing was compressed");
    }
}

/// Without compression the layer is recognized the same way: a sealed disk
/// layer has no descriptor, so not knowing it means reading it whole again.
#[tokio::test]
async fn a_published_raw_layer_is_not_prepared_again_under_its_next_path() {
    for sparse in [false, true] {
        let tempdir = TempDir::new().expect("tempdir");
        let repository = test_repository(&tempdir.path().join("repository"));
        let captured = tempdir.path().join("captured.commit");
        write_sealed_layer(&captured, 0x55, sparse).await;
        let raw_store = || {
            let mut store = LayerStore::new(&repository);
            store.compression = OverlaybdCompactOutput::Raw;
            store
        };
        let mut first = raw_store();
        let published = first
            .store_descriptorless_layer(&captured, LayerRole::Rootfs)
            .await
            .expect("first publication");
        assert_eq!((first.layers_uploaded, first.local_layers.len()), (1, 1));

        let adopted = tempdir.path().join("adopted.commit");
        fs::hard_link(&captured, &adopted).expect("adopt layer");
        fs::remove_file(&captured).expect("drop the captured path");
        let mut second = raw_store();
        let reused = second
            .store_descriptorless_layer(&adopted, LayerRole::Rootfs)
            .await
            .expect("second publication");

        assert_eq!(reused.digest, published.digest);
        assert_eq!((second.layers_uploaded, second.layers_reused), (0, 1));
        assert!(second.local_layers.is_empty(), "no upload was prepared");
    }
}

/// The collector may remove a layer between two publications.
#[tokio::test]
async fn a_published_layer_the_repository_lost_is_uploaded_again() {
    let tempdir = TempDir::new().expect("tempdir");
    let root = tempdir.path().join("repository");
    let repository = test_repository(&root);
    let captured = tempdir.path().join("captured.commit");
    write_sealed_layer(&captured, 0x22, false).await;
    let published = compressing_store(&repository)
        .store_layer(
            &captured,
            LayerDigestExpectation::Unknown,
            LayerRole::Memory,
        )
        .await
        .expect("first publication");
    let stored = root.join(
        BlobKey::Layer {
            digest: published.digest.clone(),
            role: LayerRole::Memory,
        }
        .posix_path(),
    );
    fs::remove_file(&stored).expect("collect the stored layer");

    let mut second = compressing_store(&repository);
    let again = second
        .store_layer(
            &captured,
            LayerDigestExpectation::Unknown,
            LayerRole::Memory,
        )
        .await
        .expect("second publication");

    assert_eq!(again.digest, published.digest);
    assert_eq!((second.layers_uploaded, second.layers_reused), (1, 0));
    assert!(stored.exists(), "the layer is stored again");
}

/// Compaction writes another file where the old one was.
#[tokio::test]
async fn another_file_under_a_published_path_is_compressed() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(&tempdir.path().join("repository"));
    let layer = tempdir.path().join("layer.commit");
    write_sealed_layer(&layer, 0x33, false).await;
    let before = compressing_store(&repository)
        .store_layer(&layer, LayerDigestExpectation::Unknown, LayerRole::Memory)
        .await
        .expect("first publication");
    let compacted = tempdir.path().join("compacted.commit");
    write_sealed_layer(&compacted, 0x44, false).await;
    fs::rename(&compacted, &layer).expect("replace the layer");

    let mut second = compressing_store(&repository);
    let after = second
        .store_layer(&layer, LayerDigestExpectation::Unknown, LayerRole::Memory)
        .await
        .expect("second publication");

    assert_ne!(after.digest, before.digest);
    assert_eq!((second.layers_uploaded, second.layers_reused), (1, 0));
}

struct CancelledEarlyUploadProbe {
    path: PathBuf,
    cancelled: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait::async_trait]
impl crate::repository::EarlyUploadHandle for CancelledEarlyUploadProbe {
    fn layer_path(&self) -> &std::path::Path {
        &self.path
    }

    async fn complete(
        &self,
        _expectation: crate::repository::EarlyUploadExpectation,
    ) -> crate::repository::RepositoryResult<crate::repository::EarlyUploadOutcome> {
        panic!("publish compression must discard the early upload instead of completing it")
    }

    fn cancel(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[tokio::test]
async fn publish_compression_discards_an_early_upload_and_publishes_the_compressed_layer() {
    let tempdir = TempDir::new().expect("tempdir");
    let repository = test_repository(&tempdir.path().join("repository"));
    let layer = tempdir.path().join("mem.commit");
    write_sealed_layer(&layer, 0x33, false).await;
    let raw_descriptor = FileDigest::describe_blocking(&layer).expect("describe raw layer");
    let config = tempdir.path().join("mem_image.json");
    fs::write(
        &config,
        format!(
            r#"{{"lowers":[{{"file":"{}","digest":"{}","size":{}}}]}}"#,
            layer.display(),
            raw_descriptor.sha256,
            raw_descriptor.size
        ),
    )
    .expect("write memory config");
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let upload = crate::repository::InFlightLayerUpload::new(Arc::new(CancelledEarlyUploadProbe {
        path: layer.clone(),
        cancelled: Arc::clone(&cancelled),
    }));
    let guard = crate::snapshot::early_upload::EarlyUploadGuard::register(
        crate::repository::LayerRole::Memory,
        layer,
        upload,
    );

    let mut store = compressing_store(&repository);
    let layers = store
        .store_memory_layers(&config)
        .await
        .expect("compressed publication must finish after discarding the early upload");
    assert!(cancelled.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(layers.len(), 1);
    assert_ne!(
        layers[0].digest, raw_descriptor.sha256,
        "the stored bytes are the compressed zfile bytes"
    );
    assert_eq!(store.layers_uploaded, 1);
    assert!(store.bytes_uploaded > 0);
    let stored_path = tempdir
        .path()
        .join("repository")
        .join(layer_file(&layers[0].digest));
    assert!(stored_path.exists(), "compressed layer must be stored");
    drop(guard);
}
