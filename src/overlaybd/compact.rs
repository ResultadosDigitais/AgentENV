use std::collections::HashSet;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use overlaybd::backend::local::LocalFile;
use overlaybd::config::LayerConfig;
use overlaybd::index_file::{merge_files_ro, CommitArgs};
use overlaybd::virtual_file::{VirtualFile, VirtualFileWriter};
use overlaybd::zfile::{CompressArgs, CompressOptions, ZFileCompactWriter};
use storage_util::{CompactBuffer, CompactWriter};
use tracing::debug;
use uuid::Uuid;

use crate::cfg::{OverlaybdCompressionAlgorithm, SnapshotPublishCompressionConfig};
use crate::digest::{spawn_file_follower, FollowerSignal, PendingDigest};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OverlaybdCompactOutput {
    Raw,
    ZFile {
        algorithm: OverlaybdCompressionAlgorithm,
        workers: usize,
    },
}

impl OverlaybdCompactOutput {
    /// Maximum persistent compression threads. Prevents absurd config values
    /// from spawning thousands of OS threads during layer upload.
    const MAX_COMPRESSION_WORKERS: usize = 64;

    /// Resolve the `[snapshot.publish_compression]` switch into the layer
    /// output mode applied when recontainerizing local raw layers for upload.
    /// Capture paths never consult this: local layers always stay raw.
    pub(crate) fn from_publish_compression_config(
        config: &SnapshotPublishCompressionConfig,
    ) -> Self {
        if config.enabled {
            Self::ZFile {
                algorithm: config.algorithm,
                workers: config.workers.clamp(1, Self::MAX_COMPRESSION_WORKERS),
            }
        } else {
            Self::Raw
        }
    }
}

/// Fraction of the compacted view reserved for the commit's index and metadata
/// on top of its data blocks (one eighth).
const COMPACTION_HEADROOM_OVERHEAD_DIVISOR: u64 = 8;

/// Upper bound of the transient disk a compaction needs.
///
/// The merged commit cannot exceed the device's virtual size and cannot exceed
/// the sum of its inputs' allocated bytes, because blocks rewritten by several
/// layers are stored once; the smaller bound wins. The index and metadata add a
/// fraction of the data, covered by the overhead divisor. Shared by the pause's
/// pre-rewrite refusal and by the deferred worker, so both judge the same
/// number: the pause leaves the work behind only when the node can finish it,
/// and the worker re-checks the same bound before it starts.
pub(crate) fn compaction_transient_bytes(view_bytes: u64, compactable_bytes: u64) -> u64 {
    let merged_bytes = view_bytes.min(compactable_bytes);
    merged_bytes.saturating_add(merged_bytes / COMPACTION_HEADROOM_OVERHEAD_DIVISOR)
}

/// Allocated bytes of the layers a compaction would rewrite, deduplicated by
/// device and inode so a hardlinked layer counts once.
///
/// A remote lower has no local file and contributes nothing; an unreadable path
/// is skipped, which can only under-report the transient bytes and is never a
/// reason to start a rewrite that would not fit.
pub(crate) fn compactable_allocated_bytes(layers: &[LayerConfig]) -> u64 {
    let mut seen = HashSet::new();
    let mut total = 0u64;
    for layer in layers {
        if layer.file.is_empty() {
            continue;
        }
        if let Ok(metadata) = std::fs::metadata(&layer.file) {
            if seen.insert((metadata.dev(), metadata.ino())) {
                total = total.saturating_add(metadata.blocks().saturating_mul(512));
            }
        }
    }
    total
}

/// Free bytes of the filesystem holding `path`, or `None` when the probe fails.
///
/// The deferred worker refuses to start a rewrite it cannot prove fits, exactly
/// like the pause's inline refusal: an unreadable probe is a fail-closed answer.
pub(crate) fn filesystem_free_bytes(path: &Path) -> Option<u64> {
    let stats = nix::sys::statvfs::statvfs(path).ok()?;
    let block_size = stats.fragment_size();
    Some(stats.blocks_free().saturating_mul(block_size))
}

async fn build_compact_writer(
    output: Arc<dyn VirtualFile>,
    mode: OverlaybdCompactOutput,
) -> Result<Arc<dyn CompactWriter>> {
    match mode {
        OverlaybdCompactOutput::Raw => Ok(Arc::new(VirtualFileWriter::new(output))),
        OverlaybdCompactOutput::ZFile { algorithm, workers } => {
            let algorithm = match algorithm {
                OverlaybdCompressionAlgorithm::Lz4 => CompressOptions::LZ4,
                OverlaybdCompressionAlgorithm::Zstd => CompressOptions::ZSTD,
            };
            let mut compress_args = CompressArgs::new(CompressOptions::new(
                algorithm,
                CompressOptions::DEFAULT_BLOCK_SIZE,
                0,
            ));
            compress_args.workers = workers.max(1);
            Ok(Arc::new(
                ZFileCompactWriter::new(output, &compress_args).await?,
            ))
        }
    }
}

pub(crate) async fn create_commit_args(
    output: Arc<dyn VirtualFile>,
    mode: OverlaybdCompactOutput,
    concurrency: usize,
) -> Result<CommitArgs> {
    let writer = build_compact_writer(output, mode).await?;
    let mut args = CommitArgs::from_writer(writer);
    args.concurrency = concurrency;
    Ok(args)
}

/// A [`CompactWriter`] that hashes every byte written in file-offset order.
///
/// The hash runs on its own blocking thread, following the bytes the writer
/// already confirmed, so a slow digest never slows the capture. The writer
/// only records progress and ordering; the follower reads the output file as
/// it grows. Out-of-order writes invalidate the incremental digest and the
/// follower falls back to hashing the finished file from its open descriptor.
pub(crate) struct DigestingCompactWriter {
    inner: Arc<dyn CompactWriter>,
    signal: Arc<FollowerSignal>,
    pending: PendingDigest,
    taken: AtomicBool,
    _join: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl DigestingCompactWriter {
    fn new(
        inner: Arc<dyn CompactWriter>,
        output_path: &Path,
        mode: OverlaybdCompactOutput,
    ) -> Result<Self> {
        let signal = Arc::new(FollowerSignal::new());
        // A compressed output's physical offsets do not follow the logical
        // write offsets, so its incremental digest is unusable; the follower
        // falls back to hashing the finished file after capture ends.
        if !matches!(mode, OverlaybdCompactOutput::Raw) {
            signal.fail_write();
        }
        // Open the descriptor before the follower thread runs: the capture
        // renames the temp file into place while the digest may still be
        // following the same inode.
        let follower_file = std::fs::File::open(output_path)
            .with_context(|| format!("open digest follower file {}", output_path.display()))?;
        let (pending, join) = spawn_file_follower(
            output_path.to_path_buf(),
            follower_file,
            Arc::clone(&signal),
        );
        Ok(Self {
            inner,
            signal,
            pending,
            taken: AtomicBool::new(false),
            _join: Mutex::new(Some(join)),
        })
    }

    /// The pending digest of the bytes written so far. Marks the capture as
    /// finished so the follower can close out the digest; the caller awaits the
    /// returned handle later.
    pub(crate) fn take_descriptor(&self) -> PendingDigest {
        self.taken.store(true, Ordering::SeqCst);
        self.signal.mark_finished();
        self.pending.clone()
    }

    /// Progress signal of the capture writer, shared with a second follower
    /// that streams confirmed bytes to an early upload.
    pub(crate) fn follower_signal(&self) -> Arc<FollowerSignal> {
        Arc::clone(&self.signal)
    }

    /// The digest computation of this capture, without marking it finished.
    pub(crate) fn pending_digest(&self) -> PendingDigest {
        self.pending.clone()
    }

    #[cfg(test)]
    fn pending_for_test(&self) -> PendingDigest {
        self.pending.clone()
    }

    fn begin_write(&self, offset: u64, len: usize) {
        self.signal.reserve_write(offset, len as u64);
    }
}

impl Drop for DigestingCompactWriter {
    fn drop(&mut self) {
        if !self.taken.load(Ordering::SeqCst) {
            self.signal.cancel();
            self.pending.cancel();
        }
    }
}

#[async_trait::async_trait]
impl CompactWriter for DigestingCompactWriter {
    async fn alloc_buffer(&self) -> Result<Box<dyn CompactBuffer>> {
        self.inner.alloc_buffer().await
    }

    fn buffer_size(&self) -> usize {
        self.inner.buffer_size()
    }

    fn requires_ordered_writes(&self) -> bool {
        self.inner.requires_ordered_writes()
    }

    async fn write(&self, buf: Box<dyn CompactBuffer>, offset: u64, len: usize) -> Result<()> {
        {
            let data = buf.as_ref().as_ref();
            if len > data.len() {
                self.signal.fail_write();
            } else {
                self.begin_write(offset, len);
            }
        }
        match self.inner.write(buf, offset, len).await {
            Ok(()) => {
                self.signal.confirm_write(offset, len as u64);
                Ok(())
            }
            Err(error) => {
                self.signal.fail_write();
                Err(error)
            }
        }
    }

    async fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        self.begin_write(offset, data.len());
        match self.inner.write_all_at(data, offset).await {
            Ok(()) => {
                self.signal.confirm_write(offset, data.len() as u64);
                Ok(())
            }
            Err(error) => {
                self.signal.fail_write();
                Err(error)
            }
        }
    }

    async fn finalize(&self) -> Result<()> {
        self.inner.finalize().await
    }
}

/// Build commit arguments whose writer also computes the output's SHA-256 on a
/// blocking follower thread. The returned handle resolves to the digest later.
pub(crate) async fn create_digesting_commit_args(
    output: Arc<dyn VirtualFile>,
    output_path: &Path,
    mode: OverlaybdCompactOutput,
    concurrency: usize,
) -> Result<(CommitArgs, Arc<DigestingCompactWriter>)> {
    let inner = build_compact_writer(output, mode).await?;
    let digesting = Arc::new(DigestingCompactWriter::new(inner, output_path, mode)?);
    let mut args = CommitArgs::from_writer(digesting.clone());
    args.concurrency = concurrency;
    Ok((args, digesting))
}

/// Compact multiple overlaybd layers into one sealed commit at `output_path`.
///
/// Each input layer is opened through the tar adaptor + switch file chain so
/// raw and ZFile-compressed layers can be mixed freely. The merged commit is
/// written directly in the requested `mode` to a sibling temp file and
/// atomically renamed into place; on failure the temp file is removed and any
/// pre-existing output is left untouched.
pub(crate) async fn compact_layers(
    layers: &[LayerConfig],
    output_path: &Path,
    mode: OverlaybdCompactOutput,
) -> Result<Option<PathBuf>> {
    if layers.is_empty() {
        return Ok(None);
    }

    let mut src_files: Vec<Arc<dyn VirtualFile>> = Vec::with_capacity(layers.len());
    for layer in layers {
        let path = Path::new(&layer.file);
        let local: Arc<dyn VirtualFile> = Arc::new(
            LocalFile::open_ro(path)
                .with_context(|| format!("open layer for compaction: {}", path.display()))?,
        );
        let tar_adapted = overlaybd::backend::tar::new_tar_file_adaptor(local)
            .await
            .with_context(|| format!("adapt layer as tar file: {}", path.display()))?;
        let display = path.display().to_string();
        let switched =
            overlaybd::backend::switch::new_switch_file(tar_adapted, true, Some(&display))
                .await
                .with_context(|| format!("open layer via switch file: {}", path.display()))?;
        src_files.push(switched);
    }

    let lower_tmp = output_path.with_extension(format!("commit.{}.tmp", Uuid::now_v7()));
    let build_result: Result<()> = async {
        let output_file: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::new(&lower_tmp).context("create compacted layer output file")?);
        let commit_args = create_commit_args(output_file, mode, 32).await?;
        merge_files_ro(&src_files, commit_args)
            .await
            .context("merge layers")?;
        tokio::fs::rename(&lower_tmp, output_path)
            .await
            .with_context(|| {
                format!(
                    "publish compacted layer to {} failed",
                    output_path.display()
                )
            })?;
        Ok(())
    }
    .await;

    if build_result.is_err() {
        let _ = tokio::fs::remove_file(&lower_tmp).await;
    }
    build_result?;

    debug!(
        output = %output_path.display(),
        input_layers = layers.len(),
        "compacted overlaybd layers"
    );
    Ok(Some(output_path.to_path_buf()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use overlaybd::backend::switch::new_switch_file;
    use overlaybd::backend::tar::new_tar_file_adaptor;
    use overlaybd::index_file::{LSMTFile, LSMTReadOnlyFile};
    use overlaybd::zfile::is_zfile;

    async fn create_sealed_layer(
        dir: &Path,
        name: &str,
        vsize: u64,
        writes: &[(u64, u8)],
        zfile_algo: Option<u8>,
    ) -> PathBuf {
        let data = Arc::new(
            LocalFile::new(dir.join(format!("{name}.data"))).expect("create layer data file"),
        );
        let index = Arc::new(
            LocalFile::new(dir.join(format!("{name}.index"))).expect("create layer index file"),
        );
        let layer = LSMTFile::create(data, Some(index), vsize, false)
            .await
            .expect("create layer");
        for (offset, byte) in writes {
            layer
                .write_at(*offset, &[*byte; 4096])
                .await
                .expect("write layer page");
        }
        let commit_path = dir.join(format!("{name}.commit"));
        let output: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::new(&commit_path).expect("create layer commit output"));
        match zfile_algo {
            Some(algo) => {
                let compress_args = CompressArgs::new(CompressOptions::new(
                    algo,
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
            None => {
                layer
                    .commit_with_args(CommitArgs::new(output))
                    .await
                    .expect("commit raw layer");
            }
        }
        commit_path
    }

    async fn read_sealed_layer(path: &Path, len: usize) -> (i32, Vec<u8>) {
        let local: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_ro(path).expect("open sealed layer"));
        let zfile_flag = is_zfile(local.clone()).await.expect("probe zfile header");
        let display = path.display().to_string();
        let tar_adapted = new_tar_file_adaptor(local).await.expect("tar adaptor");
        let switched = new_switch_file(tar_adapted, true, Some(&display))
            .await
            .expect("switch file");
        let layer = LSMTReadOnlyFile::open(switched)
            .await
            .expect("open sealed layer as LSMT");
        let data = layer.read_at(0, len).await.expect("read sealed layer");
        (zfile_flag, data.to_vec())
    }

    /// Whether `dir` holds a compaction temp file (`<output>.commit.<uuid>.tmp`).
    fn has_temp_file(dir: &Path) -> bool {
        std::fs::read_dir(dir)
            .expect("list compaction dir")
            .any(|entry| {
                let name = entry.expect("read compaction dir entry").file_name();
                name.to_string_lossy().ends_with(".tmp")
            })
    }

    fn layer_config(path: &Path) -> LayerConfig {
        LayerConfig {
            file: path.display().to_string(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn compact_layers_mixed_input_and_configured_output() {
        let temp = tempfile::tempdir().expect("tempdir");
        let vsize = 3 * 4096u64;
        let bottom = create_sealed_layer(
            temp.path(),
            "bottom",
            vsize,
            &[(0, 0x11), (4096, 0x11), (8192, 0x11)],
            None,
        )
        .await;
        let middle = create_sealed_layer(
            temp.path(),
            "middle",
            vsize,
            &[(4096, 0x22)],
            Some(CompressOptions::LZ4),
        )
        .await;
        let top = create_sealed_layer(
            temp.path(),
            "top",
            vsize,
            &[(8192, 0x33)],
            Some(CompressOptions::ZSTD),
        )
        .await;
        let layers = [&bottom, &middle, &top]
            .into_iter()
            .map(|path| layer_config(path))
            .collect::<Vec<_>>();

        // Later layers take precedence over earlier ones on overlapping pages.
        let mut expected = vec![0u8; vsize as usize];
        expected[..4096].fill(0x11);
        expected[4096..8192].fill(0x22);
        expected[8192..].fill(0x33);

        for (name, mode, expected_zfile) in [
            ("raw", OverlaybdCompactOutput::Raw, 0),
            (
                "lz4",
                OverlaybdCompactOutput::ZFile {
                    algorithm: OverlaybdCompressionAlgorithm::Lz4,
                    // Exercise the segmented parallel compression path.
                    workers: 2,
                },
                1,
            ),
            (
                "zstd",
                OverlaybdCompactOutput::ZFile {
                    algorithm: OverlaybdCompressionAlgorithm::Zstd,
                    workers: 1,
                },
                1,
            ),
        ] {
            let output_path = temp.path().join(format!("compacted-{name}.commit"));
            let published = compact_layers(&layers, &output_path, mode)
                .await
                .expect("compact mixed raw/lz4/zstd layers");
            assert_eq!(published.as_deref(), Some(output_path.as_path()));
            assert!(!has_temp_file(temp.path()));

            let (zfile_flag, data) = read_sealed_layer(&output_path, vsize as usize).await;
            assert_eq!(zfile_flag, expected_zfile, "mode {name}");
            assert_eq!(data, expected, "mode {name}");
        }

        // A failed compaction must neither clobber a previously published
        // output nor leave the sibling temp file behind.
        let output_path = temp.path().join("compacted-raw.commit");
        let before = std::fs::read(&output_path).expect("read published output");
        let bogus = temp.path().join("bogus.commit");
        std::fs::write(&bogus, vec![0xAB; 4096]).expect("write bogus layer");
        let mut broken = layers.clone();
        broken.push(layer_config(&bogus));
        compact_layers(&broken, &output_path, OverlaybdCompactOutput::Raw)
            .await
            .expect_err("invalid input layer must fail");
        assert_eq!(
            std::fs::read(&output_path).expect("read published output"),
            before
        );
        assert!(!has_temp_file(temp.path()));
    }

    /// The 13/11/2026 disk scenario: 8 GiB rewritten before a pause on a 63 GiB
    /// guest disk needs 9 GiB of transient space, which the provisional 96 GiB
    /// pending budget admits. The number is the pause's admission input, not the
    /// chain's bytes, so mixing the two units would send the scenario inline.
    #[test]
    fn compaction_transient_bytes_bounds_the_13_11_disk_scenario() {
        let gib = 1u64 << 30;
        let required = compaction_transient_bytes(63 * gib, 8 * gib);
        assert_eq!(required, 8 * gib + gib);
        assert!(
            required <= 96 * gib,
            "the provisional pending budget must admit the measured pause"
        );
    }

    #[test]
    fn digesting_compact_writer_hashes_ordered_writes_and_rejects_gaps() {
        use crate::digest::FileDigest;

        let rt = tokio::runtime::Runtime::new().expect("runtime");
        rt.block_on(async {
            let temp = tempfile::tempdir().expect("tempdir");
            let path = temp.path().join("ordered.commit");
            let output: Arc<dyn VirtualFile> =
                Arc::new(LocalFile::new(&path).expect("create layer"));
            let writer = Arc::new(VirtualFileWriter::new(output));
            let digesting = DigestingCompactWriter::new(writer, &path, OverlaybdCompactOutput::Raw)
                .expect("digest writer");
            digesting.write_all_at(b"head", 0).await.expect("header");
            let mut buf = digesting.alloc_buffer().await.expect("buffer");
            buf.as_mut().as_mut()[..4].copy_from_slice(b"body");
            digesting.write(buf, 4, 4).await.expect("body");

            let descriptor = digesting
                .take_descriptor()
                .resolve()
                .await
                .expect("ordered digest");
            assert_eq!(
                descriptor,
                FileDigest {
                    size: 8,
                    sha256: crate::digest::sha256_digest(b"headbody"),
                }
            );

            let gap_path = temp.path().join("gap.commit");
            let gap_output: Arc<dyn VirtualFile> =
                Arc::new(LocalFile::new(&gap_path).expect("create gap layer"));
            let gap_writer = Arc::new(VirtualFileWriter::new(gap_output));
            let gap =
                DigestingCompactWriter::new(gap_writer, &gap_path, OverlaybdCompactOutput::Raw)
                    .expect("gap writer");
            gap.write_all_at(b"tail", 4).await.expect("out of order");
            let fallback = gap
                .take_descriptor()
                .resolve()
                .await
                .expect("fallback describe digest");
            assert_eq!(
                fallback,
                FileDigest::describe(&gap_path)
                    .await
                    .expect("describe gap file")
            );
            assert_ne!(
                fallback.sha256,
                crate::digest::sha256_digest(b"tail"),
                "an out-of-order incremental digest must fall back to hashing the file"
            );
        });
    }

    #[tokio::test]
    async fn dropping_an_unfinished_digesting_writer_stops_the_follower_thread() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("cancelled.commit");
        let output: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(&path).expect("create layer"));
        let writer = Arc::new(VirtualFileWriter::new(output));
        let digesting = DigestingCompactWriter::new(writer, &path, OverlaybdCompactOutput::Raw)
            .expect("digest writer");
        digesting
            .write_all_at(b"partial", 0)
            .await
            .expect("partial write");
        let pending = digesting.pending_for_test();
        drop(digesting);

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while pending.worker_running() && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            !pending.worker_running(),
            "dropping the capture writer must stop the digest follower thread"
        );
        let error = pending.resolve().await.expect_err("cancelled digest");
        assert!(error.to_string().contains("cancelled"), "{error}");
    }

    #[test]
    fn compact_output_from_publish_compression_config() {
        let disabled = SnapshotPublishCompressionConfig {
            enabled: false,
            algorithm: OverlaybdCompressionAlgorithm::Lz4,
            workers: 1,
        };
        assert_eq!(
            OverlaybdCompactOutput::from_publish_compression_config(&disabled),
            OverlaybdCompactOutput::Raw
        );

        let zstd = SnapshotPublishCompressionConfig {
            enabled: true,
            algorithm: OverlaybdCompressionAlgorithm::Zstd,
            // Zero workers clamps to sequential.
            workers: 0,
        };
        assert_eq!(
            OverlaybdCompactOutput::from_publish_compression_config(&zstd),
            OverlaybdCompactOutput::ZFile {
                algorithm: OverlaybdCompressionAlgorithm::Zstd,
                workers: 1,
            }
        );

        let clamped = SnapshotPublishCompressionConfig {
            enabled: true,
            algorithm: OverlaybdCompressionAlgorithm::Lz4,
            workers: usize::MAX,
        };
        assert_eq!(
            OverlaybdCompactOutput::from_publish_compression_config(&clamped),
            OverlaybdCompactOutput::ZFile {
                algorithm: OverlaybdCompressionAlgorithm::Lz4,
                workers: OverlaybdCompactOutput::MAX_COMPRESSION_WORKERS,
            }
        );
    }
}
