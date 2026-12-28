use std::fmt;
use std::fs;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;

/// Read buffer used when hashing a file. The chunks are large enough to keep
/// the SHA-256 implementation busy without holding more than a few MiB per
/// stream; the buffers always live on the heap.
pub const DIGEST_BUFFER_SIZE: usize = 4 * 1024 * 1024;

/// Content identity and integrity information for a local file.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct FileDigest {
    /// File size in bytes, counted from the same stream used for hashing.
    pub size: u64,
    /// SHA-256 digest of the file bytes, formatted as `sha256:<hex>`.
    pub sha256: String,
}

impl FileDigest {
    /// Asynchronously opens `path`, streams its contents, and returns its size plus `sha256:<hex>` digest.
    pub async fn describe(path: &Path) -> io::Result<Self> {
        let mut file = tokio::fs::File::open(path).await?;
        let (hasher, size) = hash_reader_async(&mut file).await?;
        Ok(Self {
            size,
            sha256: sha256_descriptor(hasher),
        })
    }

    /// Opens `path`, streams its contents, and returns its size plus `sha256:<hex>` digest.
    pub fn describe_blocking(path: &Path) -> io::Result<Self> {
        let mut file = fs::File::open(path)?;
        let (hasher, size) = hash_reader(&mut file)?;
        Ok(Self {
            size,
            sha256: sha256_descriptor(hasher),
        })
    }
}

fn new_hasher() -> ring::digest::Context {
    ring::digest::Context::new(&ring::digest::SHA256)
}

fn sha256_descriptor(hasher: ring::digest::Context) -> String {
    format!("sha256:{}", hex::encode(hasher.finish().as_ref()))
}

/// Returns the raw 32-byte SHA-256 digest for in-memory bytes.
pub fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    let digest = ring::digest::digest(&ring::digest::SHA256, bytes);
    let mut raw = [0_u8; 32];
    raw.copy_from_slice(digest.as_ref());
    raw
}

/// Returns the lowercase hexadecimal SHA-256 digest for in-memory bytes.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref())
}

/// Returns an OCI-style SHA-256 digest string (`sha256:<hex>`) for in-memory bytes.
pub fn sha256_digest(bytes: &[u8]) -> String {
    format!("sha256:{}", sha256_hex(bytes))
}

/// Whether `value` is a lowercase OCI-style SHA-256 digest (`sha256:<64 hex>`).
pub fn is_sha256_digest(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// Incremental SHA-256 over bytes produced in file-offset order.
///
/// The memory capture writes its layer strictly in increasing offsets (header,
/// data chunks, index and trailer), so the digest of the bytes can be computed
/// while they are written. A write at an offset other than the next expected
/// one makes the digest unusable: [`Self::finish_descriptor`] then returns
/// `None` so the caller can fall back to hashing the finished file.
pub struct SequentialSha256 {
    hasher: Option<ring::digest::Context>,
    position: u64,
    broken: bool,
}

impl Default for SequentialSha256 {
    fn default() -> Self {
        Self::new()
    }
}

impl SequentialSha256 {
    pub fn new() -> Self {
        Self {
            hasher: Some(new_hasher()),
            position: 0,
            broken: false,
        }
    }

    /// Absorbs `data` written at `offset`. Returns `false` when the write is
    /// out of order, which marks the digest unusable.
    pub fn update_at(&mut self, offset: u64, data: &[u8]) -> bool {
        if self.broken {
            return false;
        }
        let Some(hasher) = self.hasher.as_mut() else {
            self.broken = true;
            return false;
        };
        if offset != self.position {
            self.broken = true;
            return false;
        }
        hasher.update(data);
        self.position = self.position.saturating_add(data.len() as u64);
        apply_test_digest_delay();
        true
    }

    /// Absorbs the next sequential bytes.
    pub fn update(&mut self, data: &[u8]) -> bool {
        let offset = self.position;
        self.update_at(offset, data)
    }

    /// The descriptor of the absorbed bytes, or `None` when a write arrived
    /// out of order. Consumes the context because `ring` finishes it once.
    pub fn finish_descriptor(&mut self) -> Option<FileDigest> {
        if self.broken {
            return None;
        }
        let hasher = self.hasher.take()?;
        Some(FileDigest {
            size: self.position,
            sha256: sha256_descriptor(hasher),
        })
    }
}

#[cfg(test)]
static HASH_COMPUTATIONS: std::sync::OnceLock<Mutex<std::collections::HashMap<PathBuf, u64>>> =
    std::sync::OnceLock::new();

/// Counts one SHA-256 computation for `path` when a test asks for it.
/// Production builds compile this away.
pub(crate) fn record_hash_computation_for(path: &Path) {
    #[cfg(test)]
    {
        *HASH_COMPUTATIONS
            .get_or_init(|| Mutex::new(std::collections::HashMap::new()))
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(path.to_path_buf())
            .or_insert(0) += 1;
    }
    #[cfg(not(test))]
    {
        let _ = path;
    }
}

#[cfg(test)]
pub(crate) fn reset_hash_computations_for(path: &Path) {
    if let Some(counts) = HASH_COMPUTATIONS.get() {
        counts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path);
    }
}

#[cfg(test)]
pub(crate) fn hash_computations_for(path: &Path) -> u64 {
    HASH_COMPUTATIONS
        .get()
        .and_then(|counts| {
            counts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(path)
                .copied()
        })
        .unwrap_or(0)
}

/// A SHA-256 descriptor whose computation may still be running on a blocking
/// thread. Cloning shares the same computation; resolving waits for its result.
#[derive(Clone)]
pub struct PendingDigest {
    state: Arc<PendingDigestState>,
}

struct PendingDigestState {
    result: tokio::sync::watch::Sender<Option<Result<FileDigest, String>>>,
    cancelled: AtomicBool,
    follower: Option<Arc<FollowerSignal>>,
    worker_running: AtomicBool,
}

impl fmt::Debug for PendingDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingDigest")
            .field("ready", &self.is_ready())
            .field("cancelled", &self.state.cancelled.load(Ordering::SeqCst))
            .finish()
    }
}

impl PendingDigest {
    fn waiting(follower: Option<Arc<FollowerSignal>>, worker_running: bool) -> Self {
        let (result, _receiver) = tokio::sync::watch::channel(None);
        Self {
            state: Arc::new(PendingDigestState {
                result,
                cancelled: AtomicBool::new(false),
                follower,
                worker_running: AtomicBool::new(worker_running),
            }),
        }
    }

    fn complete_ok(&self, descriptor: FileDigest) {
        let _ = self.state.result.send_if_modified(|slot| match slot {
            Some(_) => false,
            None => {
                *slot = Some(Ok(descriptor));
                true
            }
        });
    }

    fn complete_err(&self, message: String) {
        let _ = self.state.result.send_if_modified(|slot| match slot {
            Some(_) => false,
            None => {
                *slot = Some(Err(message));
                true
            }
        });
    }

    /// Whether the computation already finished.
    pub fn is_ready(&self) -> bool {
        self.state.result.borrow().is_some()
    }

    /// The descriptor when it is already available and successful.
    pub fn try_descriptor(&self) -> Option<FileDigest> {
        match self.state.result.borrow().as_ref() {
            Some(Ok(descriptor)) => Some(descriptor.clone()),
            _ => None,
        }
    }

    /// Waits for the computation and returns its descriptor.
    pub async fn resolve(&self) -> io::Result<FileDigest> {
        let mut receiver = self.state.result.subscribe();
        loop {
            if let Some(result) = receiver.borrow_and_update().clone() {
                return result.map_err(io::Error::other);
            }
            if receiver.changed().await.is_err() {
                return Err(io::Error::other("pending digest closed before completion"));
            }
        }
    }

    /// Stops the background computation and resolves the handle with an error.
    pub fn cancel(&self) {
        if self.state.result.borrow().is_some() {
            return;
        }
        self.state.cancelled.store(true, Ordering::SeqCst);
        if let Some(follower) = self.state.follower.as_ref() {
            follower.cancel();
        }
        self.complete_err("digest computation cancelled".to_string());
    }

    /// Whether the background worker thread is still alive (tests observe shutdown).
    #[cfg(test)]
    pub(crate) fn worker_running(&self) -> bool {
        self.state.worker_running.load(Ordering::SeqCst)
    }
}

/// Cancels a pending digest when dropped unless it was disarmed, so an early
/// error or cancellation stops the follower thread.
pub(crate) struct PendingDigestGuard {
    pending: Option<PendingDigest>,
}

impl PendingDigestGuard {
    pub(crate) fn new(pending: PendingDigest) -> Self {
        Self {
            pending: Some(pending),
        }
    }

    pub(crate) fn pending(&self) -> &PendingDigest {
        self.pending
            .as_ref()
            .expect("pending digest guard was already disarmed")
    }

    pub(crate) fn disarm(mut self) -> PendingDigest {
        self.pending
            .take()
            .expect("pending digest guard was already disarmed")
    }
}

impl Drop for PendingDigestGuard {
    fn drop(&mut self) {
        if let Some(pending) = self.pending.take() {
            pending.cancel();
        }
    }
}

/// Completes a [`PendingDigest`] whose descriptor is computed while a sealed
/// layer is streamed for upload. Dropping the writer without completing fails
/// the pending digest so a waiting publication never hangs.
pub(crate) struct PendingDigestWriter {
    pending: PendingDigest,
}

impl PendingDigestWriter {
    pub(crate) fn complete(&self, descriptor: FileDigest) {
        self.pending.complete_ok(descriptor);
    }
}

impl Drop for PendingDigestWriter {
    fn drop(&mut self) {
        self.pending
            .complete_err("streaming digest task ended without a descriptor".to_string());
    }
}

pub(crate) fn streaming_pending_digest() -> (PendingDigest, PendingDigestWriter) {
    let pending = PendingDigest::waiting(None, false);
    let writer = PendingDigestWriter {
        pending: pending.clone(),
    };
    (pending, writer)
}

#[cfg(test)]
pub(crate) struct ManualPendingDigest {
    pending: PendingDigest,
}

#[cfg(test)]
impl ManualPendingDigest {
    pub(crate) fn complete(&self, descriptor: FileDigest) {
        self.pending.complete_ok(descriptor);
    }

    pub(crate) fn cancel(&self) {
        self.pending.cancel();
    }
}

#[cfg(test)]
pub(crate) fn manual_pending_digest() -> (PendingDigest, ManualPendingDigest) {
    let pending = PendingDigest::waiting(None, false);
    let control = ManualPendingDigest {
        pending: pending.clone(),
    };
    (pending, control)
}

/// Progress coordination between a capture writer and its digest follower.
pub(crate) struct FollowerSignal {
    state: Mutex<FollowerState>,
    cv: Condvar,
}

#[derive(Clone, Copy, Debug)]
struct FollowerState {
    written: u64,
    next_offset: u64,
    finished: bool,
    broken: bool,
    cancelled: bool,
    reader_cancelled: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct FollowSnapshot {
    pub(crate) written: u64,
    pub(crate) finished: bool,
    pub(crate) broken: bool,
    pub(crate) cancelled: bool,
    pub(crate) reader_cancelled: bool,
}

impl FollowerSignal {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(FollowerState {
                written: 0,
                next_offset: 0,
                finished: false,
                broken: false,
                cancelled: false,
                reader_cancelled: false,
            }),
            cv: Condvar::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FollowerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn snapshot_from(state: FollowerState) -> FollowSnapshot {
        FollowSnapshot {
            written: state.written,
            finished: state.finished,
            broken: state.broken,
            cancelled: state.cancelled,
            reader_cancelled: state.reader_cancelled,
        }
    }

    pub(crate) fn snapshot(&self) -> FollowSnapshot {
        Self::snapshot_from(*self.lock())
    }

    /// Records the start of a write at `offset`. Out-of-order writes mark the
    /// incremental digest broken; the follower then hashes the finished file.
    pub(crate) fn reserve_write(&self, offset: u64, len: u64) {
        let mut state = self.lock();
        if state.broken || state.cancelled {
            return;
        }
        if offset != state.next_offset {
            state.broken = true;
        } else {
            state.next_offset = state.next_offset.saturating_add(len);
        }
        self.cv.notify_all();
    }

    /// Records that the write at `offset` reached the file.
    pub(crate) fn confirm_write(&self, offset: u64, len: u64) {
        let mut state = self.lock();
        if state.broken || state.cancelled {
            return;
        }
        if offset != state.written {
            state.broken = true;
        } else {
            state.written = state.written.saturating_add(len);
        }
        self.cv.notify_all();
    }

    pub(crate) fn fail_write(&self) {
        let mut state = self.lock();
        state.broken = true;
        self.cv.notify_all();
    }

    pub(crate) fn mark_finished(&self) {
        let mut state = self.lock();
        state.finished = true;
        self.cv.notify_all();
    }

    pub(crate) fn cancel(&self) {
        let mut state = self.lock();
        state.cancelled = true;
        self.cv.notify_all();
    }

    /// Stops readers that follow the growing file for an early upload without
    /// cancelling the capture writer or its digest follower.
    pub(crate) fn cancel_readers(&self) {
        let mut state = self.lock();
        state.reader_cancelled = true;
        self.cv.notify_all();
    }

    fn wait_for_progress(&self, last_written: u64) -> FollowSnapshot {
        let mut state = self.lock();
        while state.written == last_written && !state.finished && !state.broken && !state.cancelled
        {
            state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
        Self::snapshot_from(*state)
    }

    fn wait_for_reader_progress(&self, last_written: u64) -> FollowSnapshot {
        let mut state = self.lock();
        while state.written == last_written
            && !state.finished
            && !state.broken
            && !state.cancelled
            && !state.reader_cancelled
        {
            state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
        Self::snapshot_from(*state)
    }

    fn wait_for_finish_or_cancel(&self) -> FollowSnapshot {
        let mut state = self.lock();
        while !state.finished && !state.cancelled {
            state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
        Self::snapshot_from(*state)
    }
}

/// Starts a blocking follower thread that hashes `path` as the capture writes
/// it in file-offset order. The thread never throttles the writer: it only
/// reads bytes the writer already confirmed.
pub(crate) fn spawn_file_follower(
    path: PathBuf,
    file: fs::File,
    signal: Arc<FollowerSignal>,
) -> (PendingDigest, tokio::task::JoinHandle<()>) {
    let pending = PendingDigest::waiting(Some(Arc::clone(&signal)), true);
    let worker_pending = pending.clone();
    let handle = tokio::task::spawn_blocking(move || {
        struct RunningGuard {
            state: Arc<PendingDigestState>,
        }
        impl Drop for RunningGuard {
            fn drop(&mut self) {
                self.state.worker_running.store(false, Ordering::SeqCst);
            }
        }
        let _running = RunningGuard {
            state: Arc::clone(&worker_pending.state),
        };
        match run_file_follower(&path, file, &signal) {
            Ok(descriptor) => worker_pending.complete_ok(descriptor),
            Err(error) => worker_pending.complete_err(error.to_string()),
        }
    });
    (pending, handle)
}

fn run_file_follower(
    path: &Path,
    mut file: fs::File,
    signal: &FollowerSignal,
) -> io::Result<FileDigest> {
    let mut hasher = SequentialSha256::new();
    let mut position = 0u64;
    let mut buffer = vec![0_u8; DIGEST_BUFFER_SIZE];
    let mut counted = false;

    loop {
        let snapshot = signal.snapshot();
        if snapshot.cancelled {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "digest computation cancelled",
            ));
        }
        if snapshot.broken {
            if snapshot.finished {
                if !counted {
                    record_hash_computation_for(path);
                }
                file.seek(SeekFrom::Start(0))?;
                let (hasher, size) = hash_reader(&mut file)?;
                return Ok(FileDigest {
                    size,
                    sha256: sha256_descriptor(hasher),
                });
            }
            let _ = signal.wait_for_finish_or_cancel();
            continue;
        }
        while position < snapshot.written {
            let want =
                usize::try_from((snapshot.written - position).min(DIGEST_BUFFER_SIZE as u64))
                    .unwrap_or(DIGEST_BUFFER_SIZE);
            file.read_exact(&mut buffer[..want])?;
            hasher.update(&buffer[..want]);
            position += want as u64;
            if !counted {
                record_hash_computation_for(path);
                counted = true;
            }
        }
        if snapshot.finished {
            let file_len = file.metadata()?.len();
            if file_len != position {
                if !counted {
                    record_hash_computation_for(path);
                }
                file.seek(SeekFrom::Start(0))?;
                let (hasher, size) = hash_reader(&mut file)?;
                return Ok(FileDigest {
                    size,
                    sha256: sha256_descriptor(hasher),
                });
            }
            return hasher
                .finish_descriptor()
                .ok_or_else(|| io::Error::other("digest became invalid"));
        }
        let _ = signal.wait_for_progress(snapshot.written);
    }
}

/// A second read of a capture file, limited to the bytes the writer already
/// confirmed as written in file-offset order. It feeds the provisional upload
/// without ever waiting on or slowing the capture writer.
pub(crate) struct FollowingFile {
    path: PathBuf,
    file: fs::File,
    signal: Arc<FollowerSignal>,
    position: u64,
}

impl FollowingFile {
    /// Opens `path` before the writer starts or renames it, so the descriptor
    /// follows the same inode through the capture.
    #[cfg(test)]
    pub(crate) fn open(path: &Path, signal: Arc<FollowerSignal>) -> io::Result<Self> {
        let file = fs::File::open(path)?;
        Ok(Self::from_file(path.to_path_buf(), file, signal))
    }

    pub(crate) fn from_file(path: PathBuf, file: fs::File, signal: Arc<FollowerSignal>) -> Self {
        Self {
            path,
            file,
            signal,
            position: 0,
        }
    }

    /// The next confirmed chunk, allocated at the exact confirmed length.
    /// `Ok(None)` means the capture finished and every confirmed byte was read.
    pub(crate) fn next_chunk(&mut self) -> io::Result<Option<Vec<u8>>> {
        loop {
            let snapshot = self.signal.snapshot();
            if snapshot.reader_cancelled {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "growing file follower cancelled",
                ));
            }
            if snapshot.cancelled {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "capture cancelled while following growing file",
                ));
            }
            if snapshot.broken {
                return Err(io::Error::other(format!(
                    "capture file '{}' is not written in order; early upload cannot follow it",
                    self.path.display()
                )));
            }
            if self.position < snapshot.written {
                let want = usize::try_from(
                    (snapshot.written - self.position).min(DIGEST_BUFFER_SIZE as u64),
                )
                .unwrap_or(DIGEST_BUFFER_SIZE);
                let mut buffer = vec![0_u8; want];
                self.file.read_exact(&mut buffer)?;
                self.position += want as u64;
                return Ok(Some(buffer));
            }
            if snapshot.finished {
                let file_len = self.file.metadata()?.len();
                if file_len != self.position {
                    return Err(io::Error::other(format!(
                        "capture file '{}' has {file_len} bytes but follower read {}",
                        self.path.display(),
                        self.position
                    )));
                }
                return Ok(None);
            }
            let _ = self.signal.wait_for_reader_progress(snapshot.written);
        }
    }
}

/// Runs [`FollowingFile`] on a blocking thread and forwards its confirmed
/// chunks to an async channel. The reader exits when the capture finishes,
/// breaks or is cancelled, or when the receiver is dropped. `reader_running`
/// reflects whether the blocking thread is alive (tests observe shutdown).
pub(crate) fn spawn_following_file_stream(
    path: PathBuf,
    file: fs::File,
    signal: Arc<FollowerSignal>,
    reader_running: Arc<AtomicBool>,
) -> (
    tokio::sync::mpsc::Receiver<io::Result<Vec<u8>>>,
    tokio::task::JoinHandle<()>,
) {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let handle = tokio::task::spawn_blocking(move || {
        struct RunningGuard(Arc<AtomicBool>);
        impl Drop for RunningGuard {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        reader_running.store(true, Ordering::SeqCst);
        let _running = RunningGuard(reader_running);
        let mut follower = FollowingFile::from_file(path, file, signal);
        loop {
            match follower.next_chunk() {
                Ok(Some(chunk)) => {
                    if tx.blocking_send(Ok(chunk)).is_err() {
                        break;
                    }
                }
                Ok(None) => {
                    let _ = tx.blocking_send(Ok(Vec::new()));
                    break;
                }
                Err(error) => {
                    let _ = tx.blocking_send(Err(error));
                    break;
                }
            }
        }
    });
    (rx, handle)
}

#[cfg(test)]
static TEST_DIGEST_DELAY: std::sync::OnceLock<Mutex<Option<std::time::Duration>>> =
    std::sync::OnceLock::new();

/// Makes every sequential SHA-256 update sleep for `delay`, for tests proving
/// the capture no longer waits for a slow digest. Call `clear` promptly.
#[cfg(test)]
pub(crate) fn set_test_digest_delay(delay: std::time::Duration) {
    *TEST_DIGEST_DELAY
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(delay);
}

#[cfg(test)]
pub(crate) fn clear_test_digest_delay() {
    if let Some(delay) = TEST_DIGEST_DELAY.get() {
        *delay.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

fn apply_test_digest_delay() {
    #[cfg(test)]
    {
        let delay = TEST_DIGEST_DELAY
            .get()
            .and_then(|delay| *delay.lock().unwrap_or_else(PoisonError::into_inner));
        if let Some(delay) = delay {
            std::thread::sleep(delay);
        }
    }
}

/// Copies all bytes from `source` to `destination` while returning the source SHA-256 hex digest and byte count.
pub fn copy_with_sha256_hex(
    mut source: impl Read,
    mut destination: impl Write,
) -> io::Result<(String, u64)> {
    let mut hasher = new_hasher();
    let mut copied = 0_u64;
    let mut buffer = vec![0_u8; DIGEST_BUFFER_SIZE];

    loop {
        let read = source.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        destination.write_all(&buffer[..read])?;
        hasher.update(&buffer[..read]);
        copied += read as u64;
    }

    Ok((hex::encode(hasher.finish().as_ref()), copied))
}

fn hash_reader(mut reader: impl Read) -> io::Result<(ring::digest::Context, u64)> {
    let mut hasher = new_hasher();
    let mut size = 0_u64;
    let mut buffer = vec![0_u8; DIGEST_BUFFER_SIZE];

    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }

    Ok((hasher, size))
}

async fn hash_reader_async(
    mut reader: impl tokio::io::AsyncRead + Unpin,
) -> io::Result<(ring::digest::Context, u64)> {
    let mut hasher = new_hasher();
    let mut size = 0_u64;
    let mut buffer = vec![0_u8; DIGEST_BUFFER_SIZE]; // Use a heap buffer to avoid large stack allocations in async contexts.

    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }

    Ok((hasher, size))
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use super::*;

    struct ProbeReader {
        data: Vec<u8>,
        position: usize,
        max_request: usize,
    }

    impl ProbeReader {
        fn new(data: Vec<u8>) -> Self {
            Self {
                data,
                position: 0,
                max_request: 0,
            }
        }
    }

    impl Read for ProbeReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.max_request = self.max_request.max(buf.len());
            let remaining = &self.data[self.position..];
            let take = remaining.len().min(buf.len());
            buf[..take].copy_from_slice(&remaining[..take]);
            self.position += take;
            Ok(take)
        }
    }

    struct ProbeAsyncReader {
        data: Vec<u8>,
        position: usize,
        max_request: usize,
    }

    impl tokio::io::AsyncRead for ProbeAsyncReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            self.max_request = self.max_request.max(buf.remaining());
            let remaining = &self.data[self.position..];
            let take = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..take]);
            self.position += take;
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn digest_reads_in_four_mebibyte_heap_blocks() {
        // Larger than one 4 MiB block, so the read buffer size is observable.
        let data: Vec<u8> = (0..(DIGEST_BUFFER_SIZE + 17))
            .map(|i| (i % 251) as u8)
            .collect();
        let expected = sha256_hex(&data);

        let mut reader = ProbeReader::new(data.clone());
        let (hasher, size) = hash_reader(&mut reader).expect("hash reader");
        assert_eq!(size, data.len() as u64);
        assert_eq!(hex::encode(hasher.finish().as_ref()), expected);
        assert_eq!(reader.max_request, DIGEST_BUFFER_SIZE);
        assert!(
            reader.max_request <= 4 * 1024 * 1024,
            "digest blocks must stay at or below 4 MiB"
        );

        let mut source = ProbeReader::new(data.clone());
        let mut destination = Vec::new();
        let (hex, copied) =
            copy_with_sha256_hex(&mut source, &mut destination).expect("copy with digest");
        assert_eq!(copied, data.len() as u64);
        assert_eq!(hex, expected);
        assert_eq!(destination, data);
        assert_eq!(source.max_request, DIGEST_BUFFER_SIZE);
    }

    #[tokio::test]
    async fn async_digest_reads_in_four_mebibyte_heap_blocks() {
        let data: Vec<u8> = (0..(DIGEST_BUFFER_SIZE + 9))
            .map(|i| (i % 241) as u8)
            .collect();
        let expected = sha256_hex(&data);
        let mut reader = ProbeAsyncReader {
            data,
            position: 0,
            max_request: 0,
        };
        let (hasher, size) = hash_reader_async(&mut reader).await.expect("hash async");
        assert_eq!(size, (DIGEST_BUFFER_SIZE + 9) as u64);
        assert_eq!(hex::encode(hasher.finish().as_ref()), expected);
        assert_eq!(reader.max_request, DIGEST_BUFFER_SIZE);
    }

    #[test]
    fn sequential_sha256_matches_ordered_writes_and_rejects_reordering() {
        let mut sequential = SequentialSha256::new();
        assert!(sequential.update(b"first "));
        assert!(sequential.update(b"second"));
        let descriptor = sequential.finish_descriptor().expect("ordered digest");
        assert_eq!(descriptor.size, 12);
        assert_eq!(descriptor.sha256, sha256_digest(b"first second"));

        let mut extended = SequentialSha256::new();
        assert!(extended.update(b"first "));
        assert!(extended.update(b"second"));
        assert!(extended.update_at(12, b" third"));
        assert_eq!(
            extended.finish_descriptor().expect("still ordered").sha256,
            sha256_digest(b"first second third")
        );

        let mut out_of_order = SequentialSha256::new();
        assert!(out_of_order.update(b"head"));
        assert!(!out_of_order.update_at(8, b"gap"));
        assert!(out_of_order.finish_descriptor().is_none());
    }

    #[tokio::test]
    async fn describe_file_reports_stable_digest() {
        let temp = tempfile::NamedTempFile::new().expect("temp");
        std::fs::write(temp.path(), b"artifact").expect("write");
        let described = FileDigest::describe(temp.path()).await.expect("describe");
        assert_eq!(described.size, 8);
        assert_eq!(
            described.sha256,
            "sha256:c7c5c1d70c5dec4416ab6158afd0b223ef40c29b1dc1f97ed9428b94d4cadb1c"
        );
        let described_blocking =
            FileDigest::describe_blocking(temp.path()).expect("describe_blocking");
        assert_eq!(described_blocking, described);
    }

    #[test]
    fn following_file_reads_only_confirmed_bytes_and_wakes_on_cancel() {
        use std::io::Write as _;
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("growing.commit");
        std::fs::write(&path, b"").expect("create empty file");
        let signal = Arc::new(FollowerSignal::new());
        let mut follower = FollowingFile::open(&path, Arc::clone(&signal)).expect("open follower");
        let mut writer = std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open writer");

        writer.write_all(b"head").expect("write first chunk");
        signal.reserve_write(0, 4);
        signal.confirm_write(0, 4);
        assert_eq!(
            follower.next_chunk().expect("first chunk").expect("some"),
            b"head"
        );

        // The writer has not confirmed more bytes: the follower blocks until
        // it is cancelled, without the writer ever waiting on it.
        let waiter = std::thread::spawn(move || follower.next_chunk());
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(!waiter.is_finished(), "follower must wait for confirmation");
        signal.cancel_readers();
        let error = waiter
            .join()
            .expect("join follower")
            .expect_err("cancelled follower");
        assert!(error.to_string().contains("cancelled"), "{error}");
    }

    #[test]
    fn following_file_stops_on_broken_order_and_ends_at_confirmed_eof() {
        use std::io::Write as _;
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("growing.commit");
        std::fs::write(&path, b"abcdef").expect("create file");
        let signal = Arc::new(FollowerSignal::new());
        let mut follower = FollowingFile::open(&path, Arc::clone(&signal)).expect("open follower");
        signal.reserve_write(0, 6);
        signal.confirm_write(0, 6);
        signal.mark_finished();
        assert_eq!(
            follower.next_chunk().expect("chunk").expect("some"),
            b"abcdef"
        );
        assert!(follower.next_chunk().expect("eof").is_none());

        let broken_path = temp.path().join("broken.commit");
        let mut writer = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&broken_path)
            .expect("create broken");
        writer.write_all(b"tail").expect("write tail");
        let broken_signal = Arc::new(FollowerSignal::new());
        let mut broken =
            FollowingFile::open(&broken_path, Arc::clone(&broken_signal)).expect("open broken");
        broken_signal.reserve_write(4, 4);
        broken_signal.confirm_write(4, 4);
        let error = broken
            .next_chunk()
            .expect_err("out-of-order write must fail following");
        assert!(
            error.to_string().contains("not written in order"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn following_stream_stops_its_reader_thread_when_cancelled() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("growing.commit");
        std::fs::write(&path, b"").expect("create empty file");
        let signal = Arc::new(FollowerSignal::new());
        let file = fs::File::open(&path).expect("open file");
        let reader_running = Arc::new(AtomicBool::new(false));
        let (mut chunks, join) = spawn_following_file_stream(
            path,
            file,
            Arc::clone(&signal),
            Arc::clone(&reader_running),
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !reader_running.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(reader_running.load(Ordering::SeqCst));
        signal.cancel_readers();
        let message = tokio::time::timeout(std::time::Duration::from_secs(5), chunks.recv())
            .await
            .expect("reader must wake on cancellation")
            .expect("reader message");
        assert!(message.is_err(), "cancelled reader must report an error");
        tokio::time::timeout(std::time::Duration::from_secs(5), join)
            .await
            .expect("reader thread must exit")
            .expect("join reader");
        assert!(!reader_running.load(Ordering::SeqCst));
    }
}
