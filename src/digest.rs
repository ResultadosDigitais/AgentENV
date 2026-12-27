use std::fs;
use std::io::{self, Read, Write};
use std::path::Path;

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
}
