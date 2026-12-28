//! Which published layer each local layer file was already stored as.
//!
//! A sealed disk layer carries no digest, and a compressing publication stores
//! bytes that differ from the local ones. Either way only reading the whole
//! file tells which stored layer it is, so without this memory every
//! publication read, and compressed or sent, each layer again just to learn
//! that it was already stored: the cost of a pause grew with everything the
//! sandbox had ever captured.
//!
//! A sealed layer is immutable, and the next pause adopts it by hard link. The
//! key is therefore the identity of the file, never its path. The memory lives
//! in the process: after a restart each layer is published once more.

use std::collections::HashMap;
use std::fs::Metadata;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};

use super::ManagedLayer;
use crate::overlaybd::OverlaybdCompactOutput;

/// Bounds the memory to a few MiB. Reaching it forgets everything, which only
/// costs one more publication per layer still in use.
const MAX_ENTRIES: usize = 16 * 1024;

/// How the bytes read from the local file became the bytes published.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) enum LayerExport {
    /// The file itself, compressed or as it is.
    Direct,
    /// The file is sparse and was rewritten densely first.
    Dense,
}

/// The identity of one local layer file under one export.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct LayerFileId {
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    export: LayerExport,
}

impl LayerFileId {
    pub(super) fn new(file: &Metadata, export: LayerExport) -> Self {
        Self {
            device: file.dev(),
            inode: file.ino(),
            size: file.size(),
            modified: (file.mtime(), file.mtime_nsec()),
            export,
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct PublishedLayers {
    entries: Mutex<HashMap<LayerFileId, (OverlaybdCompactOutput, ManagedLayer)>>,
}

impl PublishedLayers {
    /// The memory every publication of this process shares.
    pub(super) fn shared() -> &'static Self {
        static SHARED: OnceLock<PublishedLayers> = OnceLock::new();
        SHARED.get_or_init(Self::default)
    }

    /// The layer `file` was published as under `compression`. The repository may
    /// have collected it since, so the caller still has to probe for it.
    pub(super) fn get(
        &self,
        file: &LayerFileId,
        compression: OverlaybdCompactOutput,
    ) -> Option<ManagedLayer> {
        self.lock()
            .get(file)
            .filter(|(published_with, _)| *published_with == compression)
            .map(|(_, layer)| layer.clone())
    }

    /// Whether the file at `path` was already published as it is.
    pub(super) fn holds_raw(&self, path: &Path) -> bool {
        std::fs::metadata(path).is_ok_and(|file| {
            self.get(
                &LayerFileId::new(&file, LayerExport::Direct),
                OverlaybdCompactOutput::Raw,
            )
            .is_some()
        })
    }

    pub(super) fn remember(
        &self,
        file: LayerFileId,
        compression: OverlaybdCompactOutput,
        layer: ManagedLayer,
    ) {
        let mut entries = self.lock();
        if entries.len() >= MAX_ENTRIES {
            entries.clear();
        }
        entries.insert(file, (compression, layer));
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<LayerFileId, (OverlaybdCompactOutput, ManagedLayer)>> {
        // Every critical section is one map operation, so a poisoned map is whole.
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cfg::OverlaybdCompressionAlgorithm;

    const LZ4: OverlaybdCompactOutput = OverlaybdCompactOutput::ZFile {
        algorithm: OverlaybdCompressionAlgorithm::Lz4,
        workers: 1,
    };

    fn file(inode: u64) -> LayerFileId {
        LayerFileId {
            device: 1,
            inode,
            size: 4096,
            modified: (0, 0),
            export: LayerExport::Direct,
        }
    }

    fn layer(digest: &str) -> ManagedLayer {
        ManagedLayer {
            digest: digest.to_string(),
            size: 10,
            uuid: None,
        }
    }

    #[test]
    fn answers_only_for_the_same_file_export_and_compression() {
        let published = PublishedLayers::default();
        published.remember(file(1), LZ4, layer("sha256:a"));

        assert_eq!(
            published.get(&file(1), LZ4).map(|layer| layer.digest),
            Some("sha256:a".to_string())
        );
        assert!(published.get(&file(2), LZ4).is_none());
        let dense = LayerFileId {
            export: LayerExport::Dense,
            ..file(1)
        };
        assert!(published.get(&dense, LZ4).is_none());
        assert!(published
            .get(&file(1), OverlaybdCompactOutput::Raw)
            .is_none());
    }

    #[test]
    fn forgets_everything_at_the_limit_and_keeps_working() {
        let published = PublishedLayers::default();
        for inode in 0..MAX_ENTRIES as u64 {
            published.remember(file(inode), LZ4, layer("sha256:old"));
        }
        assert!(published.get(&file(0), LZ4).is_some());

        published.remember(file(u64::MAX), LZ4, layer("sha256:new"));

        assert!(published.get(&file(0), LZ4).is_none());
        assert!(published.get(&file(u64::MAX), LZ4).is_some());
    }
}
