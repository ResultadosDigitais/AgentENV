//! Storing a snapshot's files and layers, and a volume's layers, through the
//! repository's storage primitives. The rules here are the same on every
//! backend; only the repository's [`PublishPolicy`] differs.

use std::path::Path;

use overlaybd::config::{load_image_config as load_overlaybd_image_config, LayerConfig};
use overlaybd::dense_export;
use overlaybd::layer_metadata::read_overlaybd_layer_uuid;
use tracing::{debug, info, warn};

use super::image_export::acr::{AcrDiskImageExporter, DiskImageSubject, SnapshotOciConfigInput};
use super::published_layers::{LayerExport, LayerFileId, PublishedLayers};
use super::recontainerize::{prepare_layer_upload_with, PreparedLayerUpload};
use super::{
    CommittedAttachedDrive, ExternalLayer, ManagedLayer, OverlaybdLayerRef,
    PersistedDiskImagePublication, SnapshotId, SnapshotPublishMetadata,
};
use crate::cfg::SnapshotImageStoragePolicy;
use crate::overlaybd::OverlaybdCompactOutput;
use crate::repository::backends::common::write_dense_overlaybd_layer_to_file;
use crate::repository::{
    BlobBody, BlobKey, LayerDigestExpectation, LayerRole, Repository, RepositoryError,
    RepositoryResult, SnapshotFile,
};
use crate::snapshot::SandboxSnapshotManifest;

/// What was stored for one snapshot before its record is committed.
#[derive(Debug)]
pub(crate) struct StoredSnapshot {
    pub(crate) rootfs_layers: Vec<OverlaybdLayerRef>,
    pub(crate) memory_layers: Vec<ManagedLayer>,
    pub(crate) attached_drives: Vec<CommittedAttachedDrive>,
    pub(crate) disk_publications: Vec<PersistedDiskImagePublication>,
    /// The exact files stored as layers, kept for post-commit P2P publication.
    pub(crate) local_layers: Vec<PreparedLayerUpload>,
    /// Bytes this store wrote into the repository, layers and snapshot files.
    pub(crate) bytes_uploaded: u64,
    /// Managed layers freshly uploaded.
    pub(crate) layers_uploaded: u32,
    /// Managed layers reused because the repository already held the digest.
    pub(crate) layers_reused: u32,
    /// Digests of the reused layers, for the publication log.
    pub(crate) reused_digests: Vec<String>,
}

/// Stores one captured snapshot's files and layers. On failure it removes
/// what it stored, except shared content-addressed layers.
pub(crate) async fn store_snapshot<R>(
    repository: &R,
    metadata: &SnapshotPublishMetadata,
    manifest: &SandboxSnapshotManifest,
) -> RepositoryResult<StoredSnapshot>
where
    R: Repository + ?Sized,
{
    let mut disk_store = LayerStore::new(repository);
    let mut memory_store = LayerStore::new(repository);
    let result = store_snapshot_parts(
        repository,
        &mut disk_store,
        &mut memory_store,
        metadata,
        manifest,
    )
    .await;
    match result {
        Ok((rootfs_layers, memory_layers, attached_drives)) => {
            let mut local_layers = disk_store.local_layers;
            local_layers.extend(memory_store.local_layers);
            let mut reused_digests = disk_store.reused_digests;
            reused_digests.extend(memory_store.reused_digests);
            Ok(StoredSnapshot {
                rootfs_layers,
                memory_layers,
                attached_drives,
                disk_publications: disk_store.disk_publications,
                local_layers,
                bytes_uploaded: disk_store.bytes_uploaded + memory_store.bytes_uploaded,
                layers_uploaded: disk_store.layers_uploaded + memory_store.layers_uploaded,
                layers_reused: disk_store.layers_reused + memory_store.layers_reused,
                reused_digests,
            })
        }
        Err(error) => {
            if let Err(cleanup) =
                delete_snapshot(repository, &metadata.id, &disk_store.disk_publications).await
            {
                warn!(snapshot_id = %metadata.id, error = %cleanup, "failed to roll back snapshot files after store failure");
            }
            Err(error)
        }
    }
}

/// Stores disk layers (rootfs and attached drives) and memory layers in
/// parallel. An error in one leg drops the other future, cancelling its
/// in-flight uploads; the caller removes the snapshot files and any partial
/// publication.
async fn store_snapshot_parts<R>(
    repository: &R,
    disk_store: &mut LayerStore<'_, R>,
    memory_store: &mut LayerStore<'_, R>,
    metadata: &SnapshotPublishMetadata,
    manifest: &SandboxSnapshotManifest,
) -> RepositoryResult<(
    Vec<OverlaybdLayerRef>,
    Vec<ManagedLayer>,
    Vec<CommittedAttachedDrive>,
)>
where
    R: Repository + ?Sized,
{
    validate_image_configs(manifest)?;
    let disk_future = disk_store.store_disk_snapshot(metadata, manifest);
    let memory_future = memory_store.store_memory_layers(&manifest.memory.image_config_path);
    let ((rootfs_layers, attached_drives), memory_layers) =
        tokio::try_join!(disk_future, memory_future)?;

    let id = &metadata.id;
    let vm_state_size = tokio::fs::metadata(&manifest.vm_state.path)
        .await
        .map_err(|error| {
            RepositoryError::backend(
                format!(
                    "read vm state metadata '{}'",
                    manifest.vm_state.path.display()
                ),
                error,
            )
        })?
        .len();
    repository
        .put_blob(
            &BlobKey::Snapshot(id.clone(), SnapshotFile::VmState),
            BlobBody::File(&manifest.vm_state.path),
        )
        .await?;
    let manifest_bytes = serde_json::to_vec_pretty(manifest)
        .map_err(|error| RepositoryError::backend("serialize firecracker manifest", error))?;
    disk_store.bytes_uploaded += vm_state_size + manifest_bytes.len() as u64;
    repository
        .put_blob(
            &BlobKey::Snapshot(id.clone(), SnapshotFile::FirecrackerManifest),
            BlobBody::Bytes(manifest_bytes),
        )
        .await?;

    Ok((rootfs_layers, memory_layers, attached_drives))
}

/// Removes one snapshot's files and, best-effort, its source-registry
/// publications. Shared layers stay; other snapshots may reference them.
pub(crate) async fn delete_snapshot<R>(
    repository: &R,
    id: &SnapshotId,
    publications: &[PersistedDiskImagePublication],
) -> RepositoryResult<()>
where
    R: Repository + ?Sized,
{
    if !publications.is_empty() {
        let exporter = AcrDiskImageExporter::new(OverlaybdCompactOutput::Raw);
        for publication in publications.iter().rev() {
            if let Err(error) = exporter.rollback_publication(publication).await {
                warn!(
                    snapshot_id = %id,
                    image_ref = %publication.image_ref,
                    manifest_digest = %publication.manifest_digest,
                    error = %error,
                    "failed to delete source-registry publication; continuing snapshot removal"
                );
            }
        }
    }
    repository.delete_snapshot_blobs(id).await
}

/// Stores a volume's node-local backing layers and returns their references.
pub(crate) async fn store_volume_layers<R>(
    repository: &R,
    image_config_path: &Path,
) -> RepositoryResult<Vec<OverlaybdLayerRef>>
where
    R: Repository + ?Sized,
{
    LayerStore::new(repository)
        .store_disk_layers(image_config_path, LayerRole::Rootfs, true)
        .await
}

struct LayerStore<'a, R: ?Sized> {
    repository: &'a R,
    compression: OverlaybdCompactOutput,
    image_storage: SnapshotImageStoragePolicy,
    managed_layers_repo_blob_url: Option<String>,
    disk_publications: Vec<PersistedDiskImagePublication>,
    local_layers: Vec<PreparedLayerUpload>,
    bytes_uploaded: u64,
    layers_uploaded: u32,
    layers_reused: u32,
    reused_digests: Vec<String>,
}

impl<'a, R: Repository + ?Sized> LayerStore<'a, R> {
    fn new(repository: &'a R) -> Self {
        let policy = repository.publish_policy();
        Self {
            repository,
            compression: OverlaybdCompactOutput::from_publish_compression_config(
                &policy.compression,
            ),
            image_storage: policy.image_storage,
            managed_layers_repo_blob_url: repository.managed_layers_repo_blob_url(),
            disk_publications: Vec::new(),
            local_layers: Vec::new(),
            bytes_uploaded: 0,
            layers_uploaded: 0,
            layers_reused: 0,
            reused_digests: Vec::new(),
        }
    }

    /// Whether the repository already holds a layer with `digest`.
    ///
    /// A repository that does not support the probe (returns `Unsupported`)
    /// answers "absent" so the caller falls back to uploading, which is always
    /// correct. Any other error is propagated: silently re-uploading gigabytes
    /// on a transient failure hides a real repository problem.
    async fn layer_is_present(&self, digest: &str, role: LayerRole) -> RepositoryResult<bool> {
        let key = BlobKey::Layer {
            digest: digest.to_string(),
            role,
        };
        match self.repository.has_blob(&key).await {
            Ok(present) => Ok(present),
            Err(RepositoryError::Unsupported { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Stores the rootfs and every attached drive of one snapshot.
    async fn store_disk_snapshot(
        &mut self,
        metadata: &SnapshotPublishMetadata,
        manifest: &SandboxSnapshotManifest,
    ) -> RepositoryResult<(Vec<OverlaybdLayerRef>, Vec<CommittedAttachedDrive>)> {
        let id = &metadata.id;
        let exporter = matches!(
            self.image_storage,
            SnapshotImageStoragePolicy::SourceRegistry
        )
        .then(|| AcrDiskImageExporter::new(self.compression));

        // Rootfs is exported with the effective runtime config.
        let rootfs_config =
            SnapshotOciConfigInput::new(&metadata.context, metadata.image_configs.rootfs_config());
        let rootfs_layers = self
            .store_disk_image(
                exporter.as_ref(),
                id,
                DiskImageSubject::Rootfs,
                &manifest.rootfs.image_config_path,
                Some(rootfs_config),
            )
            .await?;

        let mut attached_drives = Vec::with_capacity(manifest.attached_drives.len());
        for drive in &manifest.attached_drives {
            // Only logical layers are committed; the build-time image config
            // is regenerated by the runtime resolver.
            let layers = self
                .store_disk_image(
                    exporter.as_ref(),
                    id,
                    DiskImageSubject::AttachedDrive {
                        drive_id: drive.drive_id.clone(),
                    },
                    &drive.image_config_path,
                    None,
                )
                .await?;
            attached_drives.push(CommittedAttachedDrive::Overlaybd {
                drive_id: drive.drive_id.clone(),
                layers,
                read_only: drive.read_only,
                virtual_size: drive.virtual_size,
                mount_path: crate::types::normalize_mount_path_for_drive(
                    &drive.drive_id,
                    drive.mount_path.clone(),
                )
                .unwrap_or_else(|_| crate::types::ExtraDrive::default_mount_path(&drive.drive_id)),
                sub_path: drive.sub_path.clone(),
            });
        }
        Ok((rootfs_layers, attached_drives))
    }

    /// Publishes a disk image to its source registry when the policy asks
    /// for it, otherwise (or when the registry cannot take it) stores its
    /// local layers here.
    async fn store_disk_image(
        &mut self,
        exporter: Option<&AcrDiskImageExporter>,
        id: &SnapshotId,
        subject: DiskImageSubject,
        image_config_path: &Path,
        config: Option<SnapshotOciConfigInput<'_>>,
    ) -> RepositoryResult<Vec<OverlaybdLayerRef>> {
        let role = match subject {
            DiskImageSubject::Rootfs => LayerRole::Rootfs,
            DiskImageSubject::AttachedDrive { .. } => LayerRole::AttachedDrive,
        };
        let Some(exporter) = exporter else {
            return self.store_disk_layers(image_config_path, role, false).await;
        };
        self.cancel_early_uploads_for_image(image_config_path, role, "source_registry")?;
        match exporter
            .export(id, subject.clone(), image_config_path, config)
            .await
        {
            Ok(outcome) => {
                self.disk_publications.extend(outcome.publication);
                self.local_layers.extend(outcome.local_layers);
                Ok(outcome.layers)
            }
            Err(RepositoryError::Unsupported { feature }) => {
                let managed_url = self.managed_layers_repo_blob_url.as_deref().unwrap_or("");
                if fallback_would_mix_sources(image_config_path, managed_url)? {
                    return Err(RepositoryError::Unsupported {
                        feature: format!(
                            "source-registry export is unsupported for this remote-backed disk image: {feature}"
                        ),
                    });
                }
                info!(
                    snapshot_id = %id,
                    subject = subject.log_label(),
                    reason = %feature,
                    "falling back to managed disk image layers"
                );
                self.store_disk_layers(image_config_path, role, false).await
            }
            Err(error) => Err(error),
        }
    }

    /// Cancels any early upload registered for the local lowers of one disk
    /// image, removing its provisional object, so the caller falls back to the
    /// regular upload-after-capture path.
    fn cancel_early_uploads_for_image(
        &self,
        image_config_path: &Path,
        role: LayerRole,
        reason: &'static str,
    ) -> RepositoryResult<()> {
        let image_config = load_image_config(image_config_path, "overlaybd image config")?;
        for layer in image_config.lowers {
            if layer.file.is_empty() {
                continue;
            }
            let layer_path = Path::new(&layer.file);
            if let Some(upload) = crate::snapshot::early_upload::take_early_layer_upload(layer_path)
            {
                upload.cancel();
                crate::snapshot::early_upload::record_disk_upload_path(
                    role,
                    "post_capture",
                    reason,
                );
                info!(
                    role = ?role,
                    layer = %layer_path.display(),
                    reason,
                    "cancelling early disk layer upload; using the upload-after-capture path"
                );
            }
        }
        Ok(())
    }

    /// Stores every local lower of a disk image and references remote ones
    /// where they are.
    async fn store_disk_layers(
        &mut self,
        image_config_path: &Path,
        role: LayerRole,
        allow_descriptorless: bool,
    ) -> RepositoryResult<Vec<OverlaybdLayerRef>> {
        let image_config = load_image_config(image_config_path, "overlaybd image config")?;
        let mut layers = Vec::with_capacity(image_config.lowers.len());
        for (index, layer) in image_config.lowers.into_iter().enumerate() {
            if !layer.file.is_empty() {
                let layer_path = Path::new(&layer.file);
                let known = (!layer.digest.is_empty() && layer.size > 0).then(|| {
                    crate::digest::FileDigest {
                        size: layer.size,
                        sha256: layer.digest.clone(),
                    }
                });
                let descriptorless_allowed = allow_descriptorless
                    || crate::image::local_layer::rootfs_layer_is_runtime_generated_delta(
                        layer_path,
                    );
                let mut fallback_reason = "not_started";
                if let Some(upload) =
                    crate::snapshot::early_upload::take_early_layer_upload(layer_path)
                {
                    let dense_export_needed = known.is_none()
                        && descriptorless_allowed
                        && dense_export::should_dense_export_layer(layer_path);
                    if !matches!(self.compression, OverlaybdCompactOutput::Raw) {
                        upload.cancel();
                        fallback_reason = "publish_compression";
                        info!(
                            layer = %layer_path.display(),
                            role = ?role,
                            "publish compression is enabled; discarding the early disk layer upload"
                        );
                    } else if matches!(
                        self.image_storage,
                        SnapshotImageStoragePolicy::SourceRegistry
                    ) {
                        upload.cancel();
                        fallback_reason = "source_registry";
                        info!(
                            layer = %layer_path.display(),
                            role = ?role,
                            "source-registry publication discards the early disk layer upload"
                        );
                    } else if dense_export_needed {
                        upload.cancel();
                        fallback_reason = "dense_export";
                        info!(
                            layer = %layer_path.display(),
                            role = ?role,
                            "dense export replaces the early disk layer upload"
                        );
                    } else if known.is_none() && !descriptorless_allowed {
                        upload.cancel();
                        fallback_reason = "descriptor_required";
                        info!(
                            layer = %layer_path.display(),
                            role = ?role,
                            "local disk lower lacks a descriptor; discarding the early upload"
                        );
                    } else {
                        let canonical = canonicalize(layer_path)?;
                        let expectation = match &known {
                            Some(descriptor) => {
                                crate::repository::EarlyUploadExpectation::Known(descriptor.clone())
                            }
                            None if layer.digest.is_empty() && layer.size > 0 => {
                                crate::repository::EarlyUploadExpectation::Size(layer.size)
                            }
                            None => crate::repository::EarlyUploadExpectation::Unknown,
                        };
                        match upload.complete(expectation).await {
                            Ok(crate::repository::EarlyUploadOutcome::Stored(stored)) => {
                                crate::repository::validate_layer_file_size(
                                    &canonical,
                                    stored.digest.size,
                                )?;
                                let uuid = overlaybd_layer_uuid(&canonical);
                                let prepared = prepare_layer_upload_with(
                                    &canonical,
                                    self.compression,
                                    LayerDigestExpectation::Known(stored.digest.clone()),
                                    || self.repository.staging_file(),
                                )
                                .await?;
                                if stored.reused {
                                    self.layers_reused += 1;
                                    self.reused_digests.push(stored.digest.sha256.clone());
                                    debug!(
                                        digest = %stored.digest.sha256,
                                        role = ?role,
                                        "reusing managed disk layer stored during capture"
                                    );
                                } else {
                                    self.bytes_uploaded += stored.digest.size;
                                    self.layers_uploaded += 1;
                                }
                                self.local_layers.push(prepared);
                                crate::snapshot::early_upload::record_disk_upload_path(
                                    role,
                                    "during_capture",
                                    "none",
                                );
                                info!(
                                    layer = %layer_path.display(),
                                    role = ?role,
                                    digest = %stored.digest.sha256,
                                    size_bytes = stored.digest.size,
                                    reused = stored.reused,
                                    "disk layer stored from an upload started during capture"
                                );
                                let layer = ManagedLayer {
                                    digest: stored.digest.sha256,
                                    size: stored.digest.size,
                                    uuid,
                                };
                                self.remember_published(
                                    layer_file_id(&canonical, LayerExport::Direct)?,
                                    &layer,
                                );
                                layers.push(OverlaybdLayerRef::Managed(layer));
                                continue;
                            }
                            Ok(crate::repository::EarlyUploadOutcome::Fallback { reason }) => {
                                fallback_reason = reason;
                                info!(
                                    layer = %layer_path.display(),
                                    role = ?role,
                                    reason,
                                    "early disk layer upload unusable; uploading after capture"
                                );
                            }
                            Err(error) => {
                                crate::snapshot::early_upload::record_disk_upload_path(
                                    role,
                                    "post_capture",
                                    "validation_error",
                                );
                                return Err(error);
                            }
                        }
                    }
                }
                let managed = if let Some(descriptor) = known {
                    self.store_layer(layer_path, LayerDigestExpectation::Known(descriptor), role)
                        .await?
                } else if descriptorless_allowed {
                    self.store_descriptorless_layer(layer_path, role).await?
                } else {
                    return Err(RepositoryError::Unsupported {
                        feature: format!(
                            "local overlaybd lower layer {index} '{}' missing digest/size",
                            layer_path.display()
                        ),
                    });
                };
                crate::snapshot::early_upload::record_disk_upload_path(
                    role,
                    "post_capture",
                    fallback_reason,
                );
                layers.push(OverlaybdLayerRef::Managed(managed));
                continue;
            }
            let repo_blob_url = layer
                .effective_repo_blob_url(&image_config.repo_blob_url)
                .to_string();
            if repo_blob_url.is_empty() {
                return Err(RepositoryError::Unsupported {
                    feature: format!(
                        "overlaybd lower layer {index} without local file or repoBlobUrl"
                    ),
                });
            }
            let digest = if !layer.digest.is_empty() {
                layer.digest
            } else if !layer.target_digest.is_empty() {
                layer.target_digest
            } else {
                format!("external:{index}")
            };
            layers.push(OverlaybdLayerRef::External(ExternalLayer {
                digest,
                repo_blob_url,
                size: layer.size,
            }));
        }
        Ok(layers)
    }

    /// Stores every local memory lower. Remote lowers must already be layers
    /// of this repository. A pending capture digest lets the upload start
    /// before the digest is ready; the local config is completed with the
    /// resolved descriptor before this returns.
    async fn store_memory_layers(
        &mut self,
        image_config_path: &Path,
    ) -> RepositoryResult<Vec<ManagedLayer>> {
        let mut image_config = load_image_config(image_config_path, "mem image config")?;
        let lowers = image_config.lowers.clone();
        let mut layers = Vec::with_capacity(lowers.len());
        let mut config_changed = false;
        for (index, layer) in lowers.into_iter().enumerate() {
            if layer.file.is_empty() {
                let repo_blob_url = layer
                    .effective_repo_blob_url(&image_config.repo_blob_url)
                    .to_string();
                match self.managed_layers_repo_blob_url.as_deref() {
                    Some(managed_url) if !repo_blob_url.is_empty() => {
                        layers.push(memory_layer_from_remote_lower(
                            index,
                            layer,
                            &repo_blob_url,
                            managed_url,
                        )?);
                        continue;
                    }
                    _ => {
                        return Err(RepositoryError::Unsupported {
                            feature: format!("memory layer {index} without local file path"),
                        });
                    }
                }
            }
            let layer_path_buf = std::path::PathBuf::from(&layer.file);
            let layer_path = layer_path_buf.as_path();
            let known =
                (!layer.digest.is_empty() && layer.size > 0).then(|| crate::digest::FileDigest {
                    size: layer.size,
                    sha256: layer.digest.clone(),
                });
            let pending_marker = layer.digest.is_empty() && layer.size > 0;
            let mut fallback_reason = "not_started";
            if let Some(upload) = crate::snapshot::early_upload::take_early_layer_upload(layer_path)
            {
                if !matches!(self.compression, OverlaybdCompactOutput::Raw) {
                    upload.cancel();
                    fallback_reason = "publish_compression";
                    info!(
                        layer = %layer_path.display(),
                        "publish compression is enabled; discarding the early memory layer upload"
                    );
                } else {
                    let early_expectation = match &known {
                        Some(descriptor) => {
                            crate::repository::EarlyUploadExpectation::Known(descriptor.clone())
                        }
                        None if pending_marker => {
                            crate::repository::EarlyUploadExpectation::Size(layer.size)
                        }
                        None => crate::repository::EarlyUploadExpectation::Unknown,
                    };
                    match upload.complete(early_expectation).await {
                        Ok(crate::repository::EarlyUploadOutcome::Stored(stored)) => {
                            let canonical = canonicalize(layer_path)?;
                            crate::repository::validate_layer_file_size(
                                &canonical,
                                stored.digest.size,
                            )?;
                            let uuid = overlaybd_layer_uuid(&canonical);
                            let prepared = prepare_layer_upload_with(
                                &canonical,
                                self.compression,
                                LayerDigestExpectation::Known(stored.digest.clone()),
                                || self.repository.staging_file(),
                            )
                            .await?;
                            if stored.reused {
                                self.layers_reused += 1;
                                self.reused_digests.push(stored.digest.sha256.clone());
                                debug!(
                                    digest = %stored.digest.sha256,
                                    "reusing managed layer stored during capture"
                                );
                            } else {
                                self.bytes_uploaded += stored.digest.size;
                                self.layers_uploaded += 1;
                            }
                            self.local_layers.push(prepared);
                            if pending_marker {
                                image_config.lowers[index].digest = stored.digest.sha256.clone();
                                image_config.lowers[index].size = stored.digest.size;
                                config_changed = true;
                            }
                            crate::snapshot::early_upload::record_memory_upload_path(
                                "during_capture",
                                "none",
                            );
                            info!(
                                layer = %layer_path.display(),
                                digest = %stored.digest.sha256,
                                size_bytes = stored.digest.size,
                                reused = stored.reused,
                                "memory layer stored from an upload started during capture"
                            );
                            layers.push(ManagedLayer {
                                digest: stored.digest.sha256,
                                size: stored.digest.size,
                                uuid,
                            });
                            continue;
                        }
                        Ok(crate::repository::EarlyUploadOutcome::Fallback { reason }) => {
                            fallback_reason = reason;
                            info!(
                                layer = %layer_path.display(),
                                reason,
                                "early memory layer upload unusable; uploading after capture"
                            );
                        }
                        Err(error) => {
                            crate::snapshot::early_upload::record_memory_upload_path(
                                "post_capture",
                                "validation_error",
                            );
                            return Err(error);
                        }
                    }
                }
            }
            let mut pending_guard = None;
            let expectation = if let Some(descriptor) = known {
                LayerDigestExpectation::Known(descriptor)
            } else if pending_marker {
                match crate::snapshot::pending_capture::take_pending_capture_digest(layer_path) {
                    Some(digest) => {
                        pending_guard =
                            Some(crate::digest::PendingDigestGuard::new(digest.clone()));
                        LayerDigestExpectation::Pending {
                            digest,
                            size: Some(layer.size),
                            expected: None,
                        }
                    }
                    None => LayerDigestExpectation::Unknown,
                }
            } else {
                LayerDigestExpectation::Unknown
            };
            let stored_layer = self
                .store_layer(layer_path, expectation, LayerRole::Memory)
                .await?;
            if pending_marker {
                let raw_descriptor = match pending_guard {
                    Some(guard) => {
                        let descriptor = guard.pending().resolve().await.map_err(|error| {
                            RepositoryError::backend(
                                format!(
                                    "await capture digest for memory layer '{}'",
                                    layer_path.display()
                                ),
                                error,
                            )
                        })?;
                        drop(guard.disarm());
                        descriptor
                    }
                    None => {
                        if matches!(self.compression, OverlaybdCompactOutput::Raw) {
                            crate::digest::FileDigest {
                                size: stored_layer.size,
                                sha256: stored_layer.digest.clone(),
                            }
                        } else {
                            let path_for_hash = layer_path_buf.clone();
                            tokio::task::spawn_blocking(move || {
                                crate::digest::FileDigest::describe_blocking(&path_for_hash)
                            })
                            .await
                            .map_err(|error| {
                                RepositoryError::backend("join memory layer digest task", error)
                            })?
                            .map_err(|error| {
                                RepositoryError::backend(
                                    format!("describe memory layer '{}'", layer_path.display()),
                                    error,
                                )
                            })?
                        }
                    }
                };
                image_config.lowers[index].digest = raw_descriptor.sha256;
                image_config.lowers[index].size = raw_descriptor.size;
                config_changed = true;
            }
            crate::snapshot::early_upload::record_memory_upload_path(
                "post_capture",
                fallback_reason,
            );
            layers.push(stored_layer);
        }
        if config_changed {
            crate::snapshot::pending_capture::write_mem_image_config(
                image_config_path,
                &image_config,
            )
            .map_err(|error| {
                RepositoryError::backend(
                    format!(
                        "write completed mem image config '{}'",
                        image_config_path.display()
                    ),
                    error,
                )
            })?;
        }
        Ok(layers)
    }

    async fn store_descriptorless_layer(
        &mut self,
        source: &Path,
        role: LayerRole,
    ) -> RepositoryResult<ManagedLayer> {
        let canonical = canonicalize(source)?;
        if !dense_export::should_dense_export_layer(&canonical) {
            return self
                .store_layer(&canonical, LayerDigestExpectation::Unknown, role)
                .await;
        }
        let file = layer_file_id(&canonical, LayerExport::Dense)?;
        if let Some(layer) = self.reuse_published(&file, role).await? {
            return Ok(layer);
        }
        // Staged where the repository stores it without another copy.
        let dense_temp = self.repository.staging_file()?;
        let descriptor = write_dense_overlaybd_layer_to_file(&canonical, dense_temp.path())
            .await
            .map_err(|error| {
                RepositoryError::backend(
                    format!(
                        "dense-export sparse overlaybd layer '{}'",
                        canonical.display()
                    ),
                    error,
                )
            })?;
        let mut upload = prepare_layer_upload_with(
            dense_temp.path(),
            self.compression,
            LayerDigestExpectation::Known(crate::digest::FileDigest {
                size: descriptor.size,
                sha256: descriptor.digest.clone(),
            }),
            || self.repository.staging_file(),
        )
        .await?;
        upload.retain_source(dense_temp);
        // Dense-exported layers never carry a layer uuid, recontainerized or not.
        let layer = self.put_prepared(upload, None, role).await?;
        self.remember_published(file, &layer);
        Ok(layer)
    }

    /// Stores one local layer. A capture-side descriptor (known or pending) is
    /// trusted after a cheap size check and the upload does not hash the file
    /// again; without a descriptor the repository hashes while uploading.
    async fn store_layer(
        &mut self,
        source: &Path,
        expectation: LayerDigestExpectation,
        role: LayerRole,
    ) -> RepositoryResult<ManagedLayer> {
        let canonical = canonicalize(source)?;
        if let Some(expected_size) = expectation.expected_size() {
            crate::repository::validate_layer_file_size(&canonical, expected_size)?;
        }
        if let Some(descriptor) = expectation.known_descriptor() {
            // Only in raw mode does the stored bytes' digest equal the capture
            // descriptor: with publish compression the prepared digest differs,
            // so a raw-digest hit must never be read as "already stored". The
            // compressed duplicate is caught after preparation instead.
            if matches!(self.compression, OverlaybdCompactOutput::Raw)
                && self.layer_is_present(&descriptor.sha256, role).await?
            {
                self.layers_reused += 1;
                self.reused_digests.push(descriptor.sha256.clone());
                debug!(
                    digest = %descriptor.sha256,
                    role = ?role,
                    "reusing managed layer already stored in the repository"
                );
                return Ok(ManagedLayer {
                    digest: descriptor.sha256.clone(),
                    size: descriptor.size,
                    uuid: None,
                });
            }
        }
        let file = layer_file_id(&canonical, LayerExport::Direct)?;
        if let Some(layer) = self.reuse_published(&file, role).await? {
            return Ok(layer);
        }
        // Recontainerizing changes the bytes, so `prepare_layer_upload_with`
        // re-hashes its output instead of trusting the descriptor.
        let upload = prepare_layer_upload_with(&canonical, self.compression, expectation, || {
            self.repository.staging_file()
        })
        .await?;
        let uuid = overlaybd_layer_uuid(upload.path());
        let layer = self.put_prepared(upload, uuid, role).await?;
        self.remember_published(file, &layer);
        Ok(layer)
    }

    /// The layer an earlier publication stored for this very file, as long as
    /// the repository still holds it. Skips the compression that would only
    /// rediscover its digest; no upload is prepared, so P2P gets no copy of it.
    async fn reuse_published(
        &mut self,
        file: &LayerFileId,
        role: LayerRole,
    ) -> RepositoryResult<Option<ManagedLayer>> {
        let Some(layer) = PublishedLayers::shared().get(file, self.compression) else {
            return Ok(None);
        };
        if !self.layer_is_present(&layer.digest, role).await? {
            return Ok(None);
        }
        self.layers_reused += 1;
        self.reused_digests.push(layer.digest.clone());
        debug!(
            digest = %layer.digest,
            role = ?role,
            "reusing managed layer published from the same local file"
        );
        Ok(Some(layer))
    }

    /// Raw layers are remembered too: a sealed disk layer has no capture
    /// descriptor to be recognized by.
    fn remember_published(&self, file: LayerFileId, layer: &ManagedLayer) {
        PublishedLayers::shared().remember(file, self.compression, layer.clone());
    }

    /// The layer's digest and size describe exactly the prepared (possibly
    /// recontainerized) bytes.
    async fn put_prepared(
        &mut self,
        mut upload: PreparedLayerUpload,
        uuid: Option<String>,
        role: LayerRole,
    ) -> RepositoryResult<ManagedLayer> {
        let expected = upload.descriptor();
        // The prepared digest may already exist even though the raw digest did
        // not: two raw layers can compress to identical zfile bytes, and a
        // paused generation republished under a new snapshot id reuses every
        // layer. Skip the upload, count it as reused, and keep the prepared
        // file so post-commit P2P publication can still copy it.
        if let Some(descriptor) = expected.as_ref() {
            if self.layer_is_present(&descriptor.sha256, role).await? {
                self.layers_reused += 1;
                self.reused_digests.push(descriptor.sha256.clone());
                debug!(
                    digest = %descriptor.sha256,
                    role = ?role,
                    "reusing prepared managed layer already stored in the repository"
                );
                self.local_layers.push(upload);
                return Ok(ManagedLayer {
                    digest: descriptor.sha256.clone(),
                    size: descriptor.size,
                    uuid,
                });
            }
        }
        let expectation = upload.expectation();
        let stored = self
            .repository
            .put_layer_file(role, upload.path(), expectation)
            .await?;
        if let Some(descriptor) = expected.as_ref() {
            crate::repository::validate_expected_layer_descriptor(
                upload.path(),
                &stored.digest,
                &descriptor.sha256,
                descriptor.size,
            )?;
        }
        upload.set_descriptor(stored.digest.clone());
        let layer = ManagedLayer {
            digest: stored.digest.sha256.clone(),
            size: stored.digest.size,
            uuid,
        };
        if stored.reused {
            self.layers_reused += 1;
            self.reused_digests.push(layer.digest.clone());
            debug!(
                digest = %layer.digest,
                role = ?role,
                "reusing managed layer already stored in the repository"
            );
        } else {
            self.bytes_uploaded += layer.size;
            self.layers_uploaded += 1;
        }
        self.local_layers.push(upload);
        Ok(layer)
    }
}

fn layer_file_id(source: &Path, export: LayerExport) -> RepositoryResult<LayerFileId> {
    std::fs::metadata(source)
        .map(|file| LayerFileId::new(&file, export))
        .map_err(|error| {
            RepositoryError::backend(
                format!("read managed layer metadata '{}'", source.display()),
                error,
            )
        })
}

fn canonicalize(source: &Path) -> RepositoryResult<std::path::PathBuf> {
    std::fs::canonicalize(source).map_err(|error| {
        RepositoryError::backend(
            format!("canonicalize managed layer '{}'", source.display()),
            error,
        )
    })
}

fn load_image_config(path: &Path, what: &str) -> RepositoryResult<overlaybd::config::ImageConfig> {
    load_overlaybd_image_config(path).map_err(|error| {
        RepositoryError::backend(format!("load {what} '{}'", path.display()), error)
    })
}

/// Fails before anything is stored when an image config cannot be read.
fn validate_image_configs(manifest: &SandboxSnapshotManifest) -> RepositoryResult<()> {
    let validate = |path: &Path, what: &str, suffix: String| {
        load_overlaybd_image_config(path)
            .map(drop)
            .map_err(|error| {
                RepositoryError::backend(
                    format!("validate {what} image config '{}'{suffix}", path.display()),
                    error,
                )
            })
    };
    validate(&manifest.rootfs.image_config_path, "rootfs", String::new())?;
    validate(&manifest.memory.image_config_path, "memory", String::new())?;
    for drive in &manifest.attached_drives {
        validate(
            &drive.image_config_path,
            "drive",
            format!(" for drive '{}'", drive.drive_id),
        )?;
    }
    Ok(())
}

fn overlaybd_layer_uuid(source: &Path) -> Option<String> {
    read_overlaybd_layer_uuid(source)
        .ok()
        .filter(|uuid| !uuid.is_nil())
        .map(|uuid| uuid.to_string())
}

fn same_repo_blob_url(left: &str, right: &str) -> bool {
    !left.is_empty() && left.trim_end_matches('/') == right.trim_end_matches('/')
}

fn memory_layer_from_remote_lower(
    index: usize,
    layer: LayerConfig,
    repo_blob_url: &str,
    managed_layers_repo_blob_url: &str,
) -> RepositoryResult<ManagedLayer> {
    if !same_repo_blob_url(repo_blob_url, managed_layers_repo_blob_url) {
        return Err(RepositoryError::Unsupported {
            feature: format!("memory layer {index} uses a repoBlobUrl outside this repository"),
        });
    }
    let digest = if !layer.digest.is_empty() {
        layer.digest
    } else if !layer.target_digest.is_empty() {
        layer.target_digest
    } else {
        return Err(RepositoryError::Unsupported {
            feature: format!("memory layer {index} without digest"),
        });
    };
    Ok(ManagedLayer {
        digest,
        size: layer.size,
        uuid: None,
    })
}

/// Storing a source-registry image's local lowers here would leave its other
/// lowers in a different registry.
fn fallback_would_mix_sources(
    image_config_path: &Path,
    managed_layers_repo_blob_url: &str,
) -> RepositoryResult<bool> {
    let image_config = load_image_config(image_config_path, "overlaybd image config")?;
    Ok(image_config.lowers.iter().any(|layer| {
        layer.file.is_empty()
            && !same_repo_blob_url(
                layer.effective_repo_blob_url(&image_config.repo_blob_url),
                managed_layers_repo_blob_url,
            )
    }))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::snapshot::mock::MockRepository;

    fn write_test_image(path: &Path, value: serde_json::Value) {
        std::fs::write(
            path,
            serde_json::to_vec_pretty(&value).expect("serialize image config"),
        )
        .expect("write image config");
    }

    #[test]
    fn default_policy_stores_raw_layers_as_managed_layers() {
        let store = LayerStore::new(&MockRepository);
        assert_eq!(store.compression, OverlaybdCompactOutput::Raw);
        assert_eq!(
            store.image_storage,
            SnapshotImageStoragePolicy::ObjectStorage
        );
        assert_eq!(store.managed_layers_repo_blob_url, None);
    }

    #[tokio::test]
    async fn derives_external_layers_from_layer_repo_blob_urls() {
        let temp = tempfile::tempdir().expect("tempdir");
        let image = temp.path().join("image.json");
        write_test_image(
            &image,
            json!({
                "repoBlobUrl": "",
                "lowers": [
                    {
                        "digest": "sha256:base",
                        "size": 4096,
                        "repoBlobUrl": "https://registry.example/v2/ns/image/blobs"
                    },
                    {
                        "digest": "sha256:delta",
                        "size": 8192,
                        "repoBlobUrl": "s3://bucket/prefix/managed-layers"
                    }
                ],
                "upper": {},
                "resultFile": "",
                "download": {}
            }),
        );

        // Remote lowers are referenced, never stored.
        let layers = LayerStore::new(&MockRepository)
            .store_disk_layers(&image, LayerRole::Rootfs, false)
            .await
            .expect("derive layers");

        assert_eq!(
            layers,
            vec![
                OverlaybdLayerRef::External(ExternalLayer {
                    digest: "sha256:base".to_string(),
                    repo_blob_url: "https://registry.example/v2/ns/image/blobs".to_string(),
                    size: 4096,
                }),
                OverlaybdLayerRef::External(ExternalLayer {
                    digest: "sha256:delta".to_string(),
                    repo_blob_url: "s3://bucket/prefix/managed-layers".to_string(),
                    size: 8192,
                }),
            ]
        );
    }

    #[test]
    fn preflight_rejects_invalid_memory_image_config() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs_image_config = temp.path().join("rootfs-image.json");
        let memory_image_config = temp.path().join("mem-image.json");

        write_test_image(
            &rootfs_image_config,
            json!({
                "lowers": [
                    { "file": "rootfs.commit" }
                ],
                "upper": {},
                "resultFile": "",
                "download": {}
            }),
        );
        write_test_image(
            &memory_image_config,
            json!({
                "lowers": [
                    { "digest": "sha256:parent", "size": 4096 }
                ],
                "upper": {},
                "resultFile": "",
                "download": {}
            }),
        );

        let mut manifest = SandboxSnapshotManifest::for_test(1024, &[]);
        manifest.rootfs.image_config_path = rootfs_image_config;
        manifest.memory.image_config_path = memory_image_config;

        let err = validate_image_configs(&manifest)
            .expect_err("missing memory repoBlobUrl should fail preflight");
        assert!(err.to_string().contains("validate memory image config"));
    }

    #[test]
    fn detects_source_registry_fallback_source_mixing() {
        let temp = tempfile::tempdir().expect("tempdir");
        let source_registry_image = temp.path().join("source-image.json");
        write_test_image(
            &source_registry_image,
            json!({
                "repoBlobUrl": "https://registry.example/v2/ns/image/blobs",
                "lowers": [
                    { "digest": "sha256:base", "size": 4096 },
                    { "file": "snapshot.commit", "digest": "sha256:delta", "size": 5 }
                ],
                "upper": {},
                "resultFile": "",
                "download": {}
            }),
        );
        assert!(fallback_would_mix_sources(
            &source_registry_image,
            "s3://bucket/prefix/managed-layers"
        )
        .unwrap());

        let oss_image = temp.path().join("oss-image.json");
        write_test_image(
            &oss_image,
            json!({
                "repoBlobUrl": "s3://bucket/prefix/managed-layers",
                "lowers": [
                    { "digest": "sha256:base", "size": 4096 },
                    { "file": "snapshot.commit", "digest": "sha256:delta", "size": 5 }
                ],
                "upper": {},
                "resultFile": "",
                "download": {}
            }),
        );
        assert!(
            !fallback_would_mix_sources(&oss_image, "s3://bucket/prefix/managed-layers").unwrap()
        );

        let layer_level_image = temp.path().join("layer-level-image.json");
        write_test_image(
            &layer_level_image,
            json!({
                "repoBlobUrl": "",
                "lowers": [
                    {
                        "digest": "sha256:base",
                        "size": 4096,
                        "repoBlobUrl": "https://registry.example/v2/ns/image/blobs"
                    },
                    { "file": "snapshot.commit", "digest": "sha256:delta", "size": 5 }
                ],
                "upper": {},
                "resultFile": "",
                "download": {}
            }),
        );
        assert!(fallback_would_mix_sources(
            &layer_level_image,
            "s3://bucket/prefix/managed-layers"
        )
        .unwrap());
    }
}

#[cfg(test)]
mod posix_tests;

#[cfg(test)]
mod concurrency_tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use overlaybd::backend::local::LocalFile;
    use overlaybd::index_file::LSMTFile;
    use overlaybd::virtual_file::VirtualFile;
    use tempfile::NamedTempFile;
    use tokio::sync::{Barrier, Notify};

    use super::*;
    use crate::repository::backends::PosixFsRepository;
    use crate::repository::{BlobBody, BlobKey, PublishPolicy, RepositoryResult};
    use crate::snapshot::mock::write_mock_built_artifacts;
    use crate::snapshot::SnapshotId;

    struct CoordinatedRepository {
        inner: PosixFsRepository,
        barrier: Arc<Barrier>,
        fail_memory: bool,
        rootfs_started: Notify,
        roles_started: Mutex<Vec<LayerRole>>,
        rootfs_dropped: AtomicBool,
        cleanup_calls: AtomicUsize,
    }

    impl CoordinatedRepository {
        fn new(inner: PosixFsRepository, fail_memory: bool) -> Self {
            Self {
                inner,
                barrier: Arc::new(Barrier::new(2)),
                fail_memory,
                rootfs_started: Notify::new(),
                roles_started: Mutex::new(Vec::new()),
                rootfs_dropped: AtomicBool::new(false),
                cleanup_calls: AtomicUsize::new(0),
            }
        }
    }

    struct DropFlag<'a>(&'a AtomicBool);

    impl Drop for DropFlag<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl Repository for CoordinatedRepository {
        fn publish_policy(&self) -> PublishPolicy {
            self.inner.publish_policy()
        }

        fn managed_layers_repo_blob_url(&self) -> Option<String> {
            self.inner.managed_layers_repo_blob_url()
        }

        async fn put_blob(&self, key: &BlobKey, body: BlobBody<'_>) -> RepositoryResult<()> {
            self.inner.put_blob(key, body).await
        }

        async fn has_blob(&self, key: &BlobKey) -> RepositoryResult<bool> {
            self.inner.has_blob(key).await
        }

        fn staging_file(&self) -> RepositoryResult<NamedTempFile> {
            self.inner.staging_file()
        }

        async fn delete_snapshot_blobs(&self, id: &SnapshotId) -> RepositoryResult<()> {
            self.cleanup_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.delete_snapshot_blobs(id).await
        }

        async fn put_layer_file(
            &self,
            role: LayerRole,
            source: &Path,
            expected: LayerDigestExpectation,
        ) -> RepositoryResult<crate::repository::StoredLayerFile> {
            self.roles_started.lock().unwrap().push(role);
            if self.fail_memory && role == LayerRole::Rootfs {
                let _drop_flag = DropFlag(&self.rootfs_dropped);
                self.rootfs_started.notify_one();
                std::future::pending::<()>().await;
                unreachable!("pending future never completes");
            }
            if self.fail_memory && role == LayerRole::Memory {
                self.rootfs_started.notified().await;
                return Err(RepositoryError::backend(
                    "injected memory upload failure",
                    anyhow::anyhow!("injected memory upload failure"),
                ));
            }
            self.barrier.wait().await;
            self.inner.put_layer_file(role, source, expected).await
        }
    }

    fn metadata(id: &SnapshotId) -> SnapshotPublishMetadata {
        SnapshotPublishMetadata {
            id: id.clone(),
            ..SnapshotPublishMetadata::mock()
        }
    }

    async fn write_real_layers(root: &Path) -> SandboxSnapshotManifest {
        std::fs::create_dir_all(root).expect("create local dir");
        let (_, _, manifest) = write_mock_built_artifacts(root).expect("mock built artifacts");
        for (name, byte) in [("rootfs-raw.commit", 0x11u8), ("mem-raw.commit", 0x22u8)] {
            let path = root.join(name);
            let data = Arc::new(LocalFile::new(&path).expect("create layer data"));
            let layer = LSMTFile::create(data, None, 2 * 4096, true)
                .await
                .expect("create layer");
            layer.write_at(0, &[byte; 4096]).await.expect("write page");
            layer.close_seal().await.expect("seal layer");
        }
        let rootfs = root.join("rootfs-raw.commit");
        let memory = root.join("mem-raw.commit");
        let rootfs_descriptor = crate::digest::FileDigest::describe_blocking(&rootfs).unwrap();
        let memory_descriptor = crate::digest::FileDigest::describe_blocking(&memory).unwrap();
        std::fs::write(
            &manifest.rootfs.image_config_path,
            serde_json::to_vec(&serde_json::json!({
                "lowers": [{
                    "file": rootfs.display().to_string(),
                    "digest": rootfs_descriptor.sha256,
                    "size": rootfs_descriptor.size,
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            &manifest.memory.image_config_path,
            serde_json::to_vec(&serde_json::json!({
                "lowers": [{
                    "file": memory.display().to_string(),
                    "digest": memory_descriptor.sha256,
                    "size": memory_descriptor.size,
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        manifest
    }

    #[tokio::test]
    async fn store_snapshot_runs_disk_and_memory_uploads_in_parallel() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let repository = CoordinatedRepository::new(
            PosixFsRepository::new(tempdir.path().join("repository")),
            false,
        );
        let manifest = write_real_layers(&tempdir.path().join("local")).await;

        let built = tokio::time::timeout(
            Duration::from_secs(10),
            store_snapshot(&repository, &metadata(&SnapshotId::generate()), &manifest),
        )
        .await
        .expect("disk and memory legs must enter upload concurrently")
        .expect("store snapshot");

        assert_eq!(built.rootfs_layers.len(), 1);
        assert_eq!(built.memory_layers.len(), 1);
        let roles = repository.roles_started.lock().unwrap().clone();
        assert!(roles.contains(&LayerRole::Rootfs), "{roles:?}");
        assert!(roles.contains(&LayerRole::Memory), "{roles:?}");
    }

    #[tokio::test]
    async fn store_snapshot_error_in_memory_cancels_disk_leg_and_cleans_snapshot() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let repository = CoordinatedRepository::new(
            PosixFsRepository::new(tempdir.path().join("repository")),
            true,
        );
        let manifest = write_real_layers(&tempdir.path().join("local")).await;

        let error = tokio::time::timeout(
            Duration::from_secs(10),
            store_snapshot(&repository, &metadata(&SnapshotId::generate()), &manifest),
        )
        .await
        .expect("an error in one leg must return promptly")
        .expect_err("memory leg fails");
        assert!(
            error.to_string().contains("injected memory upload failure"),
            "{error:?}"
        );
        assert!(
            repository.rootfs_dropped.load(Ordering::SeqCst),
            "the disk leg future must be cancelled when the memory leg fails"
        );
        assert_eq!(
            repository.cleanup_calls.load(Ordering::SeqCst),
            1,
            "snapshot files must be rolled back on failure"
        );
        let roles = repository.roles_started.lock().unwrap().clone();
        assert!(roles.contains(&LayerRole::Rootfs), "{roles:?}");
        assert!(roles.contains(&LayerRole::Memory), "{roles:?}");
    }
}
