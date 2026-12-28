use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, TryStreamExt};
use object_store_operator::{
    build_object_store_operator, gcs_object_key, gcs_object_key_decode, run_with_refresh,
    AddressingStyle, CachedCredentialSource, CredentialSource, GcsAuth, ObjectStoreOperatorConfig,
    ObjectStoreOperatorError, ObjectStoreService, OperatorWithCredential,
};
use opendal::{Error as OpenDalError, ErrorKind as OpenDalErrorKind, Operator};
use overlaybd::backend::oss::upload_file_streaming;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;
use tracing::{info, warn};
use url::Url;

use crate::digest::{
    spawn_following_file_stream, streaming_pending_digest, FileDigest, FollowerSignal,
    PendingDigest, PendingDigestWriter, SequentialSha256, DIGEST_BUFFER_SIZE,
};
use crate::prometheus::MetricGuard;
use crate::repository::staging_layer_key;
use crate::repository::{
    BlobKey, EarlyUploadExpectation, EarlyUploadHandle, EarlyUploadOutcome, GrowingLayerFile,
    InFlightLayerUpload, RepositoryError, RepositoryResult,
};

/// Multipart part size for streaming file uploads. S3/OSS caps a multipart
/// upload at 10,000 parts, so this bounds the largest uploadable object
/// (~625 GiB at 64 MiB). Must be passed explicitly to opendal via
/// `writer_with().chunk()`: without it opendal falls back to the service's
/// minimum multipart part size (5 MiB), capping uploads at ~50 GiB.
///
/// Note the memory cost, which is `(2 * UPLOAD_CONCURRENCY + 2) * CHUNK_SIZE`
/// rather than the product of the two — **measured at 1040 MiB for these
/// figures**. See `overlaybd::backend::oss::upload_file_streaming` for why.
/// Deliberately left as it was when the upload loop moved there: shrinking it
/// would also shrink the largest uploadable object.
const CHUNK_SIZE: usize = 64 * 1024 * 1024;
/// Number of multipart parts uploaded concurrently per file. A single
/// sequential stream tops out at roughly 100 MB/s to the OSS internal
/// endpoint; concurrent parts multiply effective throughput.
const UPLOAD_CONCURRENCY: usize = 8;
const OSS_OPERATION_DURATION: &str = "agentenv_snapshot_oss_operation_duration_seconds";
/// The longest one attempt of [`OssClient::put_bytes_before`] or
/// [`OssClient::delete_before`] takes.
pub(super) const WRITE_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(4);

/// Snapshot artifacts uploaded to OSS. Used as the `artifact` label on upload
/// metrics and in upload completion logs so memory layers can be told apart
/// from rootfs/attached-drive layers.
#[derive(Clone, Copy, Debug)]
pub(crate) enum OssUploadArtifact {
    RootfsLayer,
    AttachedDriveLayer,
    MemoryLayer,
    VmState,
    FirecrackerManifest,
    StartupPack,
    CatalogRecord,
    BuildLog,
    Alias,
}

impl OssUploadArtifact {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::RootfsLayer => "rootfs_layer",
            Self::AttachedDriveLayer => "attached_drive_layer",
            Self::MemoryLayer => "memory_layer",
            Self::VmState => "vm_state",
            Self::FirecrackerManifest => "manifest",
            Self::StartupPack => "startup_pack",
            Self::CatalogRecord => "record",
            Self::BuildLog => "build_log",
            Self::Alias => "alias",
        }
    }
}

/// One object a recursive listing returned, before its key is made relative to
/// the configured backend prefix.
#[derive(Clone, Debug)]
pub(crate) struct OssListedObject {
    pub(crate) key: String,
    pub(crate) bytes: u64,
    pub(crate) last_modified: Option<SystemTime>,
}

/// How writers of one shared document exclude each other, which depends on
/// what the object store can do in a single request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DocumentLocking {
    /// The store replaces an object only if its ETag is unchanged (S3 and
    /// compatible stores, MinIO among them), so no lock is needed.
    IfMatch,
    /// The store appends to an object only at its current length (Alibaba OSS);
    /// see the `lease` module.
    AppendLease,
    /// The store can only create an object that is absent (Google Cloud
    /// Storage); see the `epoch_lease` module.
    CreateOnlyLease,
}

impl DocumentLocking {
    /// Whether writers must hold a lease to write a document.
    pub(crate) fn needs_lease(self) -> bool {
        !matches!(self, Self::IfMatch)
    }
}

/// An operator configuration and the operator last built from it.
#[derive(Clone, Debug)]
struct CachedOperator {
    config: ObjectStoreOperatorConfig,
    operator: Arc<RwLock<Option<OperatorWithCredential>>>,
}

impl CachedOperator {
    fn new(config: ObjectStoreOperatorConfig) -> Self {
        Self {
            config,
            operator: Arc::new(RwLock::new(None)),
        }
    }
}

/// Thin wrapper around the OSS client used by the repository and resolver.
#[derive(Clone, Debug)]
pub(crate) struct OssClient {
    operator_config: ObjectStoreOperatorConfig,
    prefix: String,
    /// `None` on stores that authenticate without access keys (Google Cloud
    /// Storage resolves and refreshes its own tokens).
    credentials: Option<Arc<CachedCredentialSource>>,
    locking: DocumentLocking,
    cached_operator: Arc<RwLock<Option<OperatorWithCredential>>>,
    /// Writes in one attempt of at most [`WRITE_ATTEMPT_TIMEOUT`].
    single_attempt: CachedOperator,
    /// Alibaba OSS's native API, which appends to objects. `None` on other
    /// stores.
    native_oss: Option<CachedOperator>,
}

impl OssClient {
    pub(crate) fn new(
        bucket: String,
        endpoint: String,
        region: String,
        prefix: String,
        credential_source: CredentialSource,
        addressing_override: Option<AddressingStyle>,
    ) -> Result<Self> {
        // Detection also validates the endpoint URL, so it always runs; an
        // explicit config override then wins over the detected style.
        let detected_style = detect_addressing_style(&endpoint, &bucket)?;
        let addressing_style = addressing_override.unwrap_or(detected_style);
        let native_oss = aliyun_service_endpoint(&endpoint, &bucket)?.map(|endpoint| {
            CachedOperator::new(ObjectStoreOperatorConfig {
                service: ObjectStoreService::AliyunOss,
                addressing_style: AddressingStyle::Virtual,
                gcs_auth: GcsAuth::default(),
                bucket: bucket.clone(),
                endpoint,
                region: region.clone(),
                timeout: None,
                max_retries: None,
            })
        });
        let operator_config = ObjectStoreOperatorConfig {
            service: ObjectStoreService::S3,
            addressing_style,
            gcs_auth: GcsAuth::default(),
            bucket,
            endpoint,
            region,
            timeout: None,
            max_retries: None,
        };
        let locking = if native_oss.is_some() {
            DocumentLocking::AppendLease
        } else {
            DocumentLocking::IfMatch
        };
        Ok(Self::assemble(
            operator_config,
            prefix,
            Some(Arc::new(CachedCredentialSource::new(credential_source))),
            locking,
            native_oss,
        ))
    }

    /// A client for a Google Cloud Storage bucket. `endpoint` is empty except
    /// for emulators.
    pub(crate) fn new_gcs(bucket: String, endpoint: String, prefix: String, auth: GcsAuth) -> Self {
        let operator_config = ObjectStoreOperatorConfig {
            service: ObjectStoreService::Gcs,
            addressing_style: AddressingStyle::Path,
            gcs_auth: auth,
            bucket,
            endpoint,
            region: String::new(),
            timeout: None,
            max_retries: None,
        };
        Self::assemble(
            operator_config,
            prefix,
            None,
            DocumentLocking::CreateOnlyLease,
            None,
        )
    }

    fn assemble(
        operator_config: ObjectStoreOperatorConfig,
        prefix: String,
        credentials: Option<Arc<CachedCredentialSource>>,
        locking: DocumentLocking,
        native_oss: Option<CachedOperator>,
    ) -> Self {
        let single_attempt = CachedOperator::new(ObjectStoreOperatorConfig {
            timeout: Some(WRITE_ATTEMPT_TIMEOUT),
            max_retries: Some(0),
            ..operator_config.clone()
        });
        Self {
            operator_config,
            prefix,
            credentials,
            locking,
            cached_operator: Arc::new(RwLock::new(None)),
            single_attempt,
            native_oss,
        }
    }

    /// How writers of one document exclude each other on this store.
    pub(crate) fn document_locking(&self) -> DocumentLocking {
        self.locking
    }

    /// The repository-relative `key` under the configured prefix, as the
    /// store names it.
    fn full_key(&self, key: &str) -> String {
        self.wire(&self.unwired_full_key(key))
    }

    fn unwired_full_key(&self, key: &str) -> String {
        if self.prefix.is_empty() {
            key.to_string()
        } else {
            format!("{}/{}", self.prefix, key)
        }
    }

    /// `name` as the store spells it. GCS object names are restricted to
    /// characters OpenDAL encodes consistently; see [`gcs_object_key`].
    fn wire(&self, name: &str) -> String {
        match self.operator_config.service {
            ObjectStoreService::Gcs => gcs_object_key(name),
            ObjectStoreService::S3 | ObjectStoreService::AliyunOss => name.to_string(),
        }
    }

    /// Store object names as repository-relative keys: the inverse of
    /// [`Self::full_key`].
    fn relative_keys(&self, keys: Vec<String>) -> Vec<String> {
        let strip = (!self.prefix.is_empty()).then(|| format!("{}/", self.wire(&self.prefix)));
        keys.into_iter()
            .map(|key| {
                let relative = strip
                    .as_deref()
                    .and_then(|strip| key.strip_prefix(strip))
                    .unwrap_or(&key);
                match self.operator_config.service {
                    ObjectStoreService::Gcs => gcs_object_key_decode(relative),
                    ObjectStoreService::S3 | ObjectStoreService::AliyunOss => relative.to_string(),
                }
            })
            .collect()
    }

    /// The URL overlaybd reads an object or prefix from: `s3://` for S3-
    /// compatible stores, including Alibaba OSS, and `gs://` for Google Cloud
    /// Storage.
    pub(crate) fn object_url(&self, key: &str) -> String {
        let scheme = match self.operator_config.service {
            ObjectStoreService::Gcs => "gs",
            ObjectStoreService::S3 | ObjectStoreService::AliyunOss => "s3",
        };
        // overlaybd maps the name to the store's spelling itself.
        format!(
            "{scheme}://{}/{}",
            self.operator_config.bucket,
            self.unwired_full_key(key)
        )
    }

    /// Test entry point: runs the full staging, digest, copy and cleanup flow
    /// on a caller-provided reader against this client's operator.
    #[cfg(test)]
    pub(crate) async fn put_layer_file_from_reader<R>(
        &self,
        reader: R,
        artifact: OssUploadArtifact,
        expected: Option<(&str, u64)>,
        part_size: usize,
        concurrency: usize,
    ) -> RepositoryResult<(FileDigest, bool)>
    where
        R: AsyncRead + Unpin + Send + 'static,
    {
        let token = uuid::Uuid::now_v7().to_string();
        let staging_key = staging_layer_key(&token);
        let staging_key_for_upload = self.full_key(&staging_key);
        let upload = async move {
            let current = self
                .ensure_fresh_operator(&self.operator_config, &self.cached_operator)
                .await
                .map_err(|error| RepositoryError::backend("build oss operator", error))?;
            match expected {
                Some((digest, size)) => {
                    let streamed = upload_reader_stream(
                        current.operator(),
                        &staging_key_for_upload,
                        reader,
                        part_size,
                        concurrency,
                    )
                    .await
                    .map_err(|error| RepositoryError::backend("upload layer staging", error))?;
                    if streamed != size {
                        return Err(RepositoryError::Backend {
                            message: format!(
                                "managed layer descriptor size mismatch: descriptor says {size}, upload has {streamed}"
                            ),
                            source: None,
                        });
                    }
                    Ok(FileDigest {
                        size,
                        sha256: digest.to_owned(),
                    })
                }
                None => upload_reader_with_digest_off_executor(
                    current.operator(),
                    &staging_key_for_upload,
                    reader,
                    part_size,
                    concurrency,
                )
                .await
                .map_err(|error| RepositoryError::backend("upload layer staging", error)),
            }
        };
        self.put_staged_layer(staging_key, upload, artifact).await
    }

    /// Read a small object entirely into memory.
    pub(crate) async fn get_bytes(&self, key: &str) -> Result<Bytes> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "get_bytes");
        let result = self
            .run_with_key(key, |operator, key| async move {
                operator.read(&key).await.map(|buffer| buffer.to_bytes())
            })
            .await
            .with_context(|| format!("oss get '{key}'"));
        metric.finish(&result);
        result
    }

    /// Reads a small object together with its backend version token for a
    /// conditional update. Returns `None` when the object changed between
    /// reading its version and its bytes; the caller backs off and retries.
    pub(crate) async fn get_bytes_with_etag(
        &self,
        key: &str,
    ) -> Result<Option<(Bytes, Option<String>)>> {
        self.run_with_key(key, |operator, key| async move {
            let metadata = operator.stat(&key).await?;
            let etag = metadata.etag().map(str::to_owned);
            let read = match etag.as_deref() {
                Some(etag) => operator.read_with(&key).if_match(etag).await,
                None => operator.read(&key).await,
            };
            match read {
                Ok(bytes) => Ok(Some((bytes.to_bytes(), etag))),
                Err(error) if error.kind() == OpenDalErrorKind::ConditionNotMatch => Ok(None),
                Err(error) => Err(error),
            }
        })
        .await
        .with_context(|| format!("oss get versioned object '{key}'"))
    }

    /// Download an object directly to a local file (atomic: temp + rename).
    pub(crate) async fn get_to_file(&self, key: &str, dest: &Path) -> Result<u64> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "get_to_file");
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("create cache dir '{}'", parent.display()))?;
        }

        let dest = dest.to_path_buf();
        let oss_key = self.full_key(key);
        let result = self
            .run_with_operator(|operator| {
                let dest = dest.clone();
                let oss_key = oss_key.clone();
                async move { download_object_to_file(&operator, &oss_key, &dest).await }
            })
            .await
            .with_context(|| format!("oss download '{key}'"));
        metric.finish(&result);
        result
    }

    /// One object's size and modification time, without reading it.
    pub(crate) async fn stat(&self, key: &str) -> Result<OssListedObject> {
        let entry = self
            .run_with_key(key, |operator, key| async move {
                let metadata = operator.stat(&key).await?;
                Ok(OssListedObject {
                    key,
                    bytes: metadata.content_length(),
                    last_modified: metadata.last_modified().map(SystemTime::from),
                })
            })
            .await
            .with_context(|| format!("oss stat '{key}'"))?;
        // Back through the one translation point, like every other listing, so
        // a GCS-stored object comes back under the name the repository uses.
        let key = self
            .relative_keys(vec![entry.key])
            .pop()
            .unwrap_or_else(|| key.to_owned());
        Ok(OssListedObject { key, ..entry })
    }

    /// Check whether an object exists.
    pub(crate) async fn exists(&self, key: &str) -> Result<bool> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "exists");
        let result = self
            .run_with_key(
                key,
                |operator, key| async move { operator.exists(&key).await },
            )
            .await
            .with_context(|| format!("oss exists '{key}'"));
        metric.finish(&result);
        result
    }

    /// List all files recursively under a prefix.
    pub(crate) async fn list_keys_recursive(&self, prefix: &str) -> Result<Vec<String>> {
        let keys = self
            .run_with_key(prefix, |operator, prefix| async move {
                let entries = operator.list_with(&prefix).recursive(true).await?;

                Ok(entries
                    .into_iter()
                    .filter(|entry| !entry.metadata().mode().is_dir())
                    .map(|entry| entry.path().to_string())
                    .collect())
            })
            .await
            .with_context(|| format!("oss list '{prefix}'"))?;

        Ok(self.relative_keys(keys))
    }

    /// Lists every object under `prefix` recursively, with the size and
    /// modification time the store reports for each. Keys come back relative to
    /// the configured backend prefix, like [`Self::list_keys_recursive`], and
    /// decoded the same way — so a GCS-stored managed layer lists back under
    /// the name the repository addresses it by.
    pub(crate) async fn list_entries_recursive(
        &self,
        prefix: &str,
    ) -> Result<Vec<OssListedObject>> {
        let entries = self
            .run_with_key(prefix, |operator, prefix| async move {
                let entries = operator.list_with(&prefix).recursive(true).await?;
                Ok(entries
                    .into_iter()
                    .filter(|entry| !entry.metadata().mode().is_dir())
                    .map(|entry| {
                        let metadata = entry.metadata();
                        OssListedObject {
                            key: entry.path().to_string(),
                            bytes: metadata.content_length(),
                            last_modified: metadata.last_modified().map(SystemTime::from),
                        }
                    })
                    .collect::<Vec<_>>())
            })
            .await
            .with_context(|| format!("oss list '{prefix}'"))?;
        let mut keys: Vec<String> = entries.iter().map(|entry| entry.key.clone()).collect();
        keys = self.relative_keys(keys);
        Ok(entries
            .into_iter()
            .zip(keys)
            .map(|(entry, key)| OssListedObject { key, ..entry })
            .collect())
    }

    /// Lists at most `limit` files after a repository-relative key.
    pub(crate) async fn list_keys_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        let full_prefix = self.full_key(prefix);
        let full_start_after = start_after.map(|key| self.full_key(key));
        let keys = self
            .run_with_operator(|operator| {
                let full_prefix = full_prefix.clone();
                let full_start_after = full_start_after.clone();
                async move {
                    let builder = operator
                        .lister_with(&full_prefix)
                        .recursive(true)
                        .limit(limit);
                    let mut lister = match full_start_after.as_deref() {
                        Some(key) => builder.start_after(key).await?,
                        None => builder.await?,
                    };
                    let mut keys = Vec::with_capacity(limit);
                    while keys.len() < limit {
                        let Some(entry) = lister.try_next().await? else {
                            break;
                        };
                        if !entry.metadata().mode().is_dir() {
                            keys.push(entry.path().to_string());
                        }
                    }
                    Ok(keys)
                }
            })
            .await
            .with_context(|| format!("oss list page '{prefix}'"))?;

        Ok(self.relative_keys(keys))
    }

    /// Write small data (catalog JSON, alias JSON, etc.).
    pub(crate) async fn put_bytes(
        &self,
        key: &str,
        data: impl Into<Bytes>,
        artifact: OssUploadArtifact,
    ) -> Result<()> {
        let data = data.into();
        let size = data.len() as u64;
        let oss_key = self.full_key(key);
        let mut metric =
            MetricGuard::operation_artifact(OSS_OPERATION_DURATION, "put_bytes", artifact.as_str());
        let result = self
            .run_with_operator(|operator| {
                let data = data.clone();
                let oss_key = oss_key.clone();
                async move { write_bytes_to_operator(&operator, &oss_key, data).await }
            })
            .await
            .with_context(|| format!("oss put '{key}'"));
        metric.finish(&result);
        if result.is_ok() {
            metrics::counter!(
                "agentenv_snapshot_oss_upload_bytes_total",
                "operation" => "put_bytes",
                "artifact" => artifact.as_str(),
            )
            .increment(size);
        }
        result?;
        Ok(())
    }

    /// Conditionally writes a small object. `etag = None` means the object
    /// must not already exist. A failed condition returns `Ok(false)`.
    pub(crate) async fn put_bytes_conditionally(
        &self,
        key: &str,
        data: impl Into<Bytes>,
        etag: Option<&str>,
    ) -> Result<bool> {
        let data = data.into();
        let oss_key = self.full_key(key);
        self.run_with_operator(|operator| {
            let data = data.clone();
            let oss_key = oss_key.clone();
            let etag = etag.map(str::to_owned);
            async move {
                let write = operator.write_with(&oss_key, data);
                let result = match etag.as_deref() {
                    Some(etag) => write.if_match(etag).await,
                    // S3 rejects `If-None-Match: *` through opendal; this is its
                    // create-only-if-absent form.
                    None => write.if_not_exists(true).await,
                };
                match result {
                    Ok(_) => Ok(true),
                    Err(error) if error.kind() == OpenDalErrorKind::ConditionNotMatch => Ok(false),
                    Err(error) => Err(error),
                }
            }
        })
        .await
        .with_context(|| format!("oss conditional put '{key}'"))
    }

    /// Writes a small object in attempts that each start before `deadline`
    /// and take at most [`WRITE_ATTEMPT_TIMEOUT`]. There is one attempt, or a
    /// second when credentials need a refresh.
    pub(crate) async fn put_bytes_before(
        &self,
        key: &str,
        data: impl Into<Bytes>,
        artifact: OssUploadArtifact,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let data = data.into();
        let size = data.len() as u64;
        let oss_key = self.full_key(key);
        let mut metric = MetricGuard::operation_artifact(
            OSS_OPERATION_DURATION,
            "put_bytes_before",
            artifact.as_str(),
        );
        let result = self
            .run_with_cached(&self.single_attempt, |operator| {
                let data = data.clone();
                let oss_key = oss_key.clone();
                async move {
                    check_deadline(deadline)?;
                    write_bytes_to_operator(&operator, &oss_key, data).await
                }
            })
            .await
            .with_context(|| format!("oss put '{key}'"));
        metric.finish(&result);
        if result.is_ok() {
            metrics::counter!(
                "agentenv_snapshot_oss_upload_bytes_total",
                "operation" => "put_bytes_before",
                "artifact" => artifact.as_str(),
            )
            .increment(size);
        }
        result
    }

    /// Deletes a single object like [`Self::delete`], in attempts like those
    /// of [`Self::put_bytes_before`].
    pub(crate) async fn delete_before(
        &self,
        key: &str,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let oss_key = self.full_key(key);
        self.run_with_cached(&self.single_attempt, |operator| {
            let oss_key = oss_key.clone();
            async move {
                check_deadline(deadline)?;
                match operator.delete(&oss_key).await {
                    Err(err) if err.kind() == OpenDalErrorKind::NotFound => Ok(()),
                    result => result,
                }
            }
        })
        .await
        .with_context(|| format!("oss delete '{key}'"))
    }

    /// Appends `data` to the object at `key`, creating it if absent. Returns
    /// the offset `data` landed at, or `None` when the object grew while the
    /// append was in flight. Only Alibaba OSS appends; see [`DocumentLocking::AppendLease`].
    pub(crate) async fn append(&self, key: &str, data: impl Into<Bytes>) -> Result<Option<u64>> {
        let native_oss = self
            .native_oss
            .as_ref()
            .context("only Alibaba OSS appends to objects")?;
        let data = data.into();
        let size = data.len() as u64;
        let oss_key = self.full_key(key);
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "append");
        let result = self
            .run_with_cached(native_oss, |operator| {
                let data = data.clone();
                let oss_key = oss_key.clone();
                async move {
                    // opendal appends at the length it reads first; Alibaba
                    // OSS rejects the append if the object grew since.
                    match operator.write_with(&oss_key, data).append(true).await {
                        Ok(metadata) => {
                            let landed = metadata.content_length().checked_sub(size);
                            landed.map(Some).ok_or_else(|| {
                                OpenDalError::new(
                                    OpenDalErrorKind::Unexpected,
                                    "append reported a length shorter than its data",
                                )
                            })
                        }
                        Err(error) if error.kind() == OpenDalErrorKind::ConditionNotMatch => {
                            Ok(None)
                        }
                        Err(error) => Err(error),
                    }
                }
            })
            .await
            .with_context(|| format!("oss append '{key}'"));
        metric.finish(&result);
        result
    }

    /// Upload a local file to OSS.
    pub(crate) async fn put_file(
        &self,
        key: &str,
        path: &Path,
        artifact: OssUploadArtifact,
    ) -> Result<()> {
        let oss_key = self.full_key(key);
        let path = path.to_path_buf();
        let mut metric =
            MetricGuard::operation_artifact(OSS_OPERATION_DURATION, "put_file", artifact.as_str());
        let start = Instant::now();
        let result: Result<u64> = async {
            let size = tokio::fs::metadata(&path)
                .await
                .with_context(|| format!("stat oss upload source file '{}'", path.display()))?
                .len();
            self.run_with_operator(|operator| {
                let oss_key = oss_key.clone();
                let path = path.clone();
                async move {
                    upload_file_streaming(
                        &operator,
                        &oss_key,
                        &path,
                        CHUNK_SIZE,
                        UPLOAD_CONCURRENCY,
                        None,
                    )
                    .await
                }
            })
            .await
            .with_context(|| format!("oss put file '{key}'"))?;
            Ok(size)
        }
        .await;
        metric.finish(&result);
        match result {
            Ok(size) => {
                metrics::counter!(
                    "agentenv_snapshot_oss_upload_bytes_total",
                    "operation" => "put_file",
                    "artifact" => artifact.as_str(),
                )
                .increment(size);
                info!(
                    key = %oss_key,
                    artifact = artifact.as_str(),
                    size_bytes = size,
                    elapsed_ms = start.elapsed().as_millis(),
                    "oss file uploaded"
                );
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// Stores one local layer file through a provisional `staging-layers/` key.
    ///
    /// The file is streamed once: the bytes are sent while the SHA-256 is
    /// computed, so the upload starts before the digest finishes. The provisional
    /// object is then promoted to `managed-layers/<digest>` by a copy and
    /// removed. When the layer already exists (before the upload, or once the
    /// digest is known) the promotion is cancelled and the layer is reported
    /// reused. Any failure, digest mismatch or cancellation removes the
    /// provisional object.
    pub(crate) async fn put_layer_file(
        &self,
        source: &Path,
        artifact: OssUploadArtifact,
        expected: crate::repository::LayerDigestExpectation,
    ) -> RepositoryResult<(FileDigest, bool)> {
        self.put_layer_file_with(source, artifact, expected, CHUNK_SIZE, UPLOAD_CONCURRENCY)
            .await
    }

    /// Starts streaming a growing capture file into a provisional
    /// `staging-layers/` key. The stream only follows bytes the capture writer
    /// already confirmed in file-offset order; the caller keeps the capture
    /// digest and validates/promotes the provisional object later.
    pub(crate) async fn start_growing_layer_upload(
        &self,
        layer_path: &Path,
        source: GrowingLayerFile,
        digest: PendingDigest,
        artifact: OssUploadArtifact,
    ) -> RepositoryResult<InFlightLayerUpload> {
        self.start_growing_layer_upload_with(
            layer_path,
            source,
            digest,
            artifact,
            CHUNK_SIZE,
            UPLOAD_CONCURRENCY,
        )
        .await
    }

    pub(crate) async fn start_growing_layer_upload_with(
        &self,
        layer_path: &Path,
        source: GrowingLayerFile,
        digest: PendingDigest,
        artifact: OssUploadArtifact,
        part_size: usize,
        concurrency: usize,
    ) -> RepositoryResult<InFlightLayerUpload> {
        let token = uuid::Uuid::now_v7().to_string();
        let staging_key = staging_layer_key(&token);
        let staging_full_key = self.full_key(&staging_key);
        let (source_path, file, signal) = source.into_parts();
        let upload = Arc::new(OssEarlyUpload {
            client: self.clone(),
            staging_key,
            staging_full_key,
            layer_path: layer_path.to_path_buf(),
            source_path,
            source_file: Arc::new(Mutex::new(file)),
            digest,
            signal,
            artifact,
            part_size,
            concurrency,
            slots: Mutex::new(EarlyUploadSlots {
                join: None,
                abort: None,
            }),
            reader_running: Arc::new(AtomicBool::new(false)),
            resolved: AtomicBool::new(false),
        });
        upload.spawn(None);
        Ok(InFlightLayerUpload::new(upload))
    }

    /// Starts streaming a sealed layer file into a provisional
    /// `staging-layers/` key, computing the digest from the same bytes sent.
    pub(crate) async fn start_sealed_layer_upload(
        &self,
        layer_path: &Path,
        artifact: OssUploadArtifact,
    ) -> RepositoryResult<InFlightLayerUpload> {
        self.start_sealed_layer_upload_with(layer_path, artifact, CHUNK_SIZE, UPLOAD_CONCURRENCY)
            .await
    }

    pub(crate) async fn start_sealed_layer_upload_with(
        &self,
        layer_path: &Path,
        artifact: OssUploadArtifact,
        part_size: usize,
        concurrency: usize,
    ) -> RepositoryResult<InFlightLayerUpload> {
        let source_file = std::fs::File::open(layer_path).map_err(|error| {
            RepositoryError::backend(
                format!("open sealed layer '{}'", layer_path.display()),
                error,
            )
        })?;
        let token = uuid::Uuid::now_v7().to_string();
        let staging_key = staging_layer_key(&token);
        let staging_full_key = self.full_key(&staging_key);
        let (digest, writer) = streaming_pending_digest();
        let upload = Arc::new(OssEarlyUpload {
            client: self.clone(),
            staging_key,
            staging_full_key,
            layer_path: layer_path.to_path_buf(),
            source_path: layer_path.to_path_buf(),
            source_file: Arc::new(Mutex::new(source_file)),
            digest,
            signal: Arc::new(FollowerSignal::new()),
            artifact,
            part_size,
            concurrency,
            slots: Mutex::new(EarlyUploadSlots {
                join: None,
                abort: None,
            }),
            reader_running: Arc::new(AtomicBool::new(false)),
            resolved: AtomicBool::new(false),
        });
        upload.spawn(Some(writer));
        Ok(InFlightLayerUpload::new(upload))
    }

    async fn put_layer_file_with(
        &self,
        source: &Path,
        artifact: OssUploadArtifact,
        expected: crate::repository::LayerDigestExpectation,
        part_size: usize,
        concurrency: usize,
    ) -> RepositoryResult<(FileDigest, bool)> {
        let mut metric = MetricGuard::operation_artifact(
            OSS_OPERATION_DURATION,
            "put_layer_file",
            artifact.as_str(),
        );
        let result = self
            .put_layer_file_inner(source, artifact, expected, part_size, concurrency)
            .await;
        metric.finish(&result);
        if let Ok((digest, reused)) = &result {
            info!(
                source = %source.display(),
                digest = %digest.sha256,
                size_bytes = digest.size,
                reused,
                artifact = artifact.as_str(),
                "oss managed layer file stored"
            );
        }
        result
    }

    async fn put_layer_file_inner(
        &self,
        source: &Path,
        artifact: OssUploadArtifact,
        expectation: crate::repository::LayerDigestExpectation,
        part_size: usize,
        concurrency: usize,
    ) -> RepositoryResult<(FileDigest, bool)> {
        // The capture descriptor already gives the file size; check it before
        // reading a byte, and cancel when the final layer is already stored.
        if let Some(expected_size) = expectation.expected_size() {
            crate::repository::validate_layer_file_size(source, expected_size)?;
        }
        if let Some(descriptor) = expectation.known_descriptor() {
            if crate::digest::is_sha256_digest(&descriptor.sha256) {
                let final_key = managed_layer_key(&descriptor.sha256);
                let exists = self.exists(&final_key).await.map_err(|error| {
                    RepositoryError::backend(format!("check managed layer '{final_key}'"), error)
                })?;
                if exists {
                    return Ok((descriptor.clone(), true));
                }
            }
        }
        let token = uuid::Uuid::now_v7().to_string();
        let staging_key = staging_layer_key(&token);
        match expectation {
            crate::repository::LayerDigestExpectation::Known(descriptor) => {
                let upload = self.upload_source_to_staging_stream(
                    source,
                    &staging_key,
                    Some(descriptor.size),
                    part_size,
                    concurrency,
                );
                let upload = async move {
                    let _streamed = upload.await?;
                    Ok(descriptor)
                };
                self.put_staged_layer(staging_key.clone(), upload, artifact)
                    .await
            }
            crate::repository::LayerDigestExpectation::Pending {
                digest,
                size,
                expected,
            } => {
                let upload = self.upload_source_to_staging_stream(
                    source,
                    &staging_key,
                    size,
                    part_size,
                    concurrency,
                );
                let source_path = source.to_path_buf();
                let upload = async move {
                    let streamed = upload.await?;
                    if let Some(expected_size) = size {
                        if streamed != expected_size {
                            return Err(RepositoryError::Backend {
                                message: format!(
                                    "managed layer descriptor size mismatch for '{}': descriptor says {}, upload has {}",
                                    source_path.display(),
                                    expected_size,
                                    streamed
                                ),
                                source: None,
                            });
                        }
                    }
                    // Promotion waits for the capture digest; the bytes were
                    // already streamed into the provisional key meanwhile.
                    let descriptor = digest.resolve().await.map_err(|error| {
                        RepositoryError::backend(
                            format!("await capture digest for layer '{}'", source_path.display()),
                            error,
                        )
                    })?;
                    if let Some(expected_size) = size {
                        if descriptor.size != expected_size {
                            return Err(RepositoryError::Backend {
                                message: format!(
                                    "managed layer descriptor size mismatch for '{}': descriptor says {}, upload has {}",
                                    source_path.display(),
                                    expected_size,
                                    descriptor.size
                                ),
                                source: None,
                            });
                        }
                    }
                    if let Some(expected) = expected {
                        crate::repository::validate_expected_layer_descriptor(
                            &source_path,
                            &descriptor,
                            &expected.sha256,
                            expected.size,
                        )?;
                    }
                    Ok(descriptor)
                };
                self.put_staged_layer(staging_key.clone(), upload, artifact)
                    .await
            }
            crate::repository::LayerDigestExpectation::Unknown => {
                let upload = self.upload_source_to_staging_digest(
                    source,
                    &staging_key,
                    part_size,
                    concurrency,
                );
                self.put_staged_layer(staging_key.clone(), upload, artifact)
                    .await
            }
        }
    }

    /// Streams `source` into `staging_key` at network speed, without hashing.
    async fn upload_source_to_staging_stream(
        &self,
        source: &Path,
        staging_key: &str,
        expected_size: Option<u64>,
        part_size: usize,
        concurrency: usize,
    ) -> RepositoryResult<u64> {
        let staging_key = self.full_key(staging_key);
        let source = source.to_path_buf();
        let source_for_error = source.clone();
        self.run_with_operator(|operator| {
            let staging_key = staging_key.clone();
            let source = source.clone();
            async move {
                let file = tokio::fs::File::open(&source).await.map_err(|error| {
                    OpenDalError::new(OpenDalErrorKind::Unexpected, "open oss upload source file")
                        .set_source(error)
                })?;
                let streamed =
                    upload_reader_stream(&operator, &staging_key, file, part_size, concurrency)
                        .await?;
                if let Some(expected_size) = expected_size {
                    if streamed != expected_size {
                        return Err(OpenDalError::new(
                            OpenDalErrorKind::Unexpected,
                            "layer upload size mismatch",
                        )
                        .set_source(std::io::Error::other(format!(
                            "descriptor says {expected_size}, upload has {streamed}"
                        ))));
                    }
                }
                Ok(streamed)
            }
        })
        .await
        .map_err(|error| {
            RepositoryError::backend(
                format!("upload layer '{}'", source_for_error.display()),
                error,
            )
        })
    }

    /// Streams `source` into `staging_key`, hashing the bytes on a blocking
    /// thread while they are sent.
    async fn upload_source_to_staging_digest(
        &self,
        source: &Path,
        staging_key: &str,
        part_size: usize,
        concurrency: usize,
    ) -> RepositoryResult<FileDigest> {
        crate::digest::record_hash_computation_for(source);
        let staging_key = self.full_key(staging_key);
        let source = source.to_path_buf();
        let source_for_error = source.clone();
        self.run_with_operator(|operator| {
            let staging_key = staging_key.clone();
            let source = source.clone();
            async move {
                let file = tokio::fs::File::open(&source).await.map_err(|error| {
                    OpenDalError::new(OpenDalErrorKind::Unexpected, "open oss upload source file")
                        .set_source(error)
                })?;
                upload_reader_with_digest_off_executor(
                    &operator,
                    &staging_key,
                    file,
                    part_size,
                    concurrency,
                )
                .await
            }
        })
        .await
        .map_err(|error| {
            RepositoryError::backend(
                format!("upload layer '{}'", source_for_error.display()),
                error,
            )
        })
    }

    /// Promotes, reuses or discards one provisional upload and always removes
    /// the provisional object.
    async fn put_staged_layer(
        &self,
        staging_key: String,
        upload: impl std::future::Future<Output = RepositoryResult<FileDigest>>,
        artifact: OssUploadArtifact,
    ) -> RepositoryResult<(FileDigest, bool)> {
        // The guard covers cancellation: dropping this future before the explicit
        // delete below spawns a best-effort delete of the provisional object.
        let mut cleanup = StagingCleanup::new(self.clone(), staging_key.clone());
        let outcome = match upload.await {
            Ok(digest) => {
                metrics::counter!(
                    "agentenv_snapshot_oss_upload_bytes_total",
                    "operation" => "put_layer_file",
                    "artifact" => artifact.as_str(),
                )
                .increment(digest.size);
                self.promote_staged_layer(&staging_key, digest).await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = self.delete(&staging_key).await {
            warn!(
                key = %staging_key,
                error = %error,
                "failed to delete provisional layer upload"
            );
        }
        cleanup.disarm();
        outcome
    }

    async fn promote_staged_layer(
        &self,
        staging_key: &str,
        digest: FileDigest,
    ) -> RepositoryResult<(FileDigest, bool)> {
        let final_key = managed_layer_key(&digest.sha256);
        let exists = self.exists(&final_key).await.map_err(|error| {
            RepositoryError::backend(format!("check managed layer '{final_key}'"), error)
        })?;
        if exists {
            return Ok((digest, true));
        }
        self.copy_object(staging_key, &final_key)
            .await
            .map_err(|error| {
                RepositoryError::backend(format!("promote staged layer to '{final_key}'"), error)
            })?;
        Ok((digest, false))
    }

    /// Copies one object inside the store. The native copy request is tried
    /// first; a service that cannot copy falls back to streaming the source
    /// object into the destination.
    async fn copy_object(&self, from: &str, to: &str) -> Result<()> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "copy");
        let result = self.copy_object_inner(from, to).await;
        metric.finish(&result);
        result
    }

    async fn copy_object_inner(&self, from: &str, to: &str) -> Result<()> {
        let from_full = self.full_key(from);
        let to_full = self.full_key(to);
        let native = self
            .run_with_operator(|operator| {
                let from_full = from_full.clone();
                let to_full = to_full.clone();
                async move { operator.copy(&from_full, &to_full).await }
            })
            .await;
        match native {
            Ok(()) => Ok(()),
            Err(native_error) => {
                warn!(
                    from = %from_full,
                    to = %to_full,
                    error = %native_error,
                    "native object copy failed; falling back to streaming copy"
                );
                self.run_with_operator(|operator| {
                    let from_full = from_full.clone();
                    let to_full = to_full.clone();
                    async move {
                        stream_copy_object(
                            &operator,
                            &from_full,
                            &to_full,
                            CHUNK_SIZE,
                            UPLOAD_CONCURRENCY,
                        )
                        .await
                    }
                })
                .await
                .with_context(|| format!("oss copy '{from}' to '{to}'"))
            }
        }
    }

    /// Delete a single object. Idempotent – missing objects are not errors.
    pub(crate) async fn delete(&self, key: &str) -> Result<()> {
        self.run_with_key(key, |operator, key| async move {
            match operator.delete(&key).await {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == OpenDalErrorKind::NotFound => Ok(()),
                Err(err) => Err(err),
            }
        })
        .await
        .with_context(|| format!("oss delete '{key}'"))
    }

    /// Delete all objects under a prefix.
    pub(crate) async fn delete_prefix(&self, prefix: &str) -> Result<()> {
        // `list_keys_recursive()` returns repository-relative keys with the
        // configured backend prefix stripped, while `delete()` expects that
        // same repository-relative form and re-applies the backend prefix.
        let keys = self.list_keys_recursive(prefix).await?;
        stream::iter(keys.into_iter().map(Ok::<_, anyhow::Error>))
            .try_for_each_concurrent(16, |key| async move { self.delete(&key).await })
            .await
    }

    pub(crate) fn is_not_found_error(error: &anyhow::Error) -> bool {
        error.chain().any(|cause| {
            if let Some(opendal_error) = cause.downcast_ref::<OpenDalError>() {
                return opendal_error.kind() == OpenDalErrorKind::NotFound;
            }
            if let Some(ObjectStoreOperatorError::OpenDal(opendal_error)) =
                cause.downcast_ref::<ObjectStoreOperatorError>()
            {
                return opendal_error.kind() == OpenDalErrorKind::NotFound;
            }
            false
        })
    }

    async fn run_with_key<T, F, Fut>(&self, key: &str, operation: F) -> Result<T>
    where
        F: Fn(Operator, String) -> Fut,
        Fut: std::future::Future<Output = opendal::Result<T>>,
    {
        let key = self.full_key(key);
        self.run_with_operator(|operator| {
            let key = key.clone();
            operation(operator, key)
        })
        .await
    }

    async fn run_with_operator<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: Fn(Operator) -> Fut,
        Fut: std::future::Future<Output = opendal::Result<T>>,
    {
        self.run_with(&self.operator_config, &self.cached_operator, operation)
            .await
    }

    async fn run_with_cached<T, F, Fut>(&self, cached: &CachedOperator, operation: F) -> Result<T>
    where
        F: Fn(Operator) -> Fut,
        Fut: std::future::Future<Output = opendal::Result<T>>,
    {
        self.run_with(&cached.config, &cached.operator, operation)
            .await
    }

    async fn run_with<T, F, Fut>(
        &self,
        config: &ObjectStoreOperatorConfig,
        cached_operator: &RwLock<Option<OperatorWithCredential>>,
        operation: F,
    ) -> Result<T>
    where
        F: Fn(Operator) -> Fut,
        Fut: std::future::Future<Output = opendal::Result<T>>,
    {
        // Centralizes one-shot operator construction plus credential-refresh
        // retry semantics so individual OSS operations don't each have to
        // reason about cached credentials and operator replacement.
        let current = self.ensure_fresh_operator(config, cached_operator).await?;
        let (value, refreshed) =
            run_with_refresh(&current, self.credentials.as_deref(), config, operation)
                .await
                .map_err(anyhow::Error::from)?;
        if let Some(refreshed) = refreshed {
            *cached_operator.write().await = Some(refreshed);
        }
        Ok(value)
    }

    async fn ensure_fresh_operator(
        &self,
        config: &ObjectStoreOperatorConfig,
        cached_operator: &RwLock<Option<OperatorWithCredential>>,
    ) -> Result<OperatorWithCredential> {
        let credential = match &self.credentials {
            Some(credentials) => Some(credentials.current().await?.ok_or_else(|| {
                anyhow::anyhow!("snapshot OSS client requires non-anonymous credentials")
            })?),
            None => None,
        };

        {
            let cached = cached_operator.read().await;
            if let Some(state) = cached.as_ref() {
                if state.credential() == credential.as_ref() {
                    return Ok(state.clone());
                }
            }
        }

        let entry = OperatorWithCredential::new(
            build_object_store_operator(config, credential.as_ref())?,
            credential,
        );
        *cached_operator.write().await = Some(entry.clone());
        Ok(entry)
    }
}

enum EarlyUploadTaskError {
    File(std::io::Error),
    Reader(std::io::Error),
    Upload(OpenDalError),
    Client(String),
}

impl EarlyUploadTaskError {
    fn fallback_reason(&self) -> &'static str {
        match self {
            Self::File(_) => "source_file_unavailable",
            Self::Reader(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                "reader_cancelled"
            }
            Self::Reader(_) => "reader_failed",
            Self::Upload(_) | Self::Client(_) => "upload_error",
        }
    }
}

impl std::fmt::Debug for EarlyUploadTaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File(error) => write!(f, "source file: {error}"),
            Self::Reader(error) => write!(f, "reader: {error}"),
            Self::Upload(error) => write!(f, "upload: {error}"),
            Self::Client(error) => write!(f, "client: {error}"),
        }
    }
}

struct EarlyUploadSlots {
    join: Option<tokio::task::JoinHandle<Result<u64, EarlyUploadTaskError>>>,
    abort: Option<tokio::task::AbortHandle>,
}

struct OssEarlyUpload {
    client: OssClient,
    staging_key: String,
    staging_full_key: String,
    layer_path: PathBuf,
    source_path: PathBuf,
    source_file: Arc<Mutex<std::fs::File>>,
    digest: PendingDigest,
    signal: Arc<FollowerSignal>,
    artifact: OssUploadArtifact,
    part_size: usize,
    concurrency: usize,
    slots: Mutex<EarlyUploadSlots>,
    reader_running: Arc<AtomicBool>,
    resolved: AtomicBool,
}

impl OssEarlyUpload {
    fn spawn(self: &Arc<Self>, sealed_writer: Option<PendingDigestWriter>) {
        let client = self.client.clone();
        let staging_key = self.staging_key.clone();
        let staging_full_key = self.staging_full_key.clone();
        let source_path = self.source_path.clone();
        let source_file = Arc::clone(&self.source_file);
        let signal = Arc::clone(&self.signal);
        let reader_running = Arc::clone(&self.reader_running);
        let part_size = self.part_size;
        let concurrency = self.concurrency;
        let join = tokio::spawn(async move {
            match sealed_writer {
                Some(writer) => {
                    run_sealed_upload_task(
                        client,
                        staging_key,
                        staging_full_key,
                        source_path,
                        source_file,
                        writer,
                        part_size,
                        concurrency,
                    )
                    .await
                }
                None => {
                    run_growing_upload_task(
                        client,
                        staging_key,
                        staging_full_key,
                        source_path,
                        source_file,
                        signal,
                        reader_running,
                        part_size,
                        concurrency,
                    )
                    .await
                }
            }
        });
        let abort = join.abort_handle();
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        slots.join = Some(join);
        slots.abort = Some(abort);
    }

    fn cancel_upload(&self) {
        if self.resolved.swap(true, Ordering::SeqCst) {
            return;
        }
        self.signal.cancel_readers();
        let abort = self
            .slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .abort
            .take();
        if let Some(abort) = abort {
            abort.abort();
        }
        let client = self.client.clone();
        let key = self.staging_key.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Err(error) = client.delete(&key).await {
                    warn!(
                        key = %key,
                        error = %error,
                        "failed to delete provisional layer upload after cancellation"
                    );
                }
            });
        }
    }

    async fn delete_staging(&self) {
        if let Err(error) = self.client.delete(&self.staging_key).await {
            warn!(
                key = %self.staging_key,
                error = %error,
                "failed to delete provisional layer upload"
            );
        }
        self.resolved.store(true, Ordering::SeqCst);
    }

    async fn complete_inner(
        &self,
        expectation: EarlyUploadExpectation,
    ) -> RepositoryResult<EarlyUploadOutcome> {
        let join = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            slots.join.take()
        };
        let Some(join) = join else {
            return Err(RepositoryError::backend(
                "claim early layer upload",
                anyhow::anyhow!("early layer upload was already claimed"),
            ));
        };
        let streamed = match join.await {
            Ok(Ok(streamed)) => streamed,
            Ok(Err(error)) => {
                let reason = error.fallback_reason();
                warn!(
                    layer = %self.layer_path.display(),
                    error = ?error,
                    reason,
                    "early layer upload failed; falling back to uploading after capture"
                );
                self.delete_staging().await;
                return Ok(EarlyUploadOutcome::Fallback { reason });
            }
            Err(error) => {
                warn!(
                    layer = %self.layer_path.display(),
                    error = %error,
                    "early layer upload task ended without a result; falling back to uploading after capture"
                );
                self.signal.cancel_readers();
                self.delete_staging().await;
                return Ok(EarlyUploadOutcome::Fallback {
                    reason: "upload_task_aborted",
                });
            }
        };
        let descriptor = match self.digest.resolve().await {
            Ok(descriptor) => descriptor,
            Err(error) => {
                warn!(
                    layer = %self.layer_path.display(),
                    error = %error,
                    "capture digest unavailable for early layer upload; falling back to uploading after capture"
                );
                self.delete_staging().await;
                return Ok(EarlyUploadOutcome::Fallback {
                    reason: "digest_unavailable",
                });
            }
        };
        match &expectation {
            EarlyUploadExpectation::Known(expected) => {
                if let Err(error) = crate::repository::validate_expected_layer_descriptor(
                    &self.layer_path,
                    &descriptor,
                    &expected.sha256,
                    expected.size,
                ) {
                    self.delete_staging().await;
                    return Err(error);
                }
            }
            EarlyUploadExpectation::Size(expected_size) => {
                if descriptor.size != *expected_size {
                    self.delete_staging().await;
                    return Err(RepositoryError::Backend {
                        message: format!(
                            "managed layer descriptor size mismatch for '{}': descriptor says {expected_size}, capture has {}",
                            self.layer_path.display(),
                            descriptor.size
                        ),
                        source: None,
                    });
                }
            }
            EarlyUploadExpectation::Unknown => {}
        }
        if streamed != descriptor.size {
            warn!(
                layer = %self.layer_path.display(),
                streamed,
                expected = descriptor.size,
                "early layer upload streamed a different byte count than the capture descriptor; falling back to uploading after capture"
            );
            self.delete_staging().await;
            return Ok(EarlyUploadOutcome::Fallback {
                reason: "size_mismatch",
            });
        }
        let final_key = managed_layer_key(&descriptor.sha256);
        let promoted = async {
            let exists = self.client.exists(&final_key).await.map_err(|error| {
                RepositoryError::backend(format!("check managed layer '{final_key}'"), error)
            })?;
            if exists {
                return RepositoryResult::Ok(true);
            }
            self.client
                .copy_object(&self.staging_key, &final_key)
                .await
                .map_err(|error| {
                    RepositoryError::backend(
                        format!("promote staged layer to '{final_key}'"),
                        error,
                    )
                })?;
            Ok(false)
        }
        .await;
        match promoted {
            Ok(reused) => {
                if !reused {
                    metrics::counter!(
                        "agentenv_snapshot_oss_upload_bytes_total",
                        "operation" => "growing_layer",
                        "artifact" => self.artifact.as_str(),
                    )
                    .increment(descriptor.size);
                }
                if let Err(error) = self.client.delete(&self.staging_key).await {
                    warn!(
                        key = %self.staging_key,
                        error = %error,
                        "failed to delete provisional layer upload"
                    );
                }
                self.resolved.store(true, Ordering::SeqCst);
                Ok(EarlyUploadOutcome::Stored(
                    crate::repository::StoredLayerFile {
                        digest: descriptor,
                        reused,
                    },
                ))
            }
            Err(error) => {
                warn!(
                    layer = %self.layer_path.display(),
                    error = %error,
                    "failed to promote early layer upload; falling back to uploading after capture"
                );
                self.delete_staging().await;
                Ok(EarlyUploadOutcome::Fallback {
                    reason: "promote_error",
                })
            }
        }
    }
}

impl Drop for OssEarlyUpload {
    fn drop(&mut self) {
        if !self.resolved.load(Ordering::SeqCst) {
            self.cancel_upload();
        }
    }
}

#[async_trait]
impl EarlyUploadHandle for OssEarlyUpload {
    fn layer_path(&self) -> &Path {
        &self.layer_path
    }

    async fn complete(
        &self,
        expectation: EarlyUploadExpectation,
    ) -> RepositoryResult<EarlyUploadOutcome> {
        self.complete_inner(expectation).await
    }

    fn cancel(&self) {
        self.cancel_upload();
    }

    #[cfg(test)]
    fn reader_running(&self) -> bool {
        self.reader_running.load(Ordering::SeqCst)
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_sealed_upload_task(
    client: OssClient,
    staging_key: String,
    staging_full_key: String,
    source_path: PathBuf,
    source_file: Arc<Mutex<std::fs::File>>,
    writer: PendingDigestWriter,
    part_size: usize,
    concurrency: usize,
) -> Result<u64, EarlyUploadTaskError> {
    let mut cleanup = StagingCleanup::new(client.clone(), staging_key.clone());
    let result = async {
        let current = client
            .ensure_fresh_operator(&client.operator_config, &client.cached_operator)
            .await
            .map_err(|error| EarlyUploadTaskError::Client(error.to_string()))?;
        let file = {
            let mut file = source_file.lock().unwrap_or_else(PoisonError::into_inner);
            file.seek(SeekFrom::Start(0))
                .map_err(EarlyUploadTaskError::File)?;
            file.try_clone().map_err(EarlyUploadTaskError::File)?
        };
        let file = tokio::fs::File::from_std(file);
        crate::digest::record_hash_computation_for(&source_path);
        let digest = upload_reader_with_digest_off_executor(
            current.operator(),
            &staging_full_key,
            file,
            part_size,
            concurrency,
        )
        .await
        .map_err(EarlyUploadTaskError::Upload)?;
        let streamed = digest.size;
        writer.complete(digest);
        Ok(streamed)
    }
    .await;
    if result.is_err() {
        if let Err(error) = client.delete(&staging_key).await {
            warn!(
                key = %staging_key,
                error = %error,
                "failed to delete provisional layer upload after sealed upload error"
            );
        }
    }
    cleanup.disarm();
    result
}

#[allow(clippy::too_many_arguments)]
async fn run_growing_upload_task(
    client: OssClient,
    staging_key: String,
    staging_full_key: String,
    source_path: PathBuf,
    source_file: Arc<Mutex<std::fs::File>>,
    signal: Arc<FollowerSignal>,
    reader_running: Arc<AtomicBool>,
    part_size: usize,
    concurrency: usize,
) -> Result<u64, EarlyUploadTaskError> {
    let mut cleanup = StagingCleanup::new(client.clone(), staging_key.clone());
    let result = async {
        let current = client
            .ensure_fresh_operator(&client.operator_config, &client.cached_operator)
            .await
            .map_err(|error| EarlyUploadTaskError::Client(error.to_string()))?;
        let file = {
            let file = source_file.lock().unwrap_or_else(PoisonError::into_inner);
            file.try_clone().map_err(EarlyUploadTaskError::File)?
        };
        let mut file = file;
        file.seek(SeekFrom::Start(0))
            .map_err(EarlyUploadTaskError::File)?;
        let (mut chunks, reader_join) = spawn_following_file_stream(
            source_path,
            file,
            Arc::clone(&signal),
            Arc::clone(&reader_running),
        );
        let streamed = stream_followed_chunks_into_operator(
            current.operator(),
            &staging_full_key,
            &mut chunks,
            part_size,
            concurrency,
        )
        .await;
        if streamed.is_err() {
            signal.cancel_readers();
        }
        drop(chunks);
        let _ = reader_join.await;
        streamed
    }
    .await;
    if result.is_err() {
        if let Err(error) = client.delete(&staging_key).await {
            warn!(
                key = %staging_key,
                error = %error,
                "failed to delete provisional layer upload after early upload error"
            );
        }
    }
    cleanup.disarm();
    result
}

async fn stream_followed_chunks_into_operator(
    operator: &Operator,
    key: &str,
    chunks: &mut tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>,
    part_size: usize,
    concurrency: usize,
) -> Result<u64, EarlyUploadTaskError> {
    let mut writer = operator
        .writer_with(key)
        .chunk(part_size)
        .concurrent(concurrency)
        .await
        .map_err(EarlyUploadTaskError::Upload)?;
    let mut total = 0u64;
    loop {
        match chunks.recv().await {
            Some(Ok(chunk)) if chunk.is_empty() => break,
            Some(Ok(chunk)) => {
                total = total.saturating_add(chunk.len() as u64);
                writer
                    .write(Bytes::from(chunk))
                    .await
                    .map_err(EarlyUploadTaskError::Upload)?;
            }
            Some(Err(error)) => return Err(EarlyUploadTaskError::Reader(error)),
            None => {
                return Err(EarlyUploadTaskError::Reader(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "growing capture file stream ended before the capture finished",
                )))
            }
        }
    }
    writer.close().await.map_err(EarlyUploadTaskError::Upload)?;
    Ok(total)
}

fn detect_addressing_style(endpoint: &str, bucket: &str) -> Result<AddressingStyle> {
    let url = Url::parse(endpoint).context("parse snapshot OSS endpoint for addressing style")?;
    let host = url
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("snapshot OSS endpoint host is missing"))?;
    let bucket_host = format!("{bucket}.");
    let is_bucket_virtual_host = host.starts_with(&bucket_host);

    if is_bucket_virtual_host {
        return Ok(AddressingStyle::Virtual);
    }
    if is_aliyun_host(host) {
        return Ok(AddressingStyle::Virtual);
    }
    Ok(AddressingStyle::Path)
}

fn check_deadline(deadline: tokio::time::Instant) -> opendal::Result<()> {
    if tokio::time::Instant::now() < deadline {
        return Ok(());
    }
    Err(OpenDalError::new(
        OpenDalErrorKind::Unexpected,
        "deadline passed before the write started",
    ))
}

fn is_aliyun_host(host: &str) -> bool {
    host.ends_with(".aliyuncs.com") || host.ends_with(".aliyun-inc.com")
}

/// The region endpoint for Alibaba OSS's native API, or `None` for other
/// stores. The native client adds the bucket to the host itself.
fn aliyun_service_endpoint(endpoint: &str, bucket: &str) -> Result<Option<String>> {
    let mut url = Url::parse(endpoint).context("parse snapshot OSS endpoint")?;
    let Some(host) = url.host_str() else {
        return Ok(None);
    };
    if !is_aliyun_host(host) {
        return Ok(None);
    }
    if let Some(region_host) = host.strip_prefix(&format!("{bucket}.")) {
        let region_host = region_host.to_owned();
        url.set_host(Some(&region_host))
            .context("strip bucket from snapshot OSS endpoint")?;
    }
    Ok(Some(url.as_str().trim_end_matches('/').to_owned()))
}

async fn download_object_to_file(
    operator: &Operator,
    key: &str,
    dest: &Path,
) -> opendal::Result<u64> {
    // Keep the tempfile handle alive until the final rename so any early
    // return still benefits from `NamedTempFile`'s automatic cleanup.
    let tmp = tempfile::NamedTempFile::new_in(dest.parent().unwrap_or_else(|| Path::new(".")))
        .map_err(|err| io_error_to_opendal(err, "create temporary download file"))?;
    let tmp_path = tmp.path().to_path_buf();
    let std_file = tmp
        .reopen()
        .map_err(|err| io_error_to_opendal(err, "reopen temporary download file"))?;
    let mut file = tokio::fs::File::from_std(std_file);
    let mut size = 0_u64;
    let mut stream = operator.reader(key).await?.into_stream(..).await?;
    while let Some(buffer) = stream.try_next().await? {
        for chunk in buffer {
            size += chunk.len() as u64;
            file.write_all(chunk.as_ref())
                .await
                .map_err(|err| io_error_to_opendal(err, "write downloaded object chunk"))?;
        }
    }

    file.flush()
        .await
        .map_err(|err| io_error_to_opendal(err, "flush downloaded object file"))?;
    file.sync_all()
        .await
        .map_err(|err| io_error_to_opendal(err, "sync downloaded object file"))?;
    drop(file);
    tokio::fs::rename(&tmp_path, dest)
        .await
        .map_err(|err| io_error_to_opendal(err, "rename downloaded object into place"))?;

    Ok(size)
}

async fn write_bytes_to_operator(
    operator: &Operator,
    key: &str,
    data: Bytes,
) -> opendal::Result<()> {
    operator.write(key, data).await.map(|_| ())
}

fn managed_layer_key(digest: &str) -> String {
    format!("{}/{}", BlobKey::LAYERS_DIR, digest)
}

/// Streams `reader` into `key` at network speed, counting bytes without
/// computing a digest.
async fn upload_reader_stream<R>(
    operator: &Operator,
    key: &str,
    mut reader: R,
    part_size: usize,
    concurrency: usize,
) -> opendal::Result<u64>
where
    R: AsyncRead + Unpin,
{
    let mut writer = operator
        .writer_with(key)
        .chunk(part_size)
        .concurrent(concurrency)
        .await?;
    let mut buffer = vec![0u8; DIGEST_BUFFER_SIZE];
    let mut total = 0u64;
    loop {
        let read = reader.read(&mut buffer).await.map_err(|error| {
            OpenDalError::new(OpenDalErrorKind::Unexpected, "read oss upload source file")
                .set_source(error)
        })?;
        if read == 0 {
            break;
        }
        total += read as u64;
        writer
            .write(Bytes::copy_from_slice(&buffer[..read]))
            .await?;
    }
    writer.close().await?;
    Ok(total)
}

/// Streams `reader` into `key`, computing the SHA-256 on a blocking thread
/// while the bytes are sent. The hashing never runs on the async executor and
/// overlaps the network upload instead of serializing with it.
async fn upload_reader_with_digest_off_executor<R>(
    operator: &Operator,
    key: &str,
    mut reader: R,
    part_size: usize,
    concurrency: usize,
) -> opendal::Result<FileDigest>
where
    R: AsyncRead + Unpin + Send,
{
    let (hash_tx, mut hash_rx) = tokio::sync::mpsc::channel::<Bytes>(4);
    let hash_task = tokio::task::spawn_blocking(move || -> opendal::Result<FileDigest> {
        let mut digest = SequentialSha256::new();
        while let Some(chunk) = hash_rx.blocking_recv() {
            if !digest.update(&chunk) {
                return Err(OpenDalError::new(
                    OpenDalErrorKind::Unexpected,
                    "layer upload digest became invalid",
                ));
            }
        }
        digest.finish_descriptor().ok_or_else(|| {
            OpenDalError::new(
                OpenDalErrorKind::Unexpected,
                "layer upload digest became invalid",
            )
        })
    });
    let mut writer = operator
        .writer_with(key)
        .chunk(part_size)
        .concurrent(concurrency)
        .await?;
    let mut buffer = vec![0u8; DIGEST_BUFFER_SIZE];
    loop {
        let read = reader.read(&mut buffer).await.map_err(|error| {
            OpenDalError::new(OpenDalErrorKind::Unexpected, "read oss upload source file")
                .set_source(error)
        })?;
        if read == 0 {
            break;
        }
        let chunk = Bytes::copy_from_slice(&buffer[..read]);
        hash_tx.send(chunk.clone()).await.map_err(|_| {
            OpenDalError::new(
                OpenDalErrorKind::Unexpected,
                "layer upload digest task stopped",
            )
        })?;
        writer.write(chunk).await?;
    }
    drop(hash_tx);
    writer.close().await?;
    hash_task.await.map_err(|error| {
        OpenDalError::new(
            OpenDalErrorKind::Unexpected,
            "join layer upload digest task",
        )
        .set_source(error)
    })?
}

/// Copies one object by streaming it through this process, for stores without
/// a native copy operation.
async fn stream_copy_object(
    operator: &Operator,
    from: &str,
    to: &str,
    part_size: usize,
    concurrency: usize,
) -> opendal::Result<()> {
    let mut reader = operator.reader(from).await?.into_stream(..).await?;
    let mut writer = operator
        .writer_with(to)
        .chunk(part_size)
        .concurrent(concurrency)
        .await?;
    while let Some(buffer) = reader.try_next().await? {
        writer.write(buffer).await?;
    }
    writer.close().await?;
    Ok(())
}

/// Removes a provisional upload object if the owning operation is dropped
/// before its explicit cleanup (cancellation).
struct StagingCleanup {
    client: OssClient,
    key: String,
    armed: bool,
}

impl StagingCleanup {
    fn new(client: OssClient, key: String) -> Self {
        Self {
            client,
            key,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StagingCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let client = self.client.clone();
        let key = std::mem::take(&mut self.key);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Err(error) = client.delete(&key).await {
                    warn!(
                        key = %key,
                        error = %error,
                        "failed to delete provisional layer upload after cancellation"
                    );
                }
            });
        }
    }
}

fn io_error_to_opendal(error: std::io::Error, message: &'static str) -> OpenDalError {
    OpenDalError::new(OpenDalErrorKind::Unexpected, message).set_source(error)
}

#[cfg(test)]
mod tests {
    use super::OssClient;
    use object_store_operator::{AddressingStyle, CredentialSource};

    #[test]
    fn explicit_override_takes_precedence_over_detection() {
        let detected = OssClient::new(
            "snapshots".to_string(),
            "https://t3.storage.dev".to_string(),
            "auto".to_string(),
            String::new(),
            CredentialSource::Anonymous,
            None,
        )
        .expect("build client with detected style");
        assert_eq!(
            detected.operator_config.addressing_style,
            AddressingStyle::Path
        );

        let overridden = OssClient::new(
            "snapshots".to_string(),
            "https://t3.storage.dev".to_string(),
            "auto".to_string(),
            String::new(),
            CredentialSource::Anonymous,
            Some(AddressingStyle::Virtual),
        )
        .expect("build client with override");
        assert_eq!(
            overridden.operator_config.addressing_style,
            AddressingStyle::Virtual
        );
    }

    #[test]
    fn only_alibaba_oss_endpoints_get_the_native_api() {
        assert_eq!(
            super::aliyun_service_endpoint("https://oss-cn-hangzhou.aliyuncs.com", "snaps")
                .unwrap()
                .as_deref(),
            Some("https://oss-cn-hangzhou.aliyuncs.com")
        );
        assert_eq!(
            super::aliyun_service_endpoint(
                "https://snaps.oss-cn-hangzhou-internal.aliyuncs.com/",
                "snaps"
            )
            .unwrap()
            .as_deref(),
            Some("https://oss-cn-hangzhou-internal.aliyuncs.com")
        );
        assert_eq!(
            super::aliyun_service_endpoint("http://127.0.0.1:9000", "snaps").unwrap(),
            None
        );
    }

    #[test]
    fn explicit_override_still_validates_endpoint() {
        OssClient::new(
            "snapshots".to_string(),
            "not a valid endpoint".to_string(),
            "auto".to_string(),
            String::new(),
            CredentialSource::Anonymous,
            Some(AddressingStyle::Virtual),
        )
        .expect_err("malformed endpoint must fail even with an explicit override");
    }
}
