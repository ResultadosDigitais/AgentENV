//! The repository client against a Google Cloud Storage endpoint, over the
//! wire protocol OpenDAL's `gcs` service speaks. See [`super::fake_gcs`] for
//! what the endpoint models.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use object_store_operator::{
    build_object_store_operator, gcs_object_key, AddressingStyle, GcsAuth,
    ObjectStoreOperatorConfig, ObjectStoreService,
};
use overlaybd::backend::oss::upload_file_streaming;
use tokio::io::{AsyncRead, AsyncWriteExt, ReadBuf};

use super::client::{DocumentLocking, OssClient, OssUploadArtifact};
use super::fake_gcs::FakeGcs;
use super::repository::OssRepository;
use crate::cfg::{SnapshotImageStoragePolicy, SnapshotPublishCompressionConfig};
use crate::digest::{sha256_digest, FileDigest};
use crate::repository::interfaces::Repository;
use crate::repository::{
    BlobBody, BlobKey, DocumentChange, DocumentKey, DocumentUpdate, LayerDigestExpectation,
    LayerRole, RepositoryError,
};

const BUCKET: &str = "snapshots";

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
        &SnapshotPublishCompressionConfig::default(),
    )
}

fn increment() -> DocumentUpdate {
    Box::new(|current| {
        let value = match current {
            Some(bytes) => std::str::from_utf8(bytes)
                .expect("utf-8 counter")
                .parse::<u64>()
                .expect("numeric counter"),
            None => 0,
        };
        Ok(DocumentChange::Put((value + 1).to_string().into_bytes()))
    })
}

#[tokio::test]
async fn objects_round_trip_under_the_configured_prefix() {
    let fake = FakeGcs::start().await;
    let client = client(&fake, "agentenv/prod");

    client
        .put_bytes(
            "catalog/a.json",
            b"alpha".to_vec(),
            OssUploadArtifact::CatalogRecord,
        )
        .await
        .expect("put a");
    client
        .put_bytes(
            "catalog/b.json",
            b"beta".to_vec(),
            OssUploadArtifact::CatalogRecord,
        )
        .await
        .expect("put b");
    client
        .put_bytes(
            "catalog/c.json",
            b"gamma".to_vec(),
            OssUploadArtifact::CatalogRecord,
        )
        .await
        .expect("put c");

    assert_eq!(
        fake.object("agentenv/prod/catalog/a.json").unwrap(),
        b"alpha"
    );
    assert_eq!(client.get_bytes("catalog/b.json").await.unwrap(), "beta");
    assert!(client.exists("catalog/c.json").await.unwrap());
    assert!(!client.exists("catalog/missing.json").await.unwrap());

    // Keys come back relative to the prefix, as the documents code expects.
    assert_eq!(
        client.list_keys_recursive("catalog/").await.unwrap(),
        ["catalog/a.json", "catalog/b.json", "catalog/c.json"]
    );
    assert_eq!(
        client
            .list_keys_page("catalog/", Some("catalog/a.json"), 2)
            .await
            .unwrap(),
        ["catalog/b.json", "catalog/c.json"]
    );

    client.delete("catalog/a.json").await.unwrap();
    client
        .delete("catalog/a.json")
        .await
        .expect("delete is idempotent");
    let missing = client.get_bytes("catalog/a.json").await.unwrap_err();
    assert!(OssClient::is_not_found_error(&missing), "{missing:#}");
}

/// Digests and other names carry characters that OpenDAL 0.55 would encode
/// twice when it writes them in one request. The store must still list,
/// read and delete what it wrote, under the names the repository uses.
#[tokio::test]
async fn names_with_reserved_characters_survive_a_write_and_read() {
    let fake = FakeGcs::start().await;
    let client = client(&fake, "env:prod");
    let key = format!("images/sha256:{}.json", "c".repeat(64));

    client
        .put_bytes(&key, b"image".to_vec(), OssUploadArtifact::CatalogRecord)
        .await
        .unwrap();

    assert_eq!(client.get_bytes(&key).await.unwrap(), "image");
    assert!(client.exists(&key).await.unwrap());
    assert_eq!(
        client.list_keys_recursive("images/").await.unwrap(),
        std::slice::from_ref(&key)
    );
    assert!(client
        .put_bytes_conditionally(&format!("{key}.lock"), b"x".to_vec(), None)
        .await
        .unwrap());
    // overlaybd receives the plain name and applies the same mapping.
    assert_eq!(
        client.object_url(&key),
        format!("gs://snapshots/env:prod/{key}")
    );

    client.delete(&key).await.unwrap();
    assert!(!client.exists(&key).await.unwrap());
}

/// A managed layer under GCS is stored under the `~`-escaped name, and the
/// collector must see it back under the digest the catalog addresses it by:
/// otherwise every layer reads as an unparseable name and nothing is collected.
#[tokio::test]
async fn managed_layers_list_and_delete_under_their_repository_key() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "agentenv/stg");
    let digest = crate::digest::sha256_digest(b"a-managed-layer");
    let key = BlobKey::Layer {
        digest: digest.clone(),
        role: LayerRole::Rootfs,
    };

    repository
        .put_blob(&key, BlobBody::Bytes(vec![0xAB; 128]))
        .await
        .unwrap();

    // The store holds the escaped spelling; the repository addresses the digest.
    assert!(
        fake.object_names().iter().any(|name| name.contains("~3A")),
        "the object is stored escaped: {:?}",
        fake.object_names()
    );

    let listed = repository.list_managed_layers().await.unwrap();
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0].layer_digest.as_deref(), Some(digest.as_str()));
    assert_eq!(listed[0].bytes, 128);

    repository
        .delete_managed_layer(&listed[0].key)
        .await
        .unwrap();
    assert!(
        repository.list_managed_layers().await.unwrap().is_empty(),
        "{:?}",
        fake.object_names()
    );
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("managed-layers/")));
}

#[tokio::test]
async fn a_create_only_write_refuses_an_existing_object() {
    let fake = FakeGcs::start().await;
    let client = client(&fake, "");

    assert!(client
        .put_bytes_conditionally("locks/x", b"first".to_vec(), None)
        .await
        .unwrap());
    assert!(!client
        .put_bytes_conditionally("locks/x", b"second".to_vec(), None)
        .await
        .unwrap());

    assert_eq!(fake.object("locks/x").unwrap(), b"first");
    // GCS says "only if there is no live version" with generation 0.
    assert_eq!(fake.requests_matching("ifGenerationMatch=0"), 2);
}

fn client_with_auth(fake: &FakeGcs, auth: GcsAuth) -> OssClient {
    OssClient::new_gcs(
        BUCKET.to_owned(),
        fake.endpoint.clone(),
        String::new(),
        auth,
    )
}

/// The credential file is the only identity: when it cannot be used, the
/// request fails before it is sent, and no other source (environment,
/// well-known file, metadata server) is consulted.
#[tokio::test]
async fn a_missing_credential_file_fails_the_first_request_closed() {
    let fake = FakeGcs::start().await;
    let dir = tempfile::tempdir().unwrap();
    let client = client_with_auth(
        &fake,
        GcsAuth::CredentialFile(dir.path().join("absent.json").display().to_string()),
    );

    let error = client.get_bytes("catalog/a.json").await.unwrap_err();

    assert!(
        format!("{error:#}").contains("no valid credential"),
        "{error:#}"
    );
    assert!(fake.requests().is_empty(), "{:?}", fake.requests());
}

#[tokio::test]
async fn an_unparsable_credential_file_fails_the_first_request_closed() {
    let fake = FakeGcs::start().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("credential.json");
    std::fs::write(&file, "this is not json").unwrap();
    let client = client_with_auth(&fake, GcsAuth::CredentialFile(file.display().to_string()));

    let error = client
        .put_bytes(
            "catalog/a.json",
            b"x".to_vec(),
            OssUploadArtifact::CatalogRecord,
        )
        .await
        .unwrap_err();

    assert!(
        format!("{error:#}").contains("no valid credential"),
        "{error:#}"
    );
    assert!(fake.requests().is_empty(), "{:?}", fake.requests());
}

#[tokio::test]
async fn gcs_clients_lock_documents_with_create_only_leases() {
    let fake = FakeGcs::start().await;
    assert_eq!(
        client(&fake, "").document_locking(),
        DocumentLocking::CreateOnlyLease
    );
}

#[tokio::test]
async fn concurrent_document_updates_are_not_lost() {
    let fake = FakeGcs::start().await;
    let repository = Arc::new(repository(&fake, "p"));
    let tasks: Vec<_> = (0..4)
        .map(|_| {
            let repository = Arc::clone(&repository);
            tokio::spawn(async move {
                for _ in 0..3 {
                    repository
                        .update_document(DocumentKey::BuildCacheState, increment())
                        .await
                        .expect("update");
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.expect("writer finished");
    }

    let stored = fake.object("p/template-build/cache-head.json").unwrap();
    assert_eq!(stored, b"12", "every increment must land");
    // Superseded lock epochs are swept; the last claim and its release remain.
    let locks = fake
        .object_names()
        .into_iter()
        .filter(|name| name.starts_with("p/locks/"))
        .count();
    assert!(locks <= 2, "{:?}", fake.object_names());
}

#[tokio::test]
async fn documents_can_be_put_read_and_deleted() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "");
    let key = || DocumentKey::VolumeAlias("vol-1".to_owned());

    repository
        .put_document(key(), b"log".to_vec())
        .await
        .unwrap();
    assert_eq!(
        repository.get_document(key()).await.unwrap().unwrap(),
        b"log"
    );

    let seen = repository
        .update_document(
            key(),
            Box::new(|current| {
                assert_eq!(current, Some(b"log".as_slice()));
                Ok(DocumentChange::Delete)
            }),
        )
        .await
        .unwrap();
    assert_eq!(seen.unwrap(), b"log");
    assert!(repository.get_document(key()).await.unwrap().is_none());

    repository
        .put_document(key(), b"again".to_vec())
        .await
        .unwrap();
    repository.delete_document(key()).await.unwrap();
    assert!(repository.get_document(key()).await.unwrap().is_none());
}

#[tokio::test]
async fn blobs_are_located_with_gs_urls_for_overlaybd() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "agentenv");

    assert_eq!(
        repository.managed_layers_repo_blob_url().as_deref(),
        Some("gs://snapshots/agentenv/managed-layers")
    );
    let key = BlobKey::Layer {
        role: crate::repository::LayerRole::Rootfs,
        digest: format!("sha256:{}", "a".repeat(64)),
    };
    let location = repository.locate_blob(&key).unwrap();
    assert!(
        matches!(&location, crate::repository::BlobLocation::Remote(url)
            if url.starts_with("gs://snapshots/agentenv/")),
        "{location:?}"
    );
}

#[tokio::test]
async fn a_small_file_uploads_in_one_request_and_is_not_re_uploaded() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "");
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("layer");
    std::fs::write(&source, vec![7_u8; 3 * 1024 * 1024]).unwrap();
    let key = BlobKey::Layer {
        role: crate::repository::LayerRole::Rootfs,
        digest: format!("sha256:{}", "b".repeat(64)),
    };

    repository
        .put_blob(&key, BlobBody::File(&source))
        .await
        .unwrap();
    let stored = fake
        .object(&gcs_object_key(&key.path()))
        .unwrap_or_else(|| panic!("layer stored: {:?}", fake.object_names()));
    assert_eq!(stored.len(), 3 * 1024 * 1024);
    assert_eq!(fake.requests_matching("uploads"), 0, "no multipart needed");

    // Layers are keyed by digest: a second put sees the object and stops.
    let before = fake.requests_matching("POST /upload/");
    repository
        .put_blob(&key, BlobBody::File(&source))
        .await
        .unwrap();
    assert_eq!(fake.requests_matching("POST /upload/"), before);
}

/// The failure that motivated a native backend: GCS's S3 interoperability API
/// answered `411 Length Required` to OpenDAL's S3 multipart. The native
/// service uses the XML multipart API with an explicit length on every part.
#[tokio::test]
async fn a_large_file_uploads_as_a_multipart_with_explicit_lengths() {
    let fake = FakeGcs::start().await;
    let operator = build_object_store_operator(
        &ObjectStoreOperatorConfig {
            service: ObjectStoreService::Gcs,
            bucket: BUCKET.to_owned(),
            endpoint: fake.endpoint.clone(),
            region: String::new(),
            addressing_style: AddressingStyle::Path,
            gcs_auth: GcsAuth::Anonymous,
            timeout: None,
            max_retries: None,
        },
        None,
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("memory-layer");
    // 12 MiB in 5 MiB parts (the service minimum): 5 + 5 + 2.
    let data: Vec<u8> = (0..12 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(&source, &data).unwrap();

    upload_file_streaming(
        &operator,
        "layers/memory",
        &source,
        5 * 1024 * 1024,
        2,
        None,
    )
    .await
    .unwrap();

    assert_eq!(fake.object("layers/memory").unwrap(), data);
    assert_eq!(
        fake.requests_matching("POST /snapshots/layers/memory?uploads"),
        1
    );
    assert_eq!(
        fake.requests_matching("PUT /snapshots/layers/memory?partNumber"),
        3
    );
    assert_eq!(
        fake.requests_matching("POST /snapshots/layers/memory?uploadId"),
        1
    );
}

#[tokio::test]
async fn ranged_reads_return_only_the_requested_bytes() {
    let fake = FakeGcs::start().await;
    let operator = build_object_store_operator(
        &ObjectStoreOperatorConfig {
            service: ObjectStoreService::Gcs,
            bucket: BUCKET.to_owned(),
            endpoint: fake.endpoint.clone(),
            region: String::new(),
            addressing_style: AddressingStyle::Path,
            gcs_auth: GcsAuth::Anonymous,
            timeout: None,
            max_retries: None,
        },
        None,
    )
    .unwrap();
    operator
        .write("layers/lower", (0..=255_u8).collect::<Vec<_>>())
        .await
        .unwrap();

    let slice = operator
        .read_with("layers/lower")
        .range(16..32)
        .await
        .unwrap()
        .to_vec();
    assert_eq!(slice, (16..32_u8).collect::<Vec<_>>());
    assert_eq!(
        operator
            .stat("layers/lower")
            .await
            .unwrap()
            .content_length(),
        256
    );
}

/// A reader that yields its first chunk and then fails, standing for a source
/// that disappears or fails while an upload is in flight.
struct FailingReader {
    first: Vec<u8>,
    sent: bool,
}

impl AsyncRead for FailingReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if !self.sent {
            self.sent = true;
            let take = self.first.len().min(buf.remaining());
            buf.put_slice(&self.first[..take]);
            Poll::Ready(Ok(()))
        } else {
            Poll::Ready(Err(std::io::Error::other("injected upload read failure")))
        }
    }
}

/// Streaming upload must put data in `staging-layers/` before the digest is
/// known: the reader is blocked after its first block until a staging part is
/// observed at the store, and only then yields the rest. The digest is only
/// complete after EOF, so a path that hashed the file first would never see a
/// staging request. After the digest is verified the staged object is copied
/// to the final key byte-for-byte and the provisional object is removed.
#[tokio::test]
async fn layer_upload_reaches_staging_before_the_digest_finishes_and_promotes_exactly() {
    let fake = FakeGcs::start().await;
    let client = client(&fake, "");
    let data: Vec<u8> = (0..(16 * 1024 * 1024))
        .map(|index| (index % 241) as u8)
        .collect();
    let first_len = 12 * 1024 * 1024;
    let (mut writer, reader) = tokio::io::duplex(20 * 1024 * 1024);
    let first = data[..first_len].to_vec();
    let rest = data[first_len..].to_vec();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let writer_task = tokio::spawn(async move {
        writer.write_all(&first).await.unwrap();
        writer.flush().await.unwrap();
        let _ = release_rx.await;
        writer.write_all(&rest).await.unwrap();
        writer.shutdown().await.unwrap();
    });

    let fake_for_watch = fake.clone();
    let watch = async move {
        loop {
            let requests = fake_for_watch.requests();
            let staged_part = requests.iter().any(|request| {
                request.contains("staging-layers/") && request.contains("partNumber")
            });
            if staged_part {
                assert!(
                    requests.iter().all(|request| !request.contains("copyTo")),
                    "the final key must not be promoted before the digest is known: {requests:?}"
                );
                release_tx.send(()).unwrap();
                return requests;
            }
            tokio::task::yield_now().await;
        }
    };

    let (result, during) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            client.put_layer_file_from_reader(
                reader,
                OssUploadArtifact::MemoryLayer,
                None,
                5 * 1024 * 1024,
                2,
            ),
            watch
        )
    })
    .await
    .expect("staging upload must start while the reader is still blocked");
    writer_task.await.unwrap();
    let (digest, reused) = result.expect("staged layer upload");
    assert!(!reused, "a new layer must be promoted, not reused");
    assert_eq!(digest.size, data.len() as u64);
    assert_eq!(digest.sha256, sha256_digest(&data));
    assert!(
        during
            .iter()
            .any(|request| request.contains("staging-layers/")),
        "a staging write must have reached the store before EOF: {during:?}"
    );

    let final_key = gcs_object_key(&format!("managed-layers/{}", digest.sha256));
    assert_eq!(
        fake.object(&final_key).expect("final managed layer"),
        data,
        "the promoted object must be byte-identical to the source"
    );
    assert!(
        fake.object_names()
            .iter()
            .all(|name| !name.contains("staging-layers/")),
        "the provisional object must be removed: {:?}",
        fake.object_names()
    );
    let requests = fake.requests();
    let staged_at = requests
        .iter()
        .position(|request| request.contains("staging-layers/"))
        .expect("staging request");
    let promoted_at = requests
        .iter()
        .position(|request| request.contains("copyTo"))
        .expect("copy request");
    assert!(
        staged_at < promoted_at,
        "upload must precede the final promotion: {requests:?}"
    );
}

#[tokio::test]
async fn put_layer_file_proves_integrity_reuses_existing_and_cleans_staging() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "agentenv/stg");
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("memory-layer");
    let data: Vec<u8> = (0..(64 * 1024)).map(|index| (index % 251) as u8).collect();
    std::fs::write(&source, &data).unwrap();
    let expected_digest = sha256_digest(&data);

    let stored = repository
        .put_layer_file(LayerRole::Memory, &source, LayerDigestExpectation::Unknown)
        .await
        .expect("store layer");
    assert!(!stored.reused);
    assert_eq!(stored.digest.sha256, expected_digest);
    assert_eq!(stored.digest.size, data.len() as u64);
    let final_key = gcs_object_key(&format!("agentenv/stg/managed-layers/{expected_digest}"));
    assert_eq!(fake.object(&final_key).expect("final layer"), data);
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));

    // A known descriptor whose layer is already stored cancels the upload.
    let uploads_before = fake.requests_matching("staging-layers/");
    let copies_before = fake.requests_matching("copyTo");
    let reused = repository
        .put_layer_file(
            LayerRole::Memory,
            &source,
            LayerDigestExpectation::Known(FileDigest {
                size: data.len() as u64,
                sha256: expected_digest.clone(),
            }),
        )
        .await
        .expect("reuse layer");
    assert!(reused.reused);
    assert_eq!(reused.digest.sha256, expected_digest);
    assert_eq!(fake.requests_matching("staging-layers/"), uploads_before);
    assert_eq!(fake.requests_matching("copyTo"), copies_before);

    // A diverging digest fails with IntegrityMismatch and leaves nothing.
    let (pending, control) = crate::digest::manual_pending_digest();
    control.complete(FileDigest {
        size: data.len() as u64,
        sha256: expected_digest.clone(),
    });
    let diverging = repository
        .put_layer_file(
            LayerRole::Memory,
            &source,
            LayerDigestExpectation::Pending {
                digest: pending,
                size: Some(data.len() as u64),
                expected: Some(FileDigest {
                    size: data.len() as u64,
                    sha256: sha256_digest(b"other"),
                }),
            },
        )
        .await
        .expect_err("a diverging digest must fail");
    assert!(
        matches!(diverging, RepositoryError::IntegrityMismatch { .. }),
        "expected IntegrityMismatch, got {diverging:?}"
    );
    assert!(fake
        .object(&gcs_object_key(&format!(
            "agentenv/stg/managed-layers/{}",
            sha256_digest(b"other")
        )))
        .is_none());
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));

    // Without a prior descriptor the upload happens, then the existing final
    // object is detected after the digest is known and the staging is dropped.
    let copies_before_unknown = fake.requests_matching("copyTo");
    let discovered = repository
        .put_layer_file(LayerRole::Memory, &source, LayerDigestExpectation::Unknown)
        .await
        .expect("discover existing layer");
    assert!(discovered.reused);
    assert_eq!(discovered.digest.sha256, expected_digest);
    assert_eq!(fake.requests_matching("copyTo"), copies_before_unknown);
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));
}

#[tokio::test]
async fn known_capture_descriptor_uploads_without_computing_a_digest() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("memory-layer");
    let data: Vec<u8> = (0..(192 * 1024)).map(|index| (index % 239) as u8).collect();
    std::fs::write(&source, &data).unwrap();
    let descriptor = FileDigest {
        size: data.len() as u64,
        sha256: sha256_digest(&data),
    };
    crate::digest::reset_hash_computations_for(&source);

    let stored = repository
        .put_layer_file(
            LayerRole::Memory,
            &source,
            LayerDigestExpectation::Known(descriptor.clone()),
        )
        .await
        .expect("known descriptor upload");
    assert_eq!(stored.digest, descriptor);
    assert_eq!(
        crate::digest::hash_computations_for(&source),
        0,
        "a capture descriptor must not trigger another digest computation"
    );
}

#[tokio::test]
async fn memory_upload_starts_before_the_capture_digest_finishes() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("memory-layer");
    let data: Vec<u8> = (0..(256 * 1024)).map(|index| (index % 241) as u8).collect();
    std::fs::write(&source, &data).unwrap();
    let descriptor = FileDigest {
        size: data.len() as u64,
        sha256: sha256_digest(&data),
    };
    crate::digest::reset_hash_computations_for(&source);
    let (pending, control) = crate::digest::manual_pending_digest();
    let source_for_task = source.clone();
    let size = data.len() as u64;
    let upload = tokio::spawn(async move {
        repository
            .put_layer_file(
                LayerRole::Memory,
                &source_for_task,
                LayerDigestExpectation::Pending {
                    digest: pending,
                    size: Some(size),
                    expected: None,
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                !upload.is_finished(),
                "upload must wait for the capture digest only at promotion"
            );
            let names = fake.object_names();
            if names.iter().any(|name| name.contains("staging-layers/")) {
                assert!(
                    names.iter().all(|name| !name.contains("managed-layers/")),
                    "the final key must not exist before the digest resolves: {names:?}"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("staging upload must start before the digest finishes");
    assert_eq!(fake.requests_matching("copyTo"), 0);

    control.complete(descriptor.clone());
    let stored = upload
        .await
        .expect("join upload task")
        .expect("staged memory upload");
    assert_eq!(stored.digest, descriptor);
    assert!(!stored.reused);
    assert_eq!(
        crate::digest::hash_computations_for(&source),
        0,
        "the pending capture digest is trusted without recomputing it during upload"
    );
    assert_eq!(
        fake.object(&gcs_object_key(&format!(
            "p/managed-layers/{}",
            descriptor.sha256
        )))
        .expect("final managed layer"),
        data
    );
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));
}

#[tokio::test]
async fn cancelling_a_staged_memory_upload_deletes_the_provisional_key() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("memory-layer");
    let data: Vec<u8> = (0..(128 * 1024)).map(|index| (index % 227) as u8).collect();
    std::fs::write(&source, &data).unwrap();
    let (pending, control) = crate::digest::manual_pending_digest();
    let source_for_task = source.clone();
    let size = data.len() as u64;
    let upload = tokio::spawn(async move {
        repository
            .put_layer_file(
                LayerRole::Memory,
                &source_for_task,
                LayerDigestExpectation::Pending {
                    digest: pending,
                    size: Some(size),
                    expected: None,
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if fake
                .object_names()
                .iter()
                .any(|name| name.contains("staging-layers/"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("staging upload must start before cancellation");

    upload.abort();
    let _ = upload.await;
    control.cancel();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if fake
                .object_names()
                .iter()
                .all(|name| !name.contains("staging-layers/"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("cancellation must remove the provisional object");
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("managed-layers/")));
}

#[tokio::test]
async fn interrupted_staging_upload_leaves_no_readable_object_and_cleans_staging() {
    let fake = FakeGcs::start().await;
    let client = client(&fake, "agentenv/stg");
    let reader = FailingReader {
        first: vec![0xAB; 128 * 1024],
        sent: false,
    };
    let error = client
        .put_layer_file_from_reader(reader, OssUploadArtifact::MemoryLayer, None, 64 * 1024, 2)
        .await
        .expect_err("a failed upload must be returned");
    assert!(
        error.to_string().contains("upload"),
        "unexpected error: {error:?}"
    );
    assert!(
        fake.object_names()
            .iter()
            .all(|name| !name.contains("staging-layers/") && !name.contains("managed-layers/")),
        "no object may remain after an interrupted upload: {:?}",
        fake.object_names()
    );
}

#[tokio::test]
async fn staging_layers_are_listed_and_deleted_outside_managed_layers() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let client = client(&fake, "p");
    let orphan_digest = sha256_digest(b"orphan");
    client
        .put_bytes(
            "staging-layers/old-upload",
            b"old".to_vec(),
            OssUploadArtifact::MemoryLayer,
        )
        .await
        .unwrap();
    client
        .put_bytes(
            "staging-layers/recent-upload",
            b"recent".to_vec(),
            OssUploadArtifact::MemoryLayer,
        )
        .await
        .unwrap();
    // A provisional key named like a digest is still never a managed layer nor
    // readable by a resume.
    let digest_named_staging = format!("staging-layers/{orphan_digest}");
    client
        .put_bytes(
            &digest_named_staging,
            b"orphan".to_vec(),
            OssUploadArtifact::MemoryLayer,
        )
        .await
        .unwrap();

    assert!(repository.list_managed_layers().await.unwrap().is_empty());
    assert!(!repository
        .has_blob(&BlobKey::Layer {
            digest: orphan_digest.clone(),
            role: LayerRole::Rootfs,
        })
        .await
        .unwrap());
    let listed = repository.list_staging_layers().await.unwrap();
    assert_eq!(listed.len(), 3);
    assert!(listed
        .iter()
        .all(|object| object.key.starts_with("staging-layers/")));

    repository
        .delete_staging_layer("staging-layers/old-upload")
        .await
        .unwrap();
    repository
        .delete_staging_layer(&digest_named_staging)
        .await
        .unwrap();
    // Deleting a missing provisional object is idempotent.
    repository
        .delete_staging_layer("staging-layers/old-upload")
        .await
        .unwrap();

    let remaining = repository.list_staging_layers().await.unwrap();
    assert_eq!(remaining.len(), 1, "{remaining:?}");
    assert!(remaining[0].key.contains("recent-upload"));
    assert!(repository.list_managed_layers().await.unwrap().is_empty());
    assert!(
        fake.object_names()
            .iter()
            .all(|name| !name.contains("managed-layers/")),
        "an orphan staging object must not create a final key: {:?}",
        fake.object_names()
    );
}

#[tokio::test]
async fn a_failed_native_copy_falls_back_to_streaming_the_staged_object() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("rootfs-layer");
    let data: Vec<u8> = (0..(32 * 1024)).map(|index| (index % 239) as u8).collect();
    std::fs::write(&source, &data).unwrap();
    let expected_digest = sha256_digest(&data);

    fake.set_fail_copy(true);
    let stored = repository
        .put_layer_file(LayerRole::Rootfs, &source, LayerDigestExpectation::Unknown)
        .await
        .expect("streaming copy fallback must promote the layer");
    assert!(!stored.reused);
    assert_eq!(stored.digest.sha256, expected_digest);
    let final_key = gcs_object_key(&format!("p/managed-layers/{expected_digest}"));
    assert_eq!(fake.object(&final_key).expect("final layer"), data);
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));
    let requests = fake.requests();
    assert!(
        requests.iter().any(|request| request.contains("copyTo")),
        "the native copy must have been attempted first: {requests:?}"
    );
    assert!(
        requests.iter().any(|request| {
            request.contains("alt=media") && request.contains("staging-layers/")
        }),
        "the fallback must read the staged object: {requests:?}"
    );
}

#[tokio::test]
async fn a_staged_upload_with_wrong_expected_size_leaves_no_final_object() {
    let fake = FakeGcs::start().await;
    let repository = repository(&fake, "p");
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("memory-layer");
    let data: Vec<u8> = (0..4096).map(|index| (index % 233) as u8).collect();
    std::fs::write(&source, &data).unwrap();
    let digest = sha256_digest(&data);

    let error = repository
        .put_layer_file(
            LayerRole::Memory,
            &source,
            LayerDigestExpectation::Known(FileDigest {
                size: data.len() as u64 + 1,
                sha256: digest.clone(),
            }),
        )
        .await
        .expect_err("a size mismatch must fail");
    assert!(
        matches!(error, RepositoryError::Backend { .. }),
        "unexpected error: {error:?}"
    );
    let final_key = gcs_object_key(&format!("p/managed-layers/{digest}"));
    assert!(fake.object(&final_key).is_none());
    assert!(fake
        .object_names()
        .iter()
        .all(|name| !name.contains("staging-layers/")));
}
