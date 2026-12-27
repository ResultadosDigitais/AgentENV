use std::path::{Path, PathBuf};
use std::sync::Arc;

use agentenv::cfg::ConfigManager;
use agentenv::image::ImageResolver;
use agentenv::repository::Repository;
use agentenv::sandbox::{FirecrackerSandboxConfig, OverlaybdConfig, UblkDeviceManager};
use agentenv::snapshot::backends::{PosixFsBackend, PosixFsBackendConfig};
use agentenv::snapshot::SnapshotManager;
use agentenv::template::{TemplateBuildSpec, TemplateBuilder};
use anyhow::Result;
use tokio::sync::OnceCell;

/// Default suite rootfs when the environment does not override it. A local run
/// pulls this tag from ghcr.io; the fork CI exports `AENV_TEST_ROOTFS_IMAGE`
/// with the digest pinned in `config/build_deps.lock.toml`, so the suite pulls
/// the private Artifact Registry mirror instead of ghcr.io (which failed PR #30
/// with HTTP 429 TOOMANYREQUESTS under anonymous rate limiting).
const TEST_ROOTFS_IMAGE: &str = "ghcr.io/linuxserver/baseimage-ubuntu:noble";
/// Environment variable the CI uses to point the suite at the mirrored rootfs.
const TEST_ROOTFS_IMAGE_ENV: &str = "AENV_TEST_ROOTFS_IMAGE";
static DEFAULT_ROOTFS_IMAGE_CONFIG: OnceCell<PathBuf> = OnceCell::const_new();

/// Resolve the suite rootfs reference from an optional environment value.
///
/// A trimmed, non-empty value wins; an absent, empty or whitespace-only value
/// falls back to [`TEST_ROOTFS_IMAGE`], so a local run never gains a dependency
/// on GCP and never resolves an empty reference.
fn test_rootfs_image_from(value: Option<&str>) -> String {
    match value.map(str::trim) {
        Some(value) if !value.is_empty() => value.to_string(),
        _ => TEST_ROOTFS_IMAGE.to_string(),
    }
}

fn test_rootfs_image() -> String {
    test_rootfs_image_from(std::env::var(TEST_ROOTFS_IMAGE_ENV).ok().as_deref())
}

/// Standard setup for integration tests.
///
/// Initializes logging, resolves the default template rootfs image, and
/// initializes the global ublk device manager (spawning the daemon if ublk is
/// enabled in the config). Safe to call multiple times within the same process.
pub async fn setup() {
    let config = setup_runtime_only().await;
    DEFAULT_ROOTFS_IMAGE_CONFIG
        .get_or_init(|| async {
            let image = test_rootfs_image();
            let resolved = ImageResolver::new(config)
                .resolve(&image)
                .await
                .expect("failed to resolve default template rootfs image");
            resolved.overlaybd_config_path
        })
        .await;
}

/// Initialize logging, config, and the global ublk manager without resolving a
/// registry image.
pub async fn setup_runtime_only() -> &'static agentenv::cfg::AppConfig {
    agentenv::logging::init_for_tests();
    std::env::set_var(
        "AENV_SANDBOX_ACCESS_TOKEN_HASH_SEED",
        "integration-test-seed",
    );
    let config = ConfigManager::init_global()
        .expect("config manager")
        .config();
    UblkDeviceManager::init_global_from_config(config)
        .await
        .expect("failed to initialize ublk device manager");
    config
}

#[allow(dead_code)]
pub fn default_rootfs_template_build_spec() -> TemplateBuildSpec {
    let image_config_path = DEFAULT_ROOTFS_IMAGE_CONFIG
        .get()
        .expect("common::setup() must run before using the default rootfs image config")
        .clone();
    TemplateBuildSpec::new().from_overlaybd_config(image_config_path)
}

#[allow(dead_code)]
pub fn default_rootfs_template_build_spec_with_image_config() -> (TemplateBuildSpec, PathBuf) {
    let image_config_path = DEFAULT_ROOTFS_IMAGE_CONFIG
        .get()
        .expect("common::setup() must run before using the default rootfs image config")
        .clone();
    (
        TemplateBuildSpec::new().from_overlaybd_config(image_config_path.clone()),
        image_config_path,
    )
}

#[allow(dead_code)]
pub fn default_sandbox_config() -> Result<FirecrackerSandboxConfig> {
    let image_config_path = DEFAULT_ROOTFS_IMAGE_CONFIG
        .get()
        .expect("common::setup() must run before using the default rootfs image config")
        .clone();
    FirecrackerSandboxConfig::from_global_config_with_user_image(OverlaybdConfig {
        image_config_path,
        read_only: false,
        runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
    })
}

#[allow(dead_code)]
pub fn snapshot_test_parts(root: &Path) -> (TemplateBuilder, SnapshotManager, Arc<dyn Repository>) {
    let backend = PosixFsBackend::new(PosixFsBackendConfig {
        root: root.join("repository"),
        cache_root: Some(root.join("runtime-cache")),
        runtime_cache_root: Some(root.join("runtime-cache").join("runtime")),
    })
    .expect("posix backend");
    let repository = backend.repository();
    let runtime_resolver = backend.runtime_resolver();
    let snapshot_manager = Arc::new(SnapshotManager::from_parts(
        Arc::clone(&repository),
        Arc::clone(&runtime_resolver),
        None,
    ));
    (
        TemplateBuilder::new(),
        snapshot_manager.as_ref().clone(),
        repository,
    )
}

#[cfg(test)]
mod tests {
    use super::{test_rootfs_image_from, TEST_ROOTFS_IMAGE};

    #[test]
    fn test_rootfs_image_env_override_wins_and_empty_falls_back() {
        assert_eq!(
            test_rootfs_image_from(Some(
                "  us-central1-docker.pkg.dev/rd-sre-stg-01/agentenv/agentenv-test-rootfs@sha256:abc  "
            )),
            "us-central1-docker.pkg.dev/rd-sre-stg-01/agentenv/agentenv-test-rootfs@sha256:abc"
        );
        assert_eq!(test_rootfs_image_from(Some("")), TEST_ROOTFS_IMAGE);
        assert_eq!(test_rootfs_image_from(Some("   ")), TEST_ROOTFS_IMAGE);
        assert_eq!(test_rootfs_image_from(None), TEST_ROOTFS_IMAGE);
    }
}
