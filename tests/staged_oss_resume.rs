mod common;

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use agentenv::cfg::{
    ConfigManager, OssAddressingStyle, OssBackendConfig, SnapshotPublishCompressionConfig,
};
use agentenv::sandbox::{
    CapturedSandboxSnapshot, FirecrackerSandbox, ProcessOpts, SandboxBackend, SandboxExecutor,
    SandboxLaunchConfig,
};
use agentenv::snapshot::backends::OssBackend;
use agentenv::snapshot::{
    OverlaybdLayerRef, SnapshotAlias, SnapshotId, SnapshotManager, SnapshotPublishMetadata,
    SnapshotPublishSource, SnapshotRecord, SnapshotRuntimeVersions,
};
use agentenv::types::{SandboxId, SandboxResources};
use agentenv_test_support::minio::{MinioFixture, MINIO_PASS, MINIO_USER};
use anyhow::{bail, Context, Result};
use tempfile::tempdir;

fn sample_runtime_versions() -> SnapshotRuntimeVersions {
    SnapshotRuntimeVersions {
        kernel_version: "kernel".to_string(),
        firecracker_version: "fc".to_string(),
        envd_version: "envd".to_string(),
        tools_drive_version: ConfigManager::global_config()
            .resolved_tools_version()
            .to_string(),
    }
}

async fn write_guest_file(sandbox: &FirecrackerSandbox, path: &str, contents: &str) -> Result<()> {
    let escaped_path = path.replace('\'', "'\\''");
    let escaped_contents = contents.replace('\'', "'\\''");
    let command = format!(
        "mkdir -p \"$(dirname '{escaped_path}')\" && printf '%s' '{escaped_contents}' > '{escaped_path}'"
    );
    let output = sandbox.run_command("sh", &["-lc", &command]).await?;
    if output.exit_code != 0 {
        bail!("write guest file {path} failed: {}", output.stderr);
    }
    Ok(())
}

async fn assert_guest_file(
    sandbox: &FirecrackerSandbox,
    path: &str,
    expected_contents: &str,
) -> Result<()> {
    let output = sandbox.run_command("cat", &[path]).await?;
    if output.exit_code != 0 {
        bail!(
            "read guest file {path} failed (exit {}): {}",
            output.exit_code,
            output.stderr
        );
    }
    assert_eq!(
        output.stdout, expected_contents,
        "guest file {path} contents changed"
    );
    Ok(())
}

async fn publish_captured_snapshot_for_test(
    snapshot_manager: &SnapshotManager,
    alias: &str,
    source_sandbox_id: SandboxId,
    captured_snapshot: CapturedSandboxSnapshot,
) -> Result<SnapshotRecord> {
    Ok(agentenv::sandbox::publish_captured(
        snapshot_manager,
        SnapshotPublishMetadata {
            id: SnapshotId::generate(),
            alias: Some(SnapshotAlias::parse(alias)?),
            source: SnapshotPublishSource::Sandbox {
                source_sandbox_id: source_sandbox_id.to_string(),
                source_sandbox_metadata: None,
            },
            context: agentenv::snapshot::CommandContext::default(),
            startup: None,
            resources: SandboxResources {
                cpu_count: 1,
                memory_mib: 128,
                disk_size_mib: 0,
                memory_request_mib: None,
            },
            runtime_versions: sample_runtime_versions(),
            virtualization_mode: ConfigManager::global_config().virtualization_mode,
            image_configs: agentenv::types::ImageConfigs::new(),
            volume_snapshots: Vec::new(),
            custom_extension_params: None,
        },
        captured_snapshot,
    )
    .await?)
}

fn unique_alias_for_test(prefix: &str) -> String {
    format!(
        "{prefix}_{:x}{:x}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}

fn nested_table<'a>(root: &'a mut toml::Table, path: &[&str]) -> Result<&'a mut toml::Table> {
    let Some((head, rest)) = path.split_first() else {
        return Ok(root);
    };
    if !root.contains_key(*head) {
        root.insert((*head).to_string(), toml::Value::Table(toml::Table::new()));
    }
    let child = root
        .get_mut(*head)
        .and_then(toml::Value::as_table_mut)
        .with_context(|| format!("{head} must be a TOML table"))?;
    nested_table(child, rest)
}

/// Writes a copy of the shared test configuration with the OSS repository
/// pointing at MinIO and both overlaybd global configs in the temporary home.
fn write_oss_test_config(
    fixture: &MinioFixture,
    config_path: &Path,
    home: &Path,
    prefix: &str,
) -> Result<()> {
    let default_config = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("config")
        .join("default.toml");
    let mut value: toml::Value = toml::from_str(&std::fs::read_to_string(&default_config)?)?;
    let root = value
        .as_table_mut()
        .context("config root must be a table")?;

    let snapshot = nested_table(root, &["snapshot"])?;
    snapshot.insert(
        "repository_backend".to_string(),
        toml::Value::String("oss".to_string()),
    );

    let oss = nested_table(root, &["backend", "oss"])?;
    oss.insert(
        "endpoint".to_string(),
        toml::Value::String(fixture.endpoint.clone()),
    );
    oss.insert(
        "bucket".to_string(),
        toml::Value::String(fixture.bucket.clone()),
    );
    oss.insert(
        "prefix".to_string(),
        toml::Value::String(prefix.to_string()),
    );
    oss.insert(
        "region".to_string(),
        toml::Value::String(fixture.region.clone()),
    );
    oss.insert(
        "access_key_id".to_string(),
        toml::Value::String(MINIO_USER.to_string()),
    );
    oss.insert(
        "access_key_secret".to_string(),
        toml::Value::String(MINIO_PASS.to_string()),
    );
    oss.insert(
        "addressing_style".to_string(),
        toml::Value::String("path".to_string()),
    );
    oss.insert("cache_max_size_gb".to_string(), toml::Value::Integer(1));

    let overlaybd_dir = home.join("overlaybd");
    let rootfs_global = overlaybd_dir.join("overlaybd-global.json");
    let memory_global = overlaybd_dir.join("mem-overlaybd-global.json");
    nested_table(root, &["ublk", "overlaybd"])?.insert(
        "global_config_path".to_string(),
        toml::Value::String(rootfs_global.display().to_string()),
    );
    nested_table(root, &["memory_snapshot"])?.insert(
        "overlaybd_global_config_path".to_string(),
        toml::Value::String(memory_global.display().to_string()),
    );

    std::fs::write(config_path, toml::to_string(&value)?)?;
    Ok(())
}

fn remove_dir_if_exists(path: &Path) -> Result<()> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove {}", path.display())),
    }
}

fn clear_dir(path: &Path) -> Result<()> {
    remove_dir_if_exists(path)?;
    std::fs::create_dir_all(path).with_context(|| format!("create {}", path.display()))
}

/// Every lower must be a managed remote layer bound to a local cache directory
/// that does not exist yet, so the runtime has to fetch it from the store.
fn assert_lowers_need_the_store(image_config_path: &Path) -> Result<()> {
    let config: serde_json::Value = serde_json::from_slice(
        &std::fs::read(image_config_path)
            .with_context(|| format!("read {}", image_config_path.display()))?,
    )?;
    let repo_blob_url = config["repoBlobUrl"]
        .as_str()
        .context("image config must carry repoBlobUrl")?;
    assert!(
        repo_blob_url.starts_with("s3://"),
        "image config must read from OSS: {repo_blob_url}"
    );
    let lowers = config["lowers"]
        .as_array()
        .context("image config must carry lowers")?;
    assert!(!lowers.is_empty(), "image config must name its lowers");
    for lower in lowers {
        assert_eq!(
            lower["file"], "",
            "clean node must not bind a local layer file: {lower}"
        );
        let dir = lower["dir"]
            .as_str()
            .context("managed lower must carry a cache dir")?;
        assert!(
            !dir.is_empty(),
            "managed lower cache dir must be set: {lower}"
        );
        assert!(
            !Path::new(dir).exists(),
            "clean node cache dir {dir} must not exist before the resume"
        );
    }
    Ok(())
}

#[tokio::test]
async fn staged_oss_publication_resumes_on_a_clean_node_with_process_memory_and_files() -> Result<()>
{
    let fixture = MinioFixture::start().await?;
    let workspace = tempdir()?;
    let home = workspace.path().join("home");
    let runtime = workspace.path().join("run");
    let config_dir = workspace.path().join("config");
    std::fs::create_dir_all(&home)?;
    std::fs::create_dir_all(&runtime)?;
    std::fs::create_dir_all(&config_dir)?;

    let prefix = format!("snapshots/integration-{}", SnapshotId::generate());
    let config_path = config_dir.join("test.toml");
    write_oss_test_config(&fixture, &config_path, &home, &prefix)?;
    std::env::set_var("AENV_CONFIG_PATH", &config_path);
    std::env::set_var("AENV_HOME_PATH", &home);
    std::env::set_var("AENV_RUNTIME_PATH", &runtime);
    std::env::set_var(
        "AENV_SNAPSHOT_LOCAL_CACHE_PATH",
        home.join("snapshot-local-cache"),
    );
    std::env::set_var(
        "AENV_SANDBOX_ACCESS_TOKEN_HASH_SEED",
        "integration-test-seed",
    );

    // Generate the overlaybd global configs from the server's own path before
    // the process-wide configuration and ublk daemon are initialized, so the
    // daemon opening remote layers knows the MinIO backend.
    let config = ConfigManager::new_from_path(&config_path)?;
    agentenv::setup::write_generated_overlaybd_global_configs(config.config(), None)?;
    common::setup().await;

    let oss = OssBackendConfig {
        endpoint: fixture.endpoint.clone(),
        bucket: fixture.bucket.clone(),
        prefix: Some(prefix.clone()),
        credential_process: None,
        access_key_id: Some(MINIO_USER.to_string()),
        access_key_secret: Some(MINIO_PASS.to_string()),
        security_token: None,
        region: Some(fixture.region.clone()),
        addressing_style: Some(OssAddressingStyle::Path),
        cache_max_size_gb: Some(1),
    };
    let compression = SnapshotPublishCompressionConfig {
        enabled: false,
        ..Default::default()
    };
    let (repository, resolver) = OssBackend::new_with_publish_compression(
        &oss,
        workspace.path().join("node-one-cache"),
        &compression,
    )?
    .into_parts();
    let repository_check = repository.clone();
    let snapshot_manager = SnapshotManager::from_parts(repository, resolver, None);

    let mut sandbox_config = common::default_sandbox_config()?;
    sandbox_config.vcpu_count = 1;
    sandbox_config.mem_size_mib = 128;
    let mut original = FirecrackerSandbox::new(sandbox_config)?;
    original.start().await?;

    write_guest_file(&original, "/tmp/agentenv-staging/base.txt", "file-state").await?;
    write_guest_file(
        &original,
        "/dev/shm/agentenv-staging-memory.txt",
        "memory-state",
    )
    .await?;
    let long_running = original
        .start_process("sleep", &["3600"], &ProcessOpts::default())
        .await?;
    let long_running_pid = long_running.pid();

    let captured = SandboxBackend::snapshot(
        &mut original,
        agentenv::snapshot::SnapshotCaptureMode::ForPublication {
            repository: repository_check.clone(),
        },
    )
    .await?;
    let record = publish_captured_snapshot_for_test(
        &snapshot_manager,
        &unique_alias_for_test("staged_oss_clean_node"),
        SandboxId::new(),
        captured,
    )
    .await?;
    assert!(
        repository_check.list_staging_layers().await?.is_empty(),
        "staging-layers/ must be empty after a successful publication"
    );
    let committed = record
        .committed
        .as_ref()
        .context("published snapshot must be committed")?;
    let mut digests: Vec<String> = committed
        .memory_layers
        .iter()
        .map(|layer| layer.digest.clone())
        .collect();
    for layer in &committed.rootfs_layers {
        if let OverlaybdLayerRef::Managed(managed) = layer {
            digests.push(managed.digest.clone());
        }
    }
    assert!(!digests.is_empty(), "published snapshot must have layers");
    for digest in digests {
        assert!(
            fixture
                .object_exists(&format!("{prefix}/managed-layers/{digest}"))
                .await?,
            "managed layer {digest} must be in the object store"
        );
    }
    drop(long_running);
    original.stop().await?;
    drop(original);

    // Make node two genuinely clean: drop the first node's artifact cache,
    // local captured layers, snapshot artifacts, image cache layers and the
    // daemon's remote-block caches so every layer must come from MinIO.
    remove_dir_if_exists(&workspace.path().join("node-one-cache"))?;
    remove_dir_if_exists(&home.join("snapshot-local-cache"))?;
    remove_dir_if_exists(&home.join("firecracker-work"))?;
    let image_cache = home.join("image-cache");
    clear_dir(&image_cache.join("commits"))?;
    clear_dir(&image_cache.join("remote-blocks"))?;
    clear_dir(&image_cache.join("memory-blocks"))?;

    let (repository_two, resolver_two) = OssBackend::new_with_publish_compression(
        &oss,
        workspace.path().join("node-two-cache"),
        &compression,
    )?
    .into_parts();
    let manager_two = SnapshotManager::from_parts(repository_two, resolver_two, None);
    let runnable = manager_two
        .load_runnable(record.id.to_string())
        .await?
        .context("snapshot must resolve on a clean node")?;
    assert_lowers_need_the_store(runnable.manifest().memory.image_config_path.as_path())?;
    assert_lowers_need_the_store(runnable.manifest().rootfs.image_config_path.as_path())?;
    let launch_config = SandboxLaunchConfig {
        sandbox_id: SandboxId::new(),
        snapshot_id: runnable.record().id.to_string(),
        env_vars: None,
        network: None,
        extra_mmds: serde_json::Map::new(),
        extra_drives: Vec::new(),
        extra_drives_in_snapshot: false,
        custom_extension_params: None,
        envd_access_token: None,
    };
    let mut resumed = FirecrackerSandbox::from_snapshot(&runnable, &launch_config)?;
    resumed.start().await?;

    let process_check = resumed
        .run_command(
            "sh",
            &[
                "-lc",
                &format!(
                    "test -d /proc/{long_running_pid} && tr '\\0' ' ' < /proc/{long_running_pid}/cmdline"
                ),
            ],
        )
        .await?;
    assert_eq!(
        process_check.exit_code, 0,
        "the guest process {long_running_pid} must survive the resume: {}",
        process_check.stderr
    );
    assert!(
        process_check.stdout.contains("sleep"),
        "the restored process must still be the sleeping process: {}",
        process_check.stdout
    );
    assert_guest_file(
        &resumed,
        "/dev/shm/agentenv-staging-memory.txt",
        "memory-state",
    )
    .await?;
    assert_guest_file(&resumed, "/tmp/agentenv-staging/base.txt", "file-state").await?;

    resumed.stop().await?;
    Ok(())
}
