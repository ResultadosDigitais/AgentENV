//! Cold migration: export fences the source, import relaunches under the same
//! ID, commit and abort settle the source.

use super::*;

type MigrationOrchestrator =
    TestOrchestrator<InMemoryMetadataStore, MockBackendFactory, RecordingPersister>;

fn migration_orchestrator(persister: RecordingPersister) -> Arc<MigrationOrchestrator> {
    make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister,
    )
}

/// A paused sandbox whose backend can publish from its pause, with metadata a
/// migration must carry.
async fn add_exportable_paused_sandbox(
    orchestrator: &MigrationOrchestrator,
    generation: &Path,
) -> anyhow::Result<SandboxId> {
    let sandbox_id = SandboxId::new();
    let mut metadata = paused_resume_metadata(sandbox_id);
    metadata.paused_state = Some(Arc::new(PublishablePausedState {
        manifest: publishable_manifest(generation),
    }));
    metadata.user_metadata = Some(HashMap::from([("team".to_string(), "pf".to_string())]));
    metadata.secure = true;
    metadata.auto_resume = true;
    orchestrator.store.add(metadata).await?;
    Ok(sandbox_id)
}

async fn state_of(
    orchestrator: &MigrationOrchestrator,
    sandbox_id: SandboxId,
) -> Option<SandboxState> {
    orchestrator
        .get_sandbox(&sandbox_id)
        .await
        .expect("store read")
        .map(|metadata| metadata.state)
}

async fn export_ok(
    orchestrator: &Arc<MigrationOrchestrator>,
    sandbox_id: SandboxId,
) -> Result<(SandboxMetadata, SandboxState)> {
    orchestrator
        .export_paused_for_migration(sandbox_id, |metadata, _captured| async move {
            Ok(metadata.state)
        })
        .await
}

#[tokio::test]
async fn export_publishes_under_publishing_and_fences_the_sandbox() -> anyhow::Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = migration_orchestrator(persister.clone());
    let generation = TempDir::new()?;
    let sandbox_id = add_exportable_paused_sandbox(&orchestrator, generation.path()).await?;

    let (exported, published_under) = export_ok(&orchestrator, sandbox_id).await?;

    assert_eq!(published_under, SandboxState::Publishing);
    assert_eq!(exported.id, sandbox_id);
    assert_eq!(
        exported.user_metadata,
        Some(HashMap::from([("team".to_string(), "pf".to_string())]))
    );
    assert_eq!(
        state_of(&orchestrator, sandbox_id).await,
        Some(SandboxState::MigratingOut)
    );
    assert_eq!(persister.calls(), vec![RecordingCall::MarkMigratingOut]);
    assert!(
        !orchestrator.list_sandbox_ids().await?.contains(&sandbox_id),
        "a migrating-out sandbox must leave the heartbeat"
    );
    assert!(!generation.path().join("publish.lease").exists());

    let error = orchestrator
        .resume_sandbox(sandbox_id, NewTimeout::UseExisting)
        .await
        .expect_err("a fenced sandbox never resumes here");
    assert!(matches!(
        error,
        OrchestratorError::InvalidSandboxState {
            state: SandboxState::MigratingOut,
            ..
        }
    ));
    orchestrator
        .delete_sandbox(sandbox_id)
        .await
        .expect_err("a fenced sandbox is not deleted here");
    assert_eq!(
        state_of(&orchestrator, sandbox_id).await,
        Some(SandboxState::MigratingOut)
    );
    Ok(())
}

#[tokio::test]
async fn export_failures_leave_the_sandbox_paused() -> anyhow::Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = migration_orchestrator(persister.clone());
    let generation = TempDir::new()?;
    let sandbox_id = add_exportable_paused_sandbox(&orchestrator, generation.path()).await?;

    // The publication fails: nothing is fenced.
    orchestrator
        .export_paused_for_migration(sandbox_id, |_, _| async {
            Err::<(), _>(OrchestratorError::InternalError(
                "upload failed".to_string(),
            ))
        })
        .await
        .expect_err("the publication failure propagates");
    assert_eq!(
        state_of(&orchestrator, sandbox_id).await,
        Some(SandboxState::Paused)
    );
    assert!(persister.calls().is_empty());

    // The durable mark fails: the publication happened but the fence did not.
    persister.fail_next(RecordingCall::MarkMigratingOut);
    export_ok(&orchestrator, sandbox_id)
        .await
        .expect_err("an unfenced export is refused");
    assert_eq!(
        state_of(&orchestrator, sandbox_id).await,
        Some(SandboxState::Paused)
    );
    assert!(orchestrator.list_sandbox_ids().await?.contains(&sandbox_id));
    Ok(())
}

#[tokio::test]
async fn export_refuses_volume_mounts_and_non_paused_sandboxes() -> anyhow::Result<()> {
    setup();
    let orchestrator = migration_orchestrator(RecordingPersister::default());
    let generation = TempDir::new()?;
    let with_volume = add_exportable_paused_sandbox(&orchestrator, generation.path()).await?;
    orchestrator
        .store
        .update_if_state(&with_volume, &[SandboxState::Paused], |metadata| {
            metadata
                .volume_mounts
                .insert("/data".to_string(), "vol-1".to_string());
        })
        .await?;
    let error = export_ok(&orchestrator, with_volume)
        .await
        .expect_err("volumes are node-local");
    assert!(matches!(
        error,
        OrchestratorError::PausedSnapshotUnavailable { .. }
    ));
    assert_eq!(
        state_of(&orchestrator, with_volume).await,
        Some(SandboxState::Paused)
    );

    let running = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    let error = export_ok(&orchestrator, running.id)
        .await
        .expect_err("only a paused sandbox migrates");
    assert!(matches!(
        error,
        OrchestratorError::InvalidSandboxState {
            state: SandboxState::Running,
            ..
        }
    ));
    Ok(())
}

#[tokio::test]
async fn abort_returns_the_sandbox_to_paused_and_is_idempotent() -> anyhow::Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = migration_orchestrator(persister.clone());
    let generation = TempDir::new()?;
    let sandbox_id = add_exportable_paused_sandbox(&orchestrator, generation.path()).await?;
    export_ok(&orchestrator, sandbox_id).await?;

    orchestrator.abort_migration_out(sandbox_id).await?;
    orchestrator.abort_migration_out(sandbox_id).await?;

    assert_eq!(
        state_of(&orchestrator, sandbox_id).await,
        Some(SandboxState::Paused)
    );
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::MarkMigratingOut,
            RecordingCall::RollbackMigratingOut
        ]
    );
    assert!(orchestrator.list_sandbox_ids().await?.contains(&sandbox_id));
    Ok(())
}

#[tokio::test]
async fn commit_drops_the_local_copy_and_only_from_migrating_out() -> anyhow::Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = migration_orchestrator(persister.clone());
    let generation = TempDir::new()?;
    let sandbox_id = add_exportable_paused_sandbox(&orchestrator, generation.path()).await?;

    let error = orchestrator
        .commit_migration_out(sandbox_id)
        .await
        .expect_err("a paused sandbox that was never exported is not committed");
    assert!(matches!(
        error,
        OrchestratorError::InvalidSandboxState {
            state: SandboxState::Paused,
            ..
        }
    ));

    export_ok(&orchestrator, sandbox_id).await?;
    orchestrator.commit_migration_out(sandbox_id).await?;

    assert_eq!(state_of(&orchestrator, sandbox_id).await, None);
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::MarkMigratingOut,
            RecordingCall::DeleteRecordAndArtifacts
        ]
    );
    let error = orchestrator
        .commit_migration_out(sandbox_id)
        .await
        .expect_err("a second commit finds nothing");
    assert!(matches!(error, OrchestratorError::SandboxNotFound(id) if id == sandbox_id));
    Ok(())
}

#[tokio::test]
async fn import_relaunches_the_sandbox_under_its_own_id() -> anyhow::Result<()> {
    setup();
    let orchestrator = migration_orchestrator(RecordingPersister::default());
    let sandbox_id = SandboxId::new();
    let source = SandboxMetadata {
        id: sandbox_id,
        state: SandboxState::Paused,
        user_metadata: Some(HashMap::from([("team".to_string(), "pf".to_string())])),
        auto_resume: true,
        secure: true,
        timeout: Some(Duration::from_secs(600)),
        timeout_action: SandboxTimeoutAction::Pause,
        ..Default::default()
    };

    let imported = orchestrator
        .import_migrated_sandbox(source.clone(), RunnableSnapshot::mock())
        .await?;

    assert_eq!(imported.id, sandbox_id);
    assert_eq!(imported.state, SandboxState::Running);
    assert_eq!(imported.user_metadata, source.user_metadata);
    assert!(imported.auto_resume);
    assert!(imported.secure);
    assert!(matches!(
        imported.timeout_action,
        SandboxTimeoutAction::Pause
    ));
    assert!(orchestrator.list_sandbox_ids().await?.contains(&sandbox_id));

    let error = orchestrator
        .import_migrated_sandbox(source, RunnableSnapshot::mock())
        .await
        .expect_err("a sandbox this node already runs is not imported twice");
    assert!(matches!(
        error,
        OrchestratorError::InvalidSandboxState {
            state: SandboxState::Running,
            ..
        }
    ));
    Ok(())
}

#[tokio::test]
async fn import_releases_a_stale_migrating_out_copy_first() -> anyhow::Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = migration_orchestrator(persister.clone());
    let generation = TempDir::new()?;
    let sandbox_id = add_exportable_paused_sandbox(&orchestrator, generation.path()).await?;
    let (exported, _) = export_ok(&orchestrator, sandbox_id).await?;

    // The commit never reached this node and the sandbox comes back to it.
    let imported = orchestrator
        .import_migrated_sandbox(exported, RunnableSnapshot::mock())
        .await?;

    assert_eq!(imported.id, sandbox_id);
    assert_eq!(
        state_of(&orchestrator, sandbox_id).await,
        Some(SandboxState::Running)
    );
    assert!(persister
        .calls()
        .contains(&RecordingCall::DeleteRecordAndArtifacts));
    Ok(())
}
