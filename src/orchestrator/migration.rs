//! Cold migration of a paused sandbox from this node to another one.
//!
//! A migration is three calls the gateway makes, in order, against two nodes:
//!
//! 1. **export** on the source: the paused generation is published as a
//!    durable snapshot (the same publication `POST /sandboxes/{id}/snapshots`
//!    makes from a paused sandbox) and the sandbox is fenced in
//!    [`SandboxState::MigratingOut`], durably marked in the persister.
//! 2. **import** on the target: the same sandbox ID is launched from that
//!    snapshot, carrying the source's timeout policy, metadata, network policy
//!    and resource limits.
//! 3. **commit** on the source drops the local record and artifacts; **abort**
//!    returns the sandbox to [`SandboxState::Paused`] when the import failed.
//!
//! The fence is what keeps one sandbox from running on two nodes: a
//! migrating-out sandbox refuses resume, publication and delete, is left out of
//! the heartbeat so the scheduler binding stays on the target, and a record
//! still marked at boot is discarded instead of loaded as resumable.

use std::collections::HashMap;
use std::sync::Arc;

use tracing::{info, warn};

use super::Orchestrator;
use crate::image::cache::RuntimeImageOwner;
use crate::orchestrator::persistence::SandboxPersister;
use crate::orchestrator::resize::ResourceRequest;
use crate::orchestrator::store::{MetadataStore, SandboxMetadata, StoreError};
use crate::orchestrator::types::{
    CreateSandboxRequest, SandboxLaunchSource, SandboxLifecycleEventType, SandboxState,
};
use crate::orchestrator::{OrchestratorError, Result};
use crate::sandbox::SandboxBackendFactory;
use crate::snapshot::RunnableSnapshot;
use crate::types::SandboxId;

impl<S, F, P> Orchestrator<S, F, P>
where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    /// Publishes a PAUSED sandbox for a cold migration and fences it here.
    ///
    /// `publish` stores the paused generation exactly like a paused snapshot
    /// publication; on success the sandbox ends in `MigratingOut` and the
    /// returned metadata is what the target node needs to launch it. Any
    /// failure settles the sandbox back to `Paused`. A sandbox with persistent
    /// volume mounts is refused: its volumes live on this node.
    pub async fn export_paused_for_migration<T, Cb, Fut>(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        publish: Cb,
    ) -> Result<(SandboxMetadata, T)>
    where
        Cb: FnOnce(SandboxMetadata, crate::sandbox::CapturedSandboxSnapshot) -> Fut
            + Send
            + 'static,
        Fut: std::future::Future<Output = Result<T>> + Send,
        T: Send + 'static,
    {
        let this = Arc::clone(self);
        self.run_cancellation_safe("migration_export", sandbox_id, async move {
            this.export_paused_for_migration_inner(sandbox_id, publish)
                .await
        })
        .await
    }

    async fn export_paused_for_migration_inner<T, Cb, Fut>(
        &self,
        sandbox_id: SandboxId,
        publish: Cb,
    ) -> Result<(SandboxMetadata, T)>
    where
        Cb: FnOnce(SandboxMetadata, crate::sandbox::CapturedSandboxSnapshot) -> Fut
            + Send
            + 'static,
        Fut: std::future::Future<Output = Result<T>> + Send,
        T: Send + 'static,
    {
        self.ensure_accepting_lifecycle_operations()?;
        let metadata = self
            .store
            .get(&sandbox_id)
            .await?
            .ok_or(OrchestratorError::SandboxNotFound(sandbox_id))?;
        if !metadata.volume_mounts.is_empty() {
            return Err(OrchestratorError::PausedSnapshotUnavailable {
                sandbox_id,
                reason: "a sandbox with persistent volume mounts cannot migrate: its volumes live on this node".to_string(),
            });
        }

        self.enter_publishing(sandbox_id).await?;
        let published = match self
            .publish_paused_snapshot_guarded(sandbox_id, publish)
            .await
        {
            Ok(published) => published,
            Err(error) => {
                self.leave_publishing(sandbox_id).await;
                return Err(error);
            }
        };

        // The durable mark comes first: once it is written a restart can no
        // longer bring the sandbox back as resumable here.
        if let Err(error) = self.persister.mark_migrating_out(&sandbox_id).await {
            self.leave_publishing(sandbox_id).await;
            return Err(OrchestratorError::InternalError(format!(
                "failed to fence the migrating sandbox: {error:#}"
            )));
        }
        if let Err(error) = self
            .store
            .update_state_if_state(
                &sandbox_id,
                SandboxState::MigratingOut,
                &[SandboxState::Publishing],
            )
            .await
        {
            if let Err(rollback) = self.persister.rollback_migrating_out(&sandbox_id).await {
                warn!(
                    sandbox_id = %sandbox_id,
                    error = %rollback,
                    "failed to roll back the migrating-out mark"
                );
            }
            self.leave_publishing(sandbox_id).await;
            return Err(OrchestratorError::from(error));
        }

        let metadata = self
            .store
            .get(&sandbox_id)
            .await?
            .ok_or(OrchestratorError::SandboxNotFound(sandbox_id))?;
        info!(sandbox_id = %sandbox_id, "paused sandbox exported for cold migration");
        Ok((metadata, published))
    }

    /// Drops the local copy of a sandbox another node now runs.
    ///
    /// Only a `MigratingOut` sandbox can be committed; an unknown sandbox is
    /// reported as not found so a retried commit is harmless.
    pub async fn commit_migration_out(self: &Arc<Self>, sandbox_id: SandboxId) -> Result<()> {
        let this = Arc::clone(self);
        self.run_cancellation_safe("migration_commit", sandbox_id, async move {
            this.commit_migration_out_inner(sandbox_id).await
        })
        .await
    }

    async fn commit_migration_out_inner(&self, sandbox_id: SandboxId) -> Result<()> {
        self.store
            .update_state_if_state(
                &sandbox_id,
                SandboxState::Killing,
                &[SandboxState::MigratingOut],
            )
            .await
            .map_err(|error| migration_state_error(sandbox_id, error))?;

        if let Err(error) = self
            .persister
            .delete_record_and_artifacts(&sandbox_id)
            .await
        {
            // The record is still marked migrating out, so a restart discards
            // it; the leftover bytes are the orphan sweep's to reclaim.
            warn!(
                sandbox_id = %sandbox_id,
                error = ?error,
                "failed to delete the migrated-out sandbox's local record"
            );
        }
        self.release_image_refs(RuntimeImageOwner::PausedSandbox(sandbox_id))
            .await;
        if let Some(metadata) = self.store.remove(&sandbox_id).await? {
            self.publish_sandbox_event(
                SandboxLifecycleEventType::Delete,
                metadata.id,
                metadata.allocated_resources(),
            );
        }
        info!(sandbox_id = %sandbox_id, "migrated-out sandbox released from this node");
        Ok(())
    }

    /// Returns a `MigratingOut` sandbox to `Paused` after a failed import.
    ///
    /// Aborting a sandbox that is already `Paused` is a no-op, so a retried
    /// abort is harmless.
    pub async fn abort_migration_out(self: &Arc<Self>, sandbox_id: SandboxId) -> Result<()> {
        let this = Arc::clone(self);
        self.run_cancellation_safe("migration_abort", sandbox_id, async move {
            this.abort_migration_out_inner(sandbox_id).await
        })
        .await
    }

    async fn abort_migration_out_inner(&self, sandbox_id: SandboxId) -> Result<()> {
        let metadata = self
            .store
            .get(&sandbox_id)
            .await?
            .ok_or(OrchestratorError::SandboxNotFound(sandbox_id))?;
        match metadata.state {
            SandboxState::Paused => return Ok(()),
            SandboxState::MigratingOut => {}
            state => return Err(OrchestratorError::InvalidSandboxState { sandbox_id, state }),
        }
        self.persister
            .rollback_migrating_out(&sandbox_id)
            .await
            .map_err(|error| {
                OrchestratorError::InternalError(format!(
                    "failed to roll back the migrating-out mark: {error:#}"
                ))
            })?;
        self.store
            .update_state_if_state(
                &sandbox_id,
                SandboxState::Paused,
                &[SandboxState::MigratingOut],
            )
            .await
            .map_err(|error| migration_state_error(sandbox_id, error))?;
        info!(sandbox_id = %sandbox_id, "cold migration aborted; sandbox paused here again");
        Ok(())
    }

    /// Launches, under its own ID, a sandbox another node exported.
    ///
    /// `source` is the source node's metadata for the sandbox; `snapshot` is
    /// the snapshot its export published. The sandbox must be unknown here,
    /// except for a stale `MigratingOut` copy left by an earlier migration
    /// away from this node: that copy is provably obsolete once the sandbox is
    /// asked to come back, so it is released first.
    pub async fn import_migrated_sandbox(
        self: &Arc<Self>,
        source: SandboxMetadata,
        snapshot: RunnableSnapshot,
    ) -> Result<SandboxMetadata> {
        let sandbox_id = source.id;
        let this = Arc::clone(self);
        self.run_cancellation_safe("migration_import", sandbox_id, async move {
            this.import_migrated_sandbox_inner(source, snapshot).await
        })
        .await
    }

    async fn import_migrated_sandbox_inner(
        self: Arc<Self>,
        source: SandboxMetadata,
        snapshot: RunnableSnapshot,
    ) -> Result<SandboxMetadata> {
        let sandbox_id = source.id;
        self.ensure_accepting_lifecycle_operations()?;
        if let Some(local) = self.store.get(&sandbox_id).await? {
            match local.state {
                SandboxState::MigratingOut => self.commit_migration_out_inner(sandbox_id).await?,
                state => return Err(OrchestratorError::InvalidSandboxState { sandbox_id, state }),
            }
        }

        let request = migration_create_request(source, snapshot);
        info!(sandbox_id = %sandbox_id, "importing a sandbox migrated from another node");
        self.create_sandbox_inner(sandbox_id, request, false).await
    }
}

/// The create request that relaunches `source` from its migration snapshot.
///
/// Environment variables are not carried: the guest's memory already holds
/// them, and the runtime never stores them. Volume mounts are refused at
/// export. Limits below the VM shape travel as the launch resource request;
/// the shape itself and the admission memory request come from the snapshot.
fn migration_create_request(
    source: SandboxMetadata,
    snapshot: RunnableSnapshot,
) -> CreateSandboxRequest {
    let resources = source
        .resource_limits
        .map(|limits| ResourceRequest {
            cpu_count: Some(limits.cpu_count),
            memory_mib: Some(limits.memory_mib),
            memory_request_mib: None,
        })
        .unwrap_or_default();
    CreateSandboxRequest {
        source: SandboxLaunchSource::Snapshot(Box::new(snapshot)),
        extra_drives: Vec::new(),
        extra_drives_in_snapshot: false,
        timeout: source.timeout,
        timeout_action: source.timeout_action,
        auto_resume: source.auto_resume,
        user_metadata: source.user_metadata,
        env_vars: None,
        network_policy: source.network_policy,
        secure: source.secure,
        custom_extension_params: source.custom_extension_params,
        volume_mounts: HashMap::new(),
        resources,
    }
}

fn migration_state_error(sandbox_id: SandboxId, error: StoreError) -> OrchestratorError {
    match error {
        StoreError::StateConflict { actual_state, .. } => OrchestratorError::InvalidSandboxState {
            sandbox_id,
            state: actual_state,
        },
        error => OrchestratorError::from(error),
    }
}
