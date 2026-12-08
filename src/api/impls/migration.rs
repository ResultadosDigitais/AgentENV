//! Node-to-node endpoints of a paused sandbox's cold migration.
//!
//! The gateway drives a migration when the scheduler moves a resume to another
//! node: `export` on the source, `import` on the target, then `commit` (or
//! `abort`) on the source. The manifest `export` returns is relayed verbatim
//! to `import`; the gateway never reads it. See
//! [`crate::orchestrator::Orchestrator::export_paused_for_migration`] for the
//! fence each step keeps.
//!
//! Every endpoint answers 501 unless `orchestrator.cold_migration_enabled` is
//! set, so a node that has not opted in never takes part in a migration.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::sandbox::paused_snapshot_publish_metadata;
use super::ApiImpl;
use crate::cfg::ConfigManager;
use crate::orchestrator::{OrchestratorError, SandboxMetadata, SandboxState};
use crate::types::SandboxId;
use agentenv_http_server::models;

/// Bumped on any change an older importer would misread; an importer refuses a
/// manifest newer than the one it knows.
const MIGRATION_MANIFEST_VERSION: u32 = 1;

/// What the target node needs to relaunch an exported sandbox.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MigrationManifest {
    pub version: u32,
    /// The snapshot the export published from the paused generation.
    pub snapshot_id: String,
    /// The source node's record, in the persister's own serialization, so it
    /// carries the same compatibility guarantees as a record on disk.
    pub sandbox: SandboxMetadata,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ImportedSandbox {
    #[serde(rename = "sandboxID")]
    sandbox_id: String,
    snapshot_id: String,
}

pub(crate) fn router<I: AsRef<ApiImpl> + Clone + Send + Sync + 'static>(state: I) -> Router {
    Router::new()
        .route(
            "/sandboxes/{sandbox_id}/migration/export",
            post(export::<I>),
        )
        .route(
            "/sandboxes/{sandbox_id}/migration/import",
            post(import::<I>),
        )
        .route(
            "/sandboxes/{sandbox_id}/migration/commit",
            post(commit::<I>),
        )
        .route("/sandboxes/{sandbox_id}/migration/abort", post(abort::<I>))
        .with_state(state)
}

fn enabled() -> bool {
    ConfigManager::global_config()
        .orchestrator
        .cold_migration_enabled
}

fn reply(error: models::Error) -> Response {
    let status = u16::try_from(error.code)
        .ok()
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, Json(error)).into_response()
}

fn disabled() -> Response {
    reply(ApiImpl::error(
        501,
        "cold migration is disabled on this node",
    ))
}

fn sandbox_not_found(raw: &str) -> Response {
    reply(ApiImpl::error(404, format!("sandbox {raw} not found")))
}

/// A migration refusal: a sandbox in the wrong state or one that cannot move is
/// a conflict the gateway answers by deferring the resume, never a 400.
fn orchestrator_reply(error: OrchestratorError) -> Response {
    match error {
        OrchestratorError::InvalidSandboxState { .. }
        | OrchestratorError::PausedSnapshotUnavailable { .. }
        | OrchestratorError::SandboxOperationConflict { .. } => {
            reply(ApiImpl::error(409, error.to_string()))
        }
        error => reply(models::Error::from(error)),
    }
}

async fn export<I: AsRef<ApiImpl>>(State(state): State<I>, Path(raw_id): Path<String>) -> Response {
    if !enabled() {
        return disabled();
    }
    let Ok(sandbox_id) = SandboxId::parse_str(&raw_id) else {
        return sandbox_not_found(&raw_id);
    };
    let api = state.as_ref();
    let manager = std::sync::Arc::clone(&api.snapshot_manager);
    let exported = api
        .orchestrator
        .export_paused_for_migration(sandbox_id, move |metadata, captured| async move {
            // Volume mounts are refused before the publication starts, so there
            // is never a volume snapshot to carry.
            let publish_metadata = paused_snapshot_publish_metadata(&metadata, None, Vec::new());
            crate::sandbox::publish_captured_with_receipt(&manager, publish_metadata, captured)
                .await
                .map_err(|source| OrchestratorError::SnapshotPublishFailed { source })
        })
        .await;
    match exported {
        Ok((mut metadata, (record, receipt))) => {
            info!(
                sandbox_id = %sandbox_id,
                snapshot_id = %record.id,
                bytes_uploaded = receipt.bytes_uploaded,
                duration_ms = receipt.duration_ms,
                "exported paused sandbox for cold migration"
            );
            // The importer never reads the source state; `Paused` keeps the
            // manifest readable by a node that predates `MigratingOut`.
            metadata.state = SandboxState::Paused;
            let manifest = MigrationManifest {
                version: MIGRATION_MANIFEST_VERSION,
                snapshot_id: record.id.to_string(),
                sandbox: metadata,
            };
            (StatusCode::OK, Json(manifest)).into_response()
        }
        Err(error) => {
            warn!(sandbox_id = %sandbox_id, error = %error, "cold migration export failed");
            orchestrator_reply(error)
        }
    }
}

async fn import<I: AsRef<ApiImpl>>(
    State(state): State<I>,
    Path(raw_id): Path<String>,
    Json(manifest): Json<MigrationManifest>,
) -> Response {
    if !enabled() {
        return disabled();
    }
    let Ok(sandbox_id) = SandboxId::parse_str(&raw_id) else {
        return sandbox_not_found(&raw_id);
    };
    if manifest.version > MIGRATION_MANIFEST_VERSION {
        return reply(ApiImpl::error(
            400,
            format!(
                "migration manifest version {} is newer than this node's {}",
                manifest.version, MIGRATION_MANIFEST_VERSION
            ),
        ));
    }
    if manifest.sandbox.id != sandbox_id {
        return reply(ApiImpl::error(
            400,
            format!(
                "migration manifest is for sandbox {}, not {sandbox_id}",
                manifest.sandbox.id
            ),
        ));
    }
    let api = state.as_ref();
    let snapshot = match api
        .snapshot_manager
        .load_runnable(&manifest.snapshot_id)
        .await
    {
        Ok(Some(snapshot)) => snapshot,
        Ok(None) => {
            return reply(ApiImpl::error(
                404,
                format!("migration snapshot {} not found", manifest.snapshot_id),
            ));
        }
        Err(error) => return reply(ApiImpl::snapshot_manager_error(&error)),
    };
    match api
        .orchestrator
        .import_migrated_sandbox(manifest.sandbox, snapshot)
        .await
    {
        Ok(metadata) => {
            info!(
                sandbox_id = %sandbox_id,
                snapshot_id = %manifest.snapshot_id,
                "imported sandbox from cold migration"
            );
            (
                StatusCode::CREATED,
                Json(ImportedSandbox {
                    sandbox_id: metadata.id.to_string(),
                    snapshot_id: manifest.snapshot_id,
                }),
            )
                .into_response()
        }
        Err(error) => {
            warn!(sandbox_id = %sandbox_id, error = %error, "cold migration import failed");
            orchestrator_reply(error)
        }
    }
}

async fn commit<I: AsRef<ApiImpl>>(State(state): State<I>, Path(raw_id): Path<String>) -> Response {
    if !enabled() {
        return disabled();
    }
    let Ok(sandbox_id) = SandboxId::parse_str(&raw_id) else {
        return sandbox_not_found(&raw_id);
    };
    match state
        .as_ref()
        .orchestrator
        .commit_migration_out(sandbox_id)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => orchestrator_reply(error),
    }
}

async fn abort<I: AsRef<ApiImpl>>(State(state): State<I>, Path(raw_id): Path<String>) -> Response {
    if !enabled() {
        return disabled();
    }
    let Ok(sandbox_id) = SandboxId::parse_str(&raw_id) else {
        return sandbox_not_found(&raw_id);
    };
    match state
        .as_ref()
        .orchestrator
        .abort_migration_out(sandbox_id)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => orchestrator_reply(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_round_trips_the_source_record() {
        let sandbox = SandboxMetadata {
            id: SandboxId::new(),
            secure: true,
            auto_resume: true,
            user_metadata: Some([("team".to_string(), "pf".to_string())].into()),
            ..Default::default()
        };
        let manifest = MigrationManifest {
            version: MIGRATION_MANIFEST_VERSION,
            snapshot_id: "snap-1".to_string(),
            sandbox,
        };
        let wire = serde_json::to_string(&manifest).unwrap();
        assert!(wire.contains("\"snapshotId\":\"snap-1\""), "{wire}");
        let decoded: MigrationManifest = serde_json::from_str(&wire).unwrap();
        assert_eq!(decoded.sandbox.id, manifest.sandbox.id);
        assert!(decoded.sandbox.secure);
        assert!(decoded.sandbox.auto_resume);
        assert_eq!(
            decoded.sandbox.user_metadata,
            Some([("team".to_string(), "pf".to_string())].into())
        );
    }

    #[test]
    fn orchestrator_refusals_are_conflicts() {
        let sandbox_id = SandboxId::new();
        for error in [
            OrchestratorError::InvalidSandboxState {
                sandbox_id,
                state: SandboxState::Running,
            },
            OrchestratorError::PausedSnapshotUnavailable {
                sandbox_id,
                reason: "volumes".to_string(),
            },
        ] {
            assert_eq!(orchestrator_reply(error).status(), StatusCode::CONFLICT);
        }
        assert_eq!(
            orchestrator_reply(OrchestratorError::SandboxNotFound(sandbox_id)).status(),
            StatusCode::NOT_FOUND
        );
    }
}
