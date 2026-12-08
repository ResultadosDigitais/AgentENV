use std::collections::HashMap;
use std::fmt::Display;
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::sandbox::CustomExtensionParams;
use crate::snapshot::CommandContext;
use crate::types::{ImageConfigs, SandboxId, SandboxResources};

#[derive(Clone)]
pub enum SandboxLaunchSource {
    Snapshot(Box<crate::snapshot::RunnableSnapshot>),
    Image {
        image_ref: String,
        overlaybd_config_path: PathBuf,
        context: Box<CommandContext>,
        resources: Option<crate::types::SandboxResources>,
        extra_drives: Vec<crate::sandbox::ExtraDrive>,
        extra_boot_args: Option<String>,
        /// Raw source image config metadata for the sandbox's resolved images.
        image_configs: Box<ImageConfigs>,
    },
}

#[derive(Clone)]
pub struct CreateSandboxRequest {
    pub source: SandboxLaunchSource,
    /// Launch-time drives that are not part of the source snapshot.
    pub extra_drives: Vec<crate::sandbox::ExtraDrive>,
    /// Whether `extra_drives` already occupy reserved slots in the source
    /// Firecracker state. Restored volume snapshots can be bound before load;
    /// newly requested volumes must replace placeholders after load.
    pub extra_drives_in_snapshot: bool,
    pub timeout: Option<Duration>,
    pub timeout_action: super::SandboxTimeoutAction,
    pub auto_resume: bool,
    pub user_metadata: Option<HashMap<String, String>>,
    pub env_vars: Option<HashMap<String, String>>,
    pub network_policy: crate::sandbox::SandboxNetworkPolicy,
    pub secure: bool,
    /// Opaque user-provided JSON passed through to the custom extension hooks.
    pub custom_extension_params: Option<CustomExtensionParams>,
    /// Volume mounts requested for this sandbox, keyed by guest path.
    pub volume_mounts: HashMap<String, String>,
    /// Effective CPU/memory inside the snapshot's VM shape. Ignored for image
    /// launches, whose resources define the VM shape itself.
    pub resources: super::ResourceRequest,
}

#[derive(Clone, Debug, Default)]
pub struct SandboxForkChildSpec {
    pub sandbox_id: SandboxId,
    pub volume_mounts: HashMap<String, String>,
    pub extra_drives: Vec<crate::sandbox::ExtraDrive>,
    /// Pairs of `(source_drive_id, replacement_drive_id)`.
    pub replace_drive_ids: Vec<(String, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SandboxLifecycleEventType {
    Create,
    Delete,
    Pause,
    Resume,
    Fork,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SandboxLifecycleEvent {
    pub event_type: SandboxLifecycleEventType,
    pub sandbox_id: SandboxId,
    pub resources: SandboxResources,
}

#[derive(Clone, Debug, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SandboxState {
    Creating,
    Resuming,
    Running,
    Snapshotting,
    Forking,
    Pausing,
    Paused,
    /// A paused sandbox whose pause artifacts are being published as a durable
    /// snapshot. The VM stays paused; this state only fences the publication
    /// against resume, delete and deferred chain compaction.
    Publishing,
    /// A paused sandbox already published for a cold migration to another
    /// node. The VM stays down and the local artifacts stay on disk until the
    /// migration is committed (they are deleted) or aborted (back to
    /// [`Paused`](SandboxState::Paused)). The node stops reporting the sandbox
    /// in its heartbeat and refuses resume, delete and publication, so the
    /// target node is the only one that can run it: this state is the fence.
    MigratingOut,
    Killing,
}

impl Display for SandboxState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            SandboxState::Creating => "creating",
            SandboxState::Resuming => "resuming",
            SandboxState::Running => "running",
            SandboxState::Snapshotting => "snapshotting",
            SandboxState::Forking => "forking",
            SandboxState::Pausing => "pausing",
            SandboxState::Paused => "paused",
            SandboxState::Publishing => "publishing",
            SandboxState::MigratingOut => "migrating_out",
            SandboxState::Killing => "killing",
        };
        write!(f, "{s}")
    }
}

#[derive(Debug)]
pub struct SnapshotCaptureResult {
    pub metadata: super::store::SandboxMetadata,
    pub captured_snapshot: crate::sandbox::CapturedSandboxSnapshot,
}
