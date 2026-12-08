# Paused Sandbox Cross-Node Routing

Moving paused sandbox artifacts from node-local SSD to the regional bucket is
necessary but not sufficient for a paused sandbox to survive a pod swap. The
gateway resolves where to send a `/sandboxes/{id}/resume` or
`/sandboxes/{id}/connect` request through the scheduler, and that binding —
not the artifact location — decides whether the request reaches a node at all.

This document records the two premises that had to be settled before the storage
switch was designed, with the evidence for each.

## Premise 1: a recreated node becomes the owner of a paused sandbox

**Result: it does, with no scheduler or gateway change.**

The chain, end to end:

1. A node lists every sandbox its metadata store tracks —
   `Orchestrator::list_sandbox_ids` (`src/orchestrator/service.rs`) — which
   includes the paused records restored from the persister at startup
   (`new_inner_with_volumes` adds every persisted record to the store before the
   orchestrator is built).
2. That list is the `sandbox_ids` field of the node snapshot
   (`ObservabilityService::node_snapshot`, `src/observability/service.rs`), sent
   in the heartbeat (`ObservabilityReporter`, default interval 5 s).
3. `Service.Heartbeat` (`services/scheduler/internal/service.go`) passes
   `req.GetSandboxIds()` to `store.ReconcileNode`.
4. `RedisBindingStore.ReconcileNode` (`services/scheduler/internal/redis_store.go`)
   writes the node's binding record for every desired ID and drops IDs the node
   no longer reports. The Lua script sets the binding for each desired sandbox
   with the binding TTL (default 30 s) and steals the sandbox from another node's
   reverse index when that node reported it before.
5. The recreated pod is a known node before it can heartbeat: the scheduler's
   node list comes from Kubernetes discovery over the StatefulSet pods
   (`services/scheduler/internal/kubernetes_discovery.go`), not from the
   heartbeat itself, so `Heartbeat`'s `ErrNodeNotInRegistry` applies only to a
   node the discovery never produced.

So once a recreated node loads a paused record into its store, its next
heartbeat makes it the sandbox owner, and the gateway's `LookupNode` resolves to
it. Ownership is not the blocker.

**What this premise does not cover, and why it still matters.** Ownership follows
*metadata*, so it only works if the recreated node can load the paused record at
all. That is exactly the load path this card fixes: today a record whose runtime
state does not decode on the loading node (the case where the artifacts are
elsewhere) is deleted, so the recreated node reports nothing and no binding is
ever written. The storage and load fix is what makes premise 1 reachable; the
routing itself needs no change.

An artifact generation boot moves to `artifacts/.quarantine/` because no record
names it does **not** enter this chain: an interrupted pause produces metadata
that never existed, so there is no record for the recreated node to list, no
binding to write, and quarantine preserves bytes without putting the sandbox
back in the cluster list.

## Premise 2: no path other than `LookupNode` refreshes ownership

**Result: none exists that a paused sandbox can reach.**

- `RecordAssignment` (`services/scheduler/internal/service.go`) is the only other
  writer of a binding. Nothing in this repository calls it for a paused sandbox:
  there is no `RecordAssignment` call site in `src/`, and its RPC name is only
  reachable by an explicit gRPC client.
- `ReportSandboxEvent` is explicitly a no-op — it logs and returns an empty
  response, and the scheduler contract states lifecycle events are best-effort
  and do not establish bindings.
- The gateway routes every owner-scoped request through
  `s.queryOnlyScheduler.LookupNode` (`services/gateway/internal/server.go`), and
  `LookupNode` is a read of the binding store. A miss is `NotFound`.

Ownership therefore refreshes only through the heartbeat reconcile described in
premise 1, which is what a recreated node does on its own.

## Consequence for the card

Ownership routing itself needs no change. OPSAI-6200 adds a separate gate on
top of it: `POST /sandboxes/{id}/resume` now asks the scheduler
(`ScheduleResume`) whether the paused shape fits its owner before proxying. A
resume that does not fit is deferred (`503` with `Retry-After`) or, when
`cross_node_resume` is enabled and the shape is known, moved to an admitted node
and rebound before the proxy. The storage and load path below is still what
makes a cross-node resume reachable; the gate only decides whether it may happen
now.

The acceptance criterion "pause, delete the pod, resume on another node, reach
READY" is reachable through the storage and load path alone, provided:

- the paused record is still listed by the loading node when its runtime state is
  not decodable there (the retention rule added to `load_all`), and
- the artifacts travel with the sandbox (the bucket-backed paused store).

## Cold migration

With `cross_node_resume` on, `ScheduleResume` may answer with a node other than
the one holding the paused sandbox. That node has neither the record nor the
artifacts, so the gateway carries the sandbox there before proxying the resume.
Every runtime node must set `orchestrator.cold_migration_enabled`
(`AENV_COLD_MIGRATION_ENABLED`); a node that does not answers 501 to every step
and the resume is deferred.

The gateway reads the owner (`LookupNode`) before `ScheduleResume` may move the
binding, and when the placed node differs it runs, against the two nodes:

1. `POST /sandboxes/{id}/migration/export` on the source. The paused generation
   is published as a snapshot exactly like `POST /sandboxes/{id}/snapshots` on a
   paused sandbox, the persisted record is marked `migrating_out`, and the
   sandbox moves to `MigratingOut`. The answer is a manifest: the snapshot ID
   plus the source's sandbox record in the persister's own serialization. The
   gateway relays it without reading it.
2. `POST /sandboxes/{id}/migration/import` on the target, with that manifest.
   The target launches the snapshot under the same sandbox ID, carrying the
   timeout policy, auto-resume, user metadata, network policy, custom extension
   params, `secure` and the limits below the VM shape. The envd access token is
   derived from the sandbox ID with the cluster-wide seed, so it is unchanged.
   Environment variables are not carried: the guest's memory already holds
   them.
3. `POST /sandboxes/{id}/migration/commit` on the source drops the record and
   the artifacts, and the gateway records the binding on the target. Then the
   original resume is proxied to the target, which finds the sandbox running
   and only applies the requested timeout.

**The fence.** `MigratingOut` is what keeps one sandbox from running on two
nodes. The source refuses resume, publication and delete for it, leaves it out
of `list_sandbox_ids` (so its heartbeat does not bind the sandbox back), counts
it as neither running nor paused capacity, and a record still marked at boot is
discarded instead of loaded as resumable: by then the target may run it, and
the published snapshot, not the local artifacts, is the durable copy.

**Failures.** A refused export (a sandbox with persistent volume mounts, a node
without cold migration) or a refused import aborts: the source returns to
`Paused`, the gateway puts the binding back on the source, releases the
reservation and defers the resume. An import whose answer is lost is resolved
by asking the target for the sandbox: present means migrated, absent means
abort. When the target cannot answer either, the source stays fenced and the
resume is deferred; the gateway logs it as `unresolved`, because a sandbox
stuck until an operator settles it is recoverable and one running twice is not.
A commit that does not reach the source leaves an obsolete fenced copy, which
the source's next boot discards and an import of the same sandbox back to that
node releases first.

**Not covered yet.** The source must be alive to export: a node that is gone
(preempted, drained) cannot publish its paused sandboxes on demand. Covering it
needs the pause to publish up front and a pointer the target can find without
the source. Every migration also leaves its snapshot in the repository; the
target runs on top of it, so it is collected only with the snapshot lifecycle.

## Node identity

The one assumption this leaves open is node identity stability across a pod
swap: `node_id` comes from `node_identity.node_id` in configuration
(`src/identity.rs`), so a recreated pod keeps its identity only while the
deployment keeps that value stable per replica. This is already the deployment's
contract for `RecordAssignment` and the existing paused-resume flow and is not
changed here.
