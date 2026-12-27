package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/observability"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.uber.org/zap"
)

// coldMigrationTimeout bounds one whole migration: the source publishes the
// paused generation, the target restores it. Both scale with the sandbox's
// memory, so this is far above the routing deadline on purpose.
const coldMigrationTimeout = 2 * time.Minute

// coldMigrationSettleTimeout bounds each call that settles a migration (the
// source's abort or commit, the target probe, the binding write). They run on
// their own context so a client that gave up mid-migration never leaves the
// source fenced.
const coldMigrationSettleTimeout = 30 * time.Second

// maxMigrationManifestSize caps the export body the gateway relays. The
// manifest is the source's sandbox record, a few KiB.
const maxMigrationManifestSize = 1 << 20

// Cold-migration outcomes, the closed label set of the migration metrics.
const (
	coldMigrationMigrated     = "migrated"
	coldMigrationExportFailed = "export_failed"
	coldMigrationImportFailed = "import_failed"
	// coldMigrationUnresolved is an import whose outcome could not be learned
	// from the target: the source stays fenced rather than risk two copies.
	coldMigrationUnresolved = "unresolved"
)

var (
	gatewayColdMigrationTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "agentenv_gateway_cold_migration_total",
			Help: "Paused sandboxes carried to the node the scheduler moved their resume to, by outcome (migrated, export_failed, import_failed, unresolved).",
		},
		[]string{"outcome"},
	)
	gatewayColdMigrationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "agentenv_gateway_cold_migration_seconds",
			Help:    "Cold migration duration (export on the source plus import on the target) by outcome.",
			Buckets: observability.DurationBuckets,
		},
		[]string{"outcome"},
	)
)

func recordColdMigration(outcome string, start time.Time) {
	gatewayColdMigrationTotal.WithLabelValues(outcome).Inc()
	gatewayColdMigrationSeconds.WithLabelValues(outcome).Observe(time.Since(start).Seconds())
}

// migrationStatusError is a node's definite answer to a migration step: the
// step did not happen. Any other error (transport, timeout) leaves the outcome
// unknown.
type migrationStatusError struct {
	status int
	body   string
}

func (e *migrationStatusError) Error() string {
	return fmt.Sprintf("node answered %d: %s", e.status, e.body)
}

// coldMigrationEnabled reports whether a resume the scheduler moves must be
// carried to its new node. The scheduler only moves a resume with
// cross_node_resume on, so the gateway follows the same switch: off, a resume
// never reads its owner first and never migrates.
func (s *Server) coldMigrationEnabled() bool {
	return s.nodeResourceLimit.CrossNodeResumeEnabled()
}

// resumeOwner is the node that holds the paused sandbox before ScheduleResume
// may move its binding. Nil when it cannot be read: the resume then proceeds
// exactly as it would without cold migration.
func (s *Server) resumeOwner(ctx context.Context, sandboxID string) *schedulerv1.Node {
	rpcStart := time.Now()
	resp, err := s.queryOnlyScheduler.LookupNode(ctx, &schedulerv1.LookupNodeRequest{SandboxId: sandboxID})
	recordGatewaySchedulerRPC("LookupNode", rpcStart, err)
	if err != nil {
		return nil
	}
	return resp.GetNode()
}

// resumeMoved reports whether the scheduler placed the resume on a node other
// than the one holding the paused sandbox.
func resumeMoved(owner, placed *schedulerv1.Node) bool {
	return owner != nil && placed != nil && owner.GetNodeId() != placed.GetNodeId()
}

// migrateSandbox carries a paused sandbox from `from` to `to`: export on the
// source (publish and fence), import on the target (relaunch under the same
// ID), then commit on the source (drop its copy) and pin the binding on the
// target. When the import definitely did not happen the export is aborted and
// the binding goes back to the source. When its outcome is unknown the target
// is asked whether it holds the sandbox; if that cannot be learned either, the
// source stays fenced: a sandbox stuck until an operator settles it is
// recoverable, one running on two nodes is not.
func (s *Server) migrateSandbox(ctx context.Context, sandboxID string, from, to *schedulerv1.Node) error {
	start := time.Now()
	migrationCtx, cancel := context.WithTimeout(ctx, coldMigrationTimeout)
	defer cancel()

	manifest, err := s.callMigration(migrationCtx, from, sandboxID, "export", nil, http.StatusOK)
	if err != nil {
		recordColdMigration(coldMigrationExportFailed, start)
		s.restoreBinding(ctx, sandboxID, from)
		return fmt.Errorf("export from node %s: %w", from.GetNodeId(), err)
	}

	if _, importErr := s.callMigration(migrationCtx, to, sandboxID, "import", manifest, http.StatusCreated); importErr != nil {
		landed, known := false, true
		var refused *migrationStatusError
		if !errors.As(importErr, &refused) {
			landed, known = s.sandboxPresent(ctx, to, sandboxID)
		}
		switch {
		case !known:
			recordColdMigration(coldMigrationUnresolved, start)
			s.logger.Error("gateway left a migration unresolved; the source keeps the sandbox fenced",
				zap.String("sandbox_id", sandboxID),
				zap.String("from_node_id", from.GetNodeId()),
				zap.String("to_node_id", to.GetNodeId()),
				zap.Error(importErr),
			)
			return fmt.Errorf("import on node %s left unresolved: %w", to.GetNodeId(), importErr)
		case !landed:
			recordColdMigration(coldMigrationImportFailed, start)
			s.settleMigrationSource(ctx, from, sandboxID, "abort")
			s.restoreBinding(ctx, sandboxID, from)
			return fmt.Errorf("import on node %s: %w", to.GetNodeId(), importErr)
		}
		// The import landed although its answer was lost: carry on as migrated.
	}

	recordColdMigration(coldMigrationMigrated, start)
	s.settleMigrationSource(ctx, from, sandboxID, "commit")
	// The source's heartbeat may have bound the sandbox back to it during the
	// export; pin it on the target now instead of waiting for its heartbeat.
	s.restoreBinding(ctx, sandboxID, to)
	s.logger.Info("gateway migrated a paused sandbox",
		zap.String("sandbox_id", sandboxID),
		zap.String("from_node_id", from.GetNodeId()),
		zap.String("to_node_id", to.GetNodeId()),
		zap.Duration("duration", time.Since(start)),
	)
	return nil
}

// settleMigrationSource commits or aborts the source's half of a migration.
// It is best-effort and never fails the resume: an abort that does not land
// leaves the sandbox fenced on the source until its next boot, a commit that
// does not land leaves an obsolete fenced copy the next import there releases.
func (s *Server) settleMigrationSource(ctx context.Context, from *schedulerv1.Node, sandboxID, step string) {
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), coldMigrationSettleTimeout)
	defer cancel()
	_, err := s.callMigration(settleCtx, from, sandboxID, step, nil, http.StatusNoContent)
	var refused *migrationStatusError
	if err == nil || (step == "commit" && errors.As(err, &refused) && refused.status == http.StatusNotFound) {
		// A commit answered 404 already dropped the copy on an earlier try.
		return
	}
	s.logger.Warn("gateway could not settle the migration source",
		zap.String("sandbox_id", sandboxID),
		zap.String("node_id", from.GetNodeId()),
		zap.String("step", step),
		zap.Error(err),
	)
}

// restoreBinding records the sandbox on `node`. The scheduler moved the binding
// when it placed the resume; a failed migration puts it back on the source and
// a successful one pins it on the target.
func (s *Server) restoreBinding(ctx context.Context, sandboxID string, node *schedulerv1.Node) {
	bindCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordAssignmentTimeout(s.requestTimeout))
	defer cancel()
	_ = s.recordAssignment(bindCtx, sandboxID, node, "cold_migration")
}

// sandboxPresent asks a node whether it holds the sandbox. known is false when
// the node gave no definite answer.
func (s *Server) sandboxPresent(ctx context.Context, node *schedulerv1.Node, sandboxID string) (present, known bool) {
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), coldMigrationSettleTimeout)
	defer cancel()
	target, err := url.JoinPath(strings.TrimRight(node.GetEndpoint(), "/"), "sandboxes", sandboxID)
	if err != nil {
		return false, false
	}
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, target, nil)
	if err != nil {
		return false, false
	}
	req.Header.Set(headerAPIKey, string(s.apiKey))
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return false, false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxMigrationManifestSize))
	switch resp.StatusCode {
	case http.StatusOK:
		return true, true
	case http.StatusNotFound:
		return false, true
	default:
		return false, false
	}
}

// callMigration POSTs one migration step to a node and returns its body when
// the node answers `want`. Any other answer is a *migrationStatusError.
func (s *Server) callMigration(ctx context.Context, node *schedulerv1.Node, sandboxID, step string, body []byte, want int) ([]byte, error) {
	target, err := url.JoinPath(strings.TrimRight(node.GetEndpoint(), "/"), "sandboxes", sandboxID, "migration", step)
	if err != nil {
		return nil, fmt.Errorf("invalid node endpoint: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set(headerAPIKey, string(s.apiKey))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, maxMigrationManifestSize+1))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != want {
		return nil, &migrationStatusError{status: resp.StatusCode, body: strings.TrimSpace(string(payload))}
	}
	if len(payload) > maxMigrationManifestSize {
		return nil, errors.New("node answered with a body above the manifest limit")
	}
	return payload, nil
}
