package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"

	"google.golang.org/grpc"
)

// migrationNode is a fake runtime node that records the migration calls it
// receives and answers each step with a configurable status.
type migrationNode struct {
	t      *testing.T
	mu     sync.Mutex
	calls  []string
	bodies map[string]string
	status map[string]int
	server *httptest.Server
}

func newMigrationNode(t *testing.T, status map[string]int) *migrationNode {
	t.Helper()
	if status == nil {
		status = map[string]int{}
	}
	node := &migrationNode{t: t, bodies: map[string]string{}, status: status}
	node.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(headerAPIKey) != testAPIKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		body, _ := io.ReadAll(r.Body)
		key := r.Method + " " + r.URL.Path
		node.mu.Lock()
		node.calls = append(node.calls, key)
		node.bodies[key] = string(body)
		code, ok := node.status[key]
		node.mu.Unlock()
		if !ok {
			code = http.StatusOK
		}
		if key == "POST /sandboxes/sbx-1/migration/export" && code == http.StatusOK {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_, _ = w.Write([]byte(`{"version":1,"snapshotId":"snap-1","sandbox":{"id":"sbx-1"}}`))
			return
		}
		w.WriteHeader(code)
	}))
	t.Cleanup(node.server.Close)
	return node
}

func (n *migrationNode) node(id string) *schedulerv1.Node {
	return &schedulerv1.Node{NodeId: id, Endpoint: n.server.URL}
}

func (n *migrationNode) recorded() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.calls...)
}

func (n *migrationNode) body(key string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.bodies[key]
}

type bindingRecorder struct {
	mu    sync.Mutex
	nodes []string
}

func (b *bindingRecorder) record(_ context.Context, req *schedulerv1.RecordAssignmentRequest, _ ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nodes = append(b.nodes, req.GetNode().GetNodeId())
	return &schedulerv1.RecordAssignmentResponse{}, nil
}

func (b *bindingRecorder) recorded() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.nodes...)
}

func crossNodeResume(enabled bool) testServerOption {
	return withNodeResourceLimit(&config.NodeResourceLimit{CrossNodeResume: &enabled})
}

// movedResumeScheduler places the resume of sbx-1 on `target` while its
// binding still names `owner`.
func movedResumeScheduler(owner, target *schedulerv1.Node, bindings *bindingRecorder) *settleRecorder {
	return &settleRecorder{stubSchedulerClient: stubSchedulerClient{
		lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			return &schedulerv1.LookupNodeResponse{Node: owner}, nil
		},
		scheduleResumeFunc: func(context.Context, *schedulerv1.ScheduleResumeRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResumeResponse, error) {
			return &schedulerv1.ScheduleResumeResponse{Node: target, Admitted: true, ReservationId: "res-1"}, nil
		},
		recordAssignmentFunc: bindings.record,
	}}
}

func resume(t *testing.T, server *Server) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "http://gateway.test/sandboxes/sbx-1/resume", nil)
	response := httptest.NewRecorder()
	authenticatedTestHandler(server).ServeHTTP(response, request)
	return response
}

func equalCalls(t *testing.T, label string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s calls = %v, want %v", label, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s calls = %v, want %v", label, got, want)
		}
	}
}

// A resume the scheduler moved is carried to the target before it is proxied:
// export on the source, the manifest relayed verbatim to the import, commit on
// the source, the binding pinned on the target, then the resume itself.
func TestMovedResumeMigratesThePausedSandboxBeforeProxying(t *testing.T) {
	source := newMigrationNode(t, nil)
	target := newMigrationNode(t, map[string]int{
		"POST /sandboxes/sbx-1/migration/import": http.StatusCreated,
		"POST /sandboxes/sbx-1/resume":           http.StatusCreated,
	})
	source.status["POST /sandboxes/sbx-1/migration/commit"] = http.StatusNoContent
	bindings := &bindingRecorder{}
	scheduler := movedResumeScheduler(source.node("a"), target.node("b"), bindings)
	server := newTestServer(t, scheduler, 5*time.Second, 4<<20, crossNodeResume(true))

	response := resume(t, server)

	if response.Code != http.StatusCreated {
		t.Fatalf("expected the target's 201, got %d: %s", response.Code, response.Body.String())
	}
	equalCalls(t, "source", source.recorded(), []string{
		"POST /sandboxes/sbx-1/migration/export",
		"POST /sandboxes/sbx-1/migration/commit",
	})
	equalCalls(t, "target", target.recorded(), []string{
		"POST /sandboxes/sbx-1/migration/import",
		"POST /sandboxes/sbx-1/resume",
	})
	if got := target.body("POST /sandboxes/sbx-1/migration/import"); got != `{"version":1,"snapshotId":"snap-1","sandbox":{"id":"sbx-1"}}` {
		t.Fatalf("the manifest must be relayed verbatim, got %q", got)
	}
	equalCalls(t, "binding", bindings.recorded(), []string{"b"})
	for _, settled := range scheduler.settled() {
		if settled.GetOutcome() == reservationOutcomeFailed {
			t.Fatalf("a migrated resume must not release its reservation as failed: %+v", settled)
		}
	}
}

// A refused import aborts the export, puts the binding back on the source and
// defers the resume with the reservation released.
func TestMovedResumeWhoseImportIsRefusedAbortsAndDefers(t *testing.T) {
	source := newMigrationNode(t, map[string]int{"POST /sandboxes/sbx-1/migration/abort": http.StatusNoContent})
	target := newMigrationNode(t, map[string]int{"POST /sandboxes/sbx-1/migration/import": http.StatusConflict})
	bindings := &bindingRecorder{}
	scheduler := movedResumeScheduler(source.node("a"), target.node("b"), bindings)
	server := newTestServer(t, scheduler, 5*time.Second, 4<<20, crossNodeResume(true))

	response := resume(t, server)

	if response.Code != http.StatusServiceUnavailable || response.Header().Get("Retry-After") != "5" {
		t.Fatalf("expected a deferred 503, got %d: %s", response.Code, response.Body.String())
	}
	equalCalls(t, "source", source.recorded(), []string{
		"POST /sandboxes/sbx-1/migration/export",
		"POST /sandboxes/sbx-1/migration/abort",
	})
	equalCalls(t, "target", target.recorded(), []string{"POST /sandboxes/sbx-1/migration/import"})
	equalCalls(t, "binding", bindings.recorded(), []string{"a"})
	settled := scheduler.settled()
	if len(settled) != 1 || settled[0].GetOutcome() != reservationOutcomeFailed {
		t.Fatalf("expected the reservation released as failed, got %+v", settled)
	}
}

// A refused export (a sandbox that cannot move, or a node without cold
// migration) never reaches the target.
func TestMovedResumeWhoseExportIsRefusedNeverImports(t *testing.T) {
	source := newMigrationNode(t, map[string]int{"POST /sandboxes/sbx-1/migration/export": http.StatusNotImplemented})
	target := newMigrationNode(t, nil)
	bindings := &bindingRecorder{}
	server := newTestServer(t, movedResumeScheduler(source.node("a"), target.node("b"), bindings), 5*time.Second, 4<<20, crossNodeResume(true))

	response := resume(t, server)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected a deferred 503, got %d", response.Code)
	}
	if calls := target.recorded(); len(calls) != 0 {
		t.Fatalf("the target must not be called, got %v", calls)
	}
	equalCalls(t, "binding", bindings.recorded(), []string{"a"})
}

// An import whose answer was lost is resolved by asking the target: a target
// that holds the sandbox makes it a migration, one that does not makes it an
// abort, and one that cannot answer leaves the source fenced.
func TestMovedResumeWithALostImportAnswerAsksTheTarget(t *testing.T) {
	for _, tc := range []struct {
		name        string
		probe       int
		wantSource  []string
		wantBinding []string
		wantStatus  int
	}{
		{
			name:        "landed",
			probe:       http.StatusOK,
			wantSource:  []string{"POST /sandboxes/sbx-1/migration/export", "POST /sandboxes/sbx-1/migration/commit"},
			wantBinding: []string{"b"},
			wantStatus:  http.StatusCreated,
		},
		{
			name:        "absent",
			probe:       http.StatusNotFound,
			wantSource:  []string{"POST /sandboxes/sbx-1/migration/export", "POST /sandboxes/sbx-1/migration/abort"},
			wantBinding: []string{"a"},
			wantStatus:  http.StatusServiceUnavailable,
		},
		{
			name:        "unknown",
			probe:       http.StatusBadGateway,
			wantSource:  []string{"POST /sandboxes/sbx-1/migration/export"},
			wantBinding: nil,
			wantStatus:  http.StatusServiceUnavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := newMigrationNode(t, map[string]int{
				"POST /sandboxes/sbx-1/migration/abort":  http.StatusNoContent,
				"POST /sandboxes/sbx-1/migration/commit": http.StatusNoContent,
			})
			var target *httptest.Server
			target = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "POST /sandboxes/sbx-1/migration/import":
					// Drop the connection: the import's outcome is unknown.
					hijacker, _ := w.(http.Hijacker)
					conn, _, _ := hijacker.Hijack()
					_ = conn.Close()
				case "GET /sandboxes/sbx-1":
					w.WriteHeader(tc.probe)
				case "POST /sandboxes/sbx-1/resume":
					w.WriteHeader(http.StatusCreated)
				default:
					w.WriteHeader(http.StatusTeapot)
				}
			}))
			defer target.Close()
			bindings := &bindingRecorder{}
			scheduler := movedResumeScheduler(source.node("a"), &schedulerv1.Node{NodeId: "b", Endpoint: target.URL}, bindings)
			server := newTestServer(t, scheduler, 5*time.Second, 4<<20, crossNodeResume(true))

			response := resume(t, server)

			if response.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", response.Code, tc.wantStatus, response.Body.String())
			}
			equalCalls(t, "source", source.recorded(), tc.wantSource)
			equalCalls(t, "binding", bindings.recorded(), tc.wantBinding)
		})
	}
}

// With cross_node_resume off the gateway neither reads the owner first nor
// migrates: the resume goes to the node the scheduler returned, as before.
func TestResumeWithoutCrossNodeResumeNeverMigrates(t *testing.T) {
	target := newMigrationNode(t, map[string]int{"POST /sandboxes/sbx-1/resume": http.StatusCreated})
	lookups := 0
	server := newTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			lookups++
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "a", Endpoint: "http://unused"}}, nil
		},
		scheduleResumeFunc: func(context.Context, *schedulerv1.ScheduleResumeRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResumeResponse, error) {
			return &schedulerv1.ScheduleResumeResponse{Node: target.node("b"), Admitted: true}, nil
		},
	}, 5*time.Second, 4<<20, crossNodeResume(false))

	response := resume(t, server)

	if response.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", response.Code)
	}
	if lookups != 0 {
		t.Fatalf("the owner must not be read with cross_node_resume off, got %d lookups", lookups)
	}
	equalCalls(t, "target", target.recorded(), []string{"POST /sandboxes/sbx-1/resume"})
}

// A resume the scheduler keeps on its owner never migrates.
func TestResumeAdmittedOnItsOwnerNeverMigrates(t *testing.T) {
	owner := newMigrationNode(t, map[string]int{"POST /sandboxes/sbx-1/resume": http.StatusCreated})
	scheduler := movedResumeScheduler(owner.node("a"), owner.node("a"), &bindingRecorder{})
	server := newTestServer(t, scheduler, 5*time.Second, 4<<20, crossNodeResume(true))

	response := resume(t, server)

	if response.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", response.Code)
	}
	equalCalls(t, "owner", owner.recorded(), []string{"POST /sandboxes/sbx-1/resume"})
}
