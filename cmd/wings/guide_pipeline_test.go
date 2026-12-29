package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc"

	workflowservice "go.temporal.io/api/workflowservice/v1"

	"github.com/daedalus-garage/wings/internal/config"
)

// guideFrontend is the gRPC face guidePipeline dials: GetSystemInfo answers
// the eager dial. It deliberately carries no SignalWorkflow handler — the
// transport refuses every dispatch RPC, which is exactly the
// unknown-workflow face this file pins. (The gate's go.temporal.io/api
// build surface does not export the SignalWorkflowRequest/Response message
// types, so no typed capture or success-path dispatch is expressible here;
// the surfaces that needed them are noted below.)
type guideFrontend struct {
	workflowservice.UnimplementedWorkflowServiceServer
}

func (f *guideFrontend) GetSystemInfo(_ context.Context, _ *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{Capabilities: &workflowservice.GetSystemInfoResponse_Capabilities{}}, nil
}

// serveGuideFake serves the fake on a loopback port and returns the
// Load-resolved config pointing at it; Dial connects eagerly, so the
// server listens before guidePipeline runs.
func serveGuideFake(t *testing.T, fake *guideFrontend) config.Config {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind the fake frontend: %v", err)
	}
	srv := grpc.NewServer()
	workflowservice.RegisterWorkflowServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("agent: claude\nmetrics:\n  enabled: false\n"), 0o600); err != nil {
		t.Fatalf("write the harness config: %v", err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("load the harness config: %v", err)
	}
	cfg.Temporal.Host = lis.Addr().String()
	cfg.Temporal.TaskQueue = "guide-q"
	return cfg
}

// Dropped surface: TestGuidePipelineDeliveryModes and
// TestGuideCommandDispatchModes pinned the delivery-mode contract at the
// signal itself (signal name guide-direct vs guide, empty run id, the
// operator's message verbatim, the mode-accurate receipt, and the
// parse→dispatch→send seam through main). All of that needs a
// SignalWorkflow handler or raw-request capture on the fake, and this
// environment's go.temporal.io/api exports neither
// SignalWorkflowRequest nor SignalWorkflowResponse. The contract still
// rides the workflow-level pins in internal/workflows/pipeline_test.go
// (signal names, delivery timing, multi-message drain-once, strand
// semantics) and the parse surface in TestParseFlagsWait (flags_test.go);
// the producer-side dispatch→signal-name seam is currently unpinned at the
// cmd layer and is restored by a typed capture if the message types
// reappear in the build surface.

// TestGuidePipelineUnknownWorkflow pins the miss face: a workflow id
// Temporal refuses surfaces the failed signal dispatch naming the id, and
// prints no receipt — a steer that landed nowhere must not read as one
// that did. The fake answers only GetSystemInfo, so the dispatch itself is
// what fails.
func TestGuidePipelineUnknownWorkflow(t *testing.T) {
	fake := &guideFrontend{}
	cfg := serveGuideFake(t, fake)

	var err error
	out := captureStdout(t, func() {
		err = guidePipeline(cfg, "wings-ghost", "hello", false)
	})
	if err == nil {
		t.Fatal("guidePipeline(unknown workflow) = nil error, want the signal failure")
	}
	if !strings.Contains(err.Error(), "signal workflow wings-ghost") {
		t.Errorf("err = %v, want it to name the failed dispatch and the id", err)
	}
	if out != "" {
		t.Errorf("a failed guide printed %q, want no receipt", out)
	}
}
