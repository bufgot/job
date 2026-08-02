//go:build integration
// +build integration

package temporal

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bufgot/job"
)

// TestTemporal_Integration_NewScheduler connects to a real Temporal server and
// verifies that NewScheduler creates a valid client connection.
//
// Requires environment variables:
//
//	TEMPORAL_ADDR  – Temporal server address (default: 127.0.0.1:7233)
//	TEMPORAL_NS    – Temporal namespace (default: default)
func TestTemporal_Integration_NewScheduler(t *testing.T) {
	addr := os.Getenv("TEMPORAL_ADDR")
	if addr == "" {
		addr = "127.0.0.1:7233"
	}
	ns := os.Getenv("TEMPORAL_NS")
	if ns == "" {
		ns = "default"
	}

	cfg := job.Config{
		Type:      "temporal",
		URL:       addr,
		Namespace: ns,
	}

	s, err := NewTemporal(cfg)
	if err != nil {
		t.Fatalf("NewScheduler failed: %v", err)
	}
	defer s.Close()

	// Basic sanity: register a task and list.
	ctx := context.Background()
	task := job.Task{
		ID:      "integration-test-task",
		Name:    "TestWorkflow",
		Timeout: 30 * time.Second,
	}
	if err := s.Register(ctx, task); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	tasks, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(tasks) != 1 {
		t.Errorf("expected 1 task, got %d", len(tasks))
	}
}
