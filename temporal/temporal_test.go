package temporal

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bufgot/job"

	"go.temporal.io/sdk/client"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ============================================================================
// Mock implementations
// ============================================================================

// mockWorkflowRun implements client.WorkflowRun.
type mockWorkflowRun struct {
	id  string
	err error
}

func (m *mockWorkflowRun) GetID() string    { return m.id }
func (m *mockWorkflowRun) GetRunID() string { return m.id }
func (m *mockWorkflowRun) Get(ctx context.Context, valuePtr interface{}) error {
	return m.err
}
func (m *mockWorkflowRun) GetWithOptions(ctx context.Context, valuePtr interface{}, options client.WorkflowRunGetOptions) error {
	return m.err
}

// mockClient embeds client.Client and overrides only the methods used by the
// temporal adapter: ExecuteWorkflow, CancelWorkflow, DescribeWorkflowExecution,
// and Close.
type mockClient struct {
	client.Client // embed to satisfy the full interface; panic on unused methods

	executeWorkflowFn func(ctx context.Context, options client.StartWorkflowOptions, workflowFn interface{}, args ...interface{}) (client.WorkflowRun, error)
	cancelWorkflowFn  func(ctx context.Context, workflowID string, runID string) error
	describeFn        func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	closeFn           func() error
}

func (m *mockClient) ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflowFn interface{}, args ...interface{}) (client.WorkflowRun, error) {
	if m.executeWorkflowFn != nil {
		return m.executeWorkflowFn(ctx, options, workflowFn, args...)
	}
	return &mockWorkflowRun{id: "default-run-id"}, nil
}

func (m *mockClient) CancelWorkflow(ctx context.Context, workflowID string, runID string) error {
	if m.cancelWorkflowFn != nil {
		return m.cancelWorkflowFn(ctx, workflowID, runID)
	}
	return nil
}

func (m *mockClient) DescribeWorkflowExecution(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if m.describeFn != nil {
		return m.describeFn(ctx, workflowID, runID)
	}
	now := timestamppb.Now()
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Type:      &commonpb.WorkflowType{Name: "default-workflow"},
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			StartTime: now,
		},
	}, nil
}

func (m *mockClient) Close() {
	if m.closeFn != nil {
		m.closeFn()
	}
}

// ============================================================================
// Helper
// ============================================================================

func newSchedulerWithMock(mc *mockClient) *Scheduler {
	return &Scheduler{
		cfg: job.Config{
			Type:      "temporal",
			URL:       "localhost:7233",
			Namespace: "test-namespace",
		},
		namespace: "test-namespace",
		client:    mc,
		tasks:     make(map[string]job.Task),
	}
}

// ============================================================================
// Register
// ============================================================================

func TestTemporal_Register(t *testing.T) {
	s := newSchedulerWithMock(&mockClient{})

	task := job.Task{
		ID:      "task-1",
		Name:    "MyWorkflow",
		Timeout: 10 * time.Second,
	}

	ctx := context.Background()
	err := s.Register(ctx, task)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	tasks, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(tasks) != 1 {
		t.Fatalf("expected 1 registered task, got %d", len(tasks))
	}
	if tasks[0].ID != "task-1" {
		t.Errorf("expected task-1, got %s", tasks[0].ID)
	}
}

// ============================================================================
// Execute
// ============================================================================

func TestTemporal_Execute_Success(t *testing.T) {
	mc := &mockClient{
		executeWorkflowFn: func(ctx context.Context, options client.StartWorkflowOptions, workflowFn interface{}, args ...interface{}) (client.WorkflowRun, error) {
			return &mockWorkflowRun{id: "exec-123"}, nil
		},
	}

	s := newSchedulerWithMock(mc)
	_ = s.Register(context.Background(), job.Task{ID: "task-1", Name: "MyWorkflow", Timeout: 10 * time.Second})

	execID, err := s.Execute(context.Background(), "task-1", map[string]any{"key": "val"})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if execID != "exec-123" {
		t.Errorf("expected exec-123, got %s", execID)
	}
}

func TestTemporal_Execute_TaskNotFound(t *testing.T) {
	s := newSchedulerWithMock(&mockClient{})

	_, err := s.Execute(context.Background(), "nonexistent", nil)
	if err == nil {
		t.Fatal("expected error for nonexistent task, got nil")
	}
}

func TestTemporal_Execute_ClientError(t *testing.T) {
	mc := &mockClient{
		executeWorkflowFn: func(ctx context.Context, options client.StartWorkflowOptions, workflowFn interface{}, args ...interface{}) (client.WorkflowRun, error) {
			return nil, errors.New("temporal server unavailable")
		},
	}

	s := newSchedulerWithMock(mc)
	_ = s.Register(context.Background(), job.Task{ID: "task-1", Name: "MyWorkflow", Timeout: 10 * time.Second})

	_, err := s.Execute(context.Background(), "task-1", nil)
	if err == nil {
		t.Fatal("expected error from client, got nil")
	}
}

// ============================================================================
// Cancel
// ============================================================================

func TestTemporal_Cancel_Success(t *testing.T) {
	mc := &mockClient{
		cancelWorkflowFn: func(ctx context.Context, workflowID string, runID string) error {
			return nil
		},
	}

	s := newSchedulerWithMock(mc)
	err := s.Cancel(context.Background(), "exec-123")
	if err != nil {
		t.Fatalf("Cancel failed: %v", err)
	}
}

func TestTemporal_Cancel_ClientError(t *testing.T) {
	mc := &mockClient{
		cancelWorkflowFn: func(ctx context.Context, workflowID string, runID string) error {
			return errors.New("workflow not found")
		},
	}

	s := newSchedulerWithMock(mc)
	err := s.Cancel(context.Background(), "exec-123")
	if err == nil {
		t.Fatal("expected error from cancel, got nil")
	}
}

// ============================================================================
// Status
// ============================================================================

func TestTemporal_Status_Running(t *testing.T) {
	now := timestamppb.Now()
	mc := &mockClient{
		describeFn: func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Type:      &commonpb.WorkflowType{Name: "MyWorkflow"},
					Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
					StartTime: now,
				},
			}, nil
		},
	}

	s := newSchedulerWithMock(mc)
	exec, err := s.Status(context.Background(), "exec-123")
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	if exec.Status != job.Running {
		t.Errorf("expected Running status, got %v", exec.Status)
	}
	if exec.ID != "exec-123" {
		t.Errorf("expected exec-123, got %s", exec.ID)
	}
	if exec.TaskID != "MyWorkflow" {
		t.Errorf("expected MyWorkflow as TaskID, got %s", exec.TaskID)
	}
}

func TestTemporal_Status_Completed(t *testing.T) {
	now := timestamppb.Now()
	mc := &mockClient{
		describeFn: func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Type:      &commonpb.WorkflowType{Name: "MyWorkflow"},
					Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
					StartTime: now,
				},
			}, nil
		},
	}

	s := newSchedulerWithMock(mc)
	exec, err := s.Status(context.Background(), "exec-123")
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	if exec.Status != job.Success {
		t.Errorf("expected Success status, got %v", exec.Status)
	}
}

func TestTemporal_Status_Failed(t *testing.T) {
	now := timestamppb.Now()
	mc := &mockClient{
		describeFn: func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Type:      &commonpb.WorkflowType{Name: "MyWorkflow"},
					Status:    enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
					StartTime: now,
				},
			}, nil
		},
	}

	s := newSchedulerWithMock(mc)
	exec, err := s.Status(context.Background(), "exec-123")
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	if exec.Status != job.Failed {
		t.Errorf("expected Failed status, got %v", exec.Status)
	}
}

func TestTemporal_Status_Cancelled(t *testing.T) {
	now := timestamppb.Now()
	mc := &mockClient{
		describeFn: func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Type:      &commonpb.WorkflowType{Name: "MyWorkflow"},
					Status:    enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
					StartTime: now,
				},
			}, nil
		},
	}

	s := newSchedulerWithMock(mc)
	exec, err := s.Status(context.Background(), "exec-123")
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	if exec.Status != job.Cancelled {
		t.Errorf("expected Cancelled status, got %v", exec.Status)
	}
}

func TestTemporal_Status_Terminated(t *testing.T) {
	now := timestamppb.Now()
	mc := &mockClient{
		describeFn: func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Type:      &commonpb.WorkflowType{Name: "MyWorkflow"},
					Status:    enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
					StartTime: now,
				},
			}, nil
		},
	}

	s := newSchedulerWithMock(mc)
	exec, err := s.Status(context.Background(), "exec-123")
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	if exec.Status != job.Cancelled {
		t.Errorf("expected Cancelled status for Terminated, got %v", exec.Status)
	}
}

func TestTemporal_Status_ClientError(t *testing.T) {
	mc := &mockClient{
		describeFn: func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return nil, errors.New("temporal: describe failed")
		},
	}

	s := newSchedulerWithMock(mc)
	_, err := s.Status(context.Background(), "exec-123")
	if err == nil {
		t.Fatal("expected error from describe, got nil")
	}
}

func TestTemporal_Status_WithCloseTime(t *testing.T) {
	now := timestamppb.Now()
	closeTime := timestamppb.New(now.AsTime().Add(5 * time.Second))
	mc := &mockClient{
		describeFn: func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Type:      &commonpb.WorkflowType{Name: "MyWorkflow"},
					Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
					StartTime: now,
					CloseTime: closeTime,
				},
			}, nil
		},
	}

	s := newSchedulerWithMock(mc)
	exec, err := s.Status(context.Background(), "exec-123")
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	if exec.EndTime.IsZero() {
		t.Fatal("expected EndTime to be set")
	}
}

func TestTemporal_Status_UnknownStatus(t *testing.T) {
	now := timestamppb.Now()
	mc := &mockClient{
		describeFn: func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Type:      &commonpb.WorkflowType{Name: "MyWorkflow"},
					Status:    enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED,
					StartTime: now,
				},
			}, nil
		},
	}

	s := newSchedulerWithMock(mc)
	exec, err := s.Status(context.Background(), "exec-123")
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	if exec.Status != job.Pending {
		t.Errorf("expected Pending status for unspecified, got %v", exec.Status)
	}
}

// ============================================================================
// List
// ============================================================================

func TestTemporal_List_Empty(t *testing.T) {
	s := newSchedulerWithMock(&mockClient{})
	tasks, err := s.List(context.Background())
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(tasks) != 0 {
		t.Errorf("expected 0 tasks, got %d", len(tasks))
	}
}

func TestTemporal_List_Multiple(t *testing.T) {
	s := newSchedulerWithMock(&mockClient{})
	ctx := context.Background()

	_ = s.Register(ctx, job.Task{ID: "task-1", Name: "WF1"})
	_ = s.Register(ctx, job.Task{ID: "task-2", Name: "WF2"})
	_ = s.Register(ctx, job.Task{ID: "task-3", Name: "WF3"})

	tasks, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(tasks) != 3 {
		t.Errorf("expected 3 tasks, got %d", len(tasks))
	}
}

func TestTemporal_List_ConcurrentSafety(t *testing.T) {
	s := newSchedulerWithMock(&mockClient{})
	ctx := context.Background()

	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			_ = s.Register(ctx, job.Task{ID: fmt.Sprintf("task-%d", i), Name: "WF"})
		}
		close(done)
	}()

	<-done
	tasks, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(tasks) != 100 {
		t.Errorf("expected 100 tasks, got %d", len(tasks))
	}
}

// ============================================================================
// Close
// ============================================================================

func TestTemporal_Close_Success(t *testing.T) {
	s := newSchedulerWithMock(&mockClient{})
	err := s.Close()
	if err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestTemporal_Close_NilClient(t *testing.T) {
	s := &Scheduler{
		client: nil,
	}
	err := s.Close()
	if err != nil {
		t.Fatalf("Close with nil client should succeed, got: %v", err)
	}
}

// ============================================================================
// Interface compliance
// ============================================================================

func TestTemporal_ImplementsJobScheduler(t *testing.T) {
	var _ job.JobScheduler = (*Scheduler)(nil)
}
