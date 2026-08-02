package job

import (
	"context"
	"testing"
	"time"
)

// mockScheduler is a mock implementation of JobScheduler for testing.
type mockScheduler struct {
	registered []Task
	executions map[string]Execution
	closed     bool
}

func (m *mockScheduler) Register(ctx context.Context, task Task) error {
	m.registered = append(m.registered, task)
	return nil
}

func (m *mockScheduler) Execute(ctx context.Context, taskID string, params map[string]any) (string, error) {
	return "exec-1", nil
}

func (m *mockScheduler) Cancel(ctx context.Context, executionID string) error {
	return nil
}

func (m *mockScheduler) Status(ctx context.Context, executionID string) (Execution, error) {
	return Execution{ID: executionID, Status: Running}, nil
}

func (m *mockScheduler) List(ctx context.Context) ([]Task, error) {
	return m.registered, nil
}

func (m *mockScheduler) Close() error {
	m.closed = true
	return nil
}

var _ JobScheduler = (*mockScheduler)(nil)

func TestExecutionStatus_String(t *testing.T) {
	tests := []struct {
		status ExecutionStatus
		want   string
	}{
		{Pending, "Pending"},
		{Running, "Running"},
		{Success, "Success"},
		{Failed, "Failed"},
		{Cancelled, "Cancelled"},
		{ExecutionStatus(999), "Unknown"},
	}

	for _, tt := range tests {
		got := tt.status.String()
		if got != tt.want {
			t.Errorf("ExecutionStatus(%d).String() = %q, want %q", tt.status, got, tt.want)
		}
	}
}

func TestTask_Fields(t *testing.T) {
	task := Task{
		ID:          "task-1",
		Name:        "test-task",
		Cron:        "*/5 * * * *",
		Timeout:     30 * time.Second,
		Params:      map[string]any{"key": "value"},
		Description: "A test task",
	}

	if task.ID != "task-1" {
		t.Errorf("Task.ID = %q, want %q", task.ID, "task-1")
	}
	if task.Name != "test-task" {
		t.Errorf("Task.Name = %q, want %q", task.Name, "test-task")
	}
	if task.Cron != "*/5 * * * *" {
		t.Errorf("Task.Cron = %q, want %q", task.Cron, "*/5 * * * *")
	}
	if task.Timeout != 30*time.Second {
		t.Errorf("Task.Timeout = %v, want %v", task.Timeout, 30*time.Second)
	}
	if task.Description != "A test task" {
		t.Errorf("Task.Description = %q, want %q", task.Description, "A test task")
	}
}

func TestExecution_Fields(t *testing.T) {
	start := time.Now()
	end := start.Add(30 * time.Second)
	exec := Execution{
		ID:        "exec-1",
		TaskID:    "task-1",
		Status:    Success,
		StartTime: start,
		EndTime:   end,
		Result:    "ok",
		Error:     "",
	}

	if exec.ID != "exec-1" {
		t.Errorf("Execution.ID = %q, want %q", exec.ID, "exec-1")
	}
	if exec.TaskID != "task-1" {
		t.Errorf("Execution.TaskID = %q, want %q", exec.TaskID, "task-1")
	}
	if exec.Status != Success {
		t.Errorf("Execution.Status = %v, want %v", exec.Status, Success)
	}
	if exec.Result != "ok" {
		t.Errorf("Execution.Result = %q, want %q", exec.Result, "ok")
	}
}

func TestExecution_ZeroValueStartTime(t *testing.T) {
	exec := Execution{ID: "exec-1", Status: Pending}
	if !exec.StartTime.IsZero() {
		t.Errorf("Execution.StartTime should be zero, got %v", exec.StartTime)
	}
	if !exec.EndTime.IsZero() {
		t.Errorf("Execution.EndTime should be zero, got %v", exec.EndTime)
	}
}

func TestJobScheduler_Interface_AllMethods(t *testing.T) {
	ctx := context.Background()
	s := &mockScheduler{}

	// Register
	task := Task{ID: "task-1", Name: "test-task"}
	if err := s.Register(ctx, task); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if len(s.registered) != 1 {
		t.Fatalf("Register() registered count = %d, want 1", len(s.registered))
	}

	// Execute
	execID, err := s.Execute(ctx, "task-1", map[string]any{"x": "y"})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if execID == "" {
		t.Error("Execute() executionID is empty")
	}

	// Status
	exec, err := s.Status(ctx, execID)
	if err != nil {
		t.Fatalf("Status() error = %v", err)
	}
	if exec.Status != Running {
		t.Errorf("Status().Status = %v, want %v", exec.Status, Running)
	}

	// Cancel
	if err := s.Cancel(ctx, execID); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}

	// List
	tasks, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if len(tasks) != 1 {
		t.Fatalf("List() count = %d, want 1", len(tasks))
	}
	if tasks[0].ID != "task-1" {
		t.Errorf("List()[0].ID = %q, want %q", tasks[0].ID, "task-1")
	}

	// Close
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if !s.closed {
		t.Error("Close() did not set closed flag")
	}
}

func TestJobScheduler_Interface_Compliance(t *testing.T) {
	var s JobScheduler = &mockScheduler{}
	if s == nil {
		t.Fatal("mockScheduler does not satisfy JobScheduler")
	}
}
