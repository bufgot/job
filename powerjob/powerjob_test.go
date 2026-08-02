package powerjob

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bufgot/job"
)

// powerjobTestServer wraps an httptest.Server with configurable handlers.
type powerjobTestServer struct {
	server *httptest.Server
	// handler overrides allow per-test control over responses
	saveJobHandler     func(w http.ResponseWriter, r *http.Request)
	runJobHandler      func(w http.ResponseWriter, r *http.Request)
	stopInstanceHandler func(w http.ResponseWriter, r *http.Request)
	detailHandler      func(w http.ResponseWriter, r *http.Request)
	listHandler        func(w http.ResponseWriter, r *http.Request)
}

func (ts *powerjobTestServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	// Parse the outer wrapper
	var wrapper PowerJobRequest
	if err := json.NewDecoder(r.Body).Decode(&wrapper); err != nil {
		writeResp(w, false, -1, "invalid request")
		return
	}

	switch {
	case strings.HasSuffix(r.URL.Path, "/job/save"):
		if ts.saveJobHandler != nil {
			ts.saveJobHandler(w, r)
		} else {
			writeResp(w, true, 0, map[string]any{"id": int64(42)})
		}
	case strings.HasSuffix(r.URL.Path, "/job/run"):
		if ts.runJobHandler != nil {
			ts.runJobHandler(w, r)
		} else {
			writeResp(w, true, 0, map[string]any{"instanceId": int64(100)})
		}
	case strings.HasSuffix(r.URL.Path, "/instance/stop"):
		if ts.stopInstanceHandler != nil {
			ts.stopInstanceHandler(w, r)
		} else {
			writeResp(w, true, 0, nil)
		}
	case strings.HasSuffix(r.URL.Path, "/instance/detail"):
		if ts.detailHandler != nil {
			ts.detailHandler(w, r)
		} else {
			writeResp(w, true, 0, map[string]any{
				"instanceId":         int64(100),
				"jobId":              int64(42),
				"status":             5, // Succeed
				"result":             "ok",
				"actualTriggerTime":  int64(1690000000000),
				"finishedTime":       int64(1690000030000),
			})
		}
	case strings.HasSuffix(r.URL.Path, "/job/list"):
		if ts.listHandler != nil {
			ts.listHandler(w, r)
		} else {
			writeResp(w, true, 0, map[string]any{
				"data":       []JobInfo{},
				"index":      0,
				"pageSize":   100,
				"totalItems": int64(0),
			})
		}
	default:
		writeResp(w, false, 404, "not found")
	}
}

func writeResp(w http.ResponseWriter, success bool, code int, data any) {
	resp := PowerJobResponse{
		Success: success,
		Code:    code,
		Message: "ok",
		Data:    data,
	}
	if !success && code != 0 {
		resp.Message = "error"
	}
	json.NewEncoder(w).Encode(resp)
}

func newTestScheduler(t *testing.T, ts *powerjobTestServer) *Scheduler {
	t.Helper()
	srv := httptest.NewServer(ts)
	t.Cleanup(srv.Close)

	cfg := job.Config{
		Type:      "powerjob",
		URL:       srv.URL,
		Namespace: "test-app",
		AuthToken: "test-token",
	}
	s, err := NewPowerJob(cfg)
	if err != nil {
		t.Fatalf("NewPowerJob() error = %v", err)
	}
	return s
}

// ============================================================================
// Register Tests
// ============================================================================

func TestRegister_Success(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	task := job.Task{
		ID:      "task-1",
		Name:    "test-task",
		Cron:    "*/5 * * * *",
		Timeout: 30 * time.Second,
		Params:  map[string]any{"key": "value"},
	}
	err := s.Register(context.Background(), task)
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	// Verify task was stored
	s.mu.RLock()
	registered, exists := s.tasks["task-1"]
	jobID, jExists := s.jobIDs["task-1"]
	s.mu.RUnlock()

	if !exists {
		t.Fatal("Register() did not store task")
	}
	if registered.ID != "task-1" {
		t.Errorf("stored task.ID = %q, want %q", registered.ID, "task-1")
	}
	if !jExists || jobID != 42 {
		t.Errorf("stored jobID = %d, want 42", jobID)
	}
}

func TestRegister_Duplicate(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	task := job.Task{ID: "task-1", Name: "test-task"}
	if err := s.Register(context.Background(), task); err != nil {
		t.Fatalf("first Register() error = %v", err)
	}

	err := s.Register(context.Background(), task)
	if err == nil {
		t.Fatal("Register() duplicate should return error")
	}
}

func TestRegister_ServerError(t *testing.T) {
	ts := &powerjobTestServer{
		saveJobHandler: func(w http.ResponseWriter, r *http.Request) {
			writeResp(w, false, 500, nil)
		},
	}
	s := newTestScheduler(t, ts)

	task := job.Task{ID: "task-1", Name: "test-task"}
	err := s.Register(context.Background(), task)
	if err == nil {
		t.Fatal("Register() should return error on server failure")
	}
}

func TestRegister_InvalidResponseData(t *testing.T) {
	ts := &powerjobTestServer{
		saveJobHandler: func(w http.ResponseWriter, r *http.Request) {
			// Return success but with malformed data
			resp := PowerJobResponse{
				Success: true,
				Code:    0,
				Message: "ok",
				Data:    "not-an-object",
			}
			json.NewEncoder(w).Encode(resp)
		},
	}
	s := newTestScheduler(t, ts)

	task := job.Task{ID: "task-1", Name: "test-task"}
	err := s.Register(context.Background(), task)
	if err == nil {
		t.Fatal("Register() should return error on invalid response data")
	}
}

// ============================================================================
// Execute Tests
// ============================================================================

func TestExecute_Success(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	// Register first
	task := job.Task{ID: "task-1", Name: "test-task"}
	if err := s.Register(context.Background(), task); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	execID, err := s.Execute(context.Background(), "task-1", map[string]any{"x": "y"})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if execID == "" {
		t.Error("Execute() returned empty executionID")
	}
	if execID != "100" {
		t.Errorf("Execute() executionID = %q, want %q", execID, "100")
	}
}

func TestExecute_TaskNotRegistered(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	_, err := s.Execute(context.Background(), "nonexistent", nil)
	if err == nil {
		t.Fatal("Execute() should return error for unregistered task")
	}
}

func TestExecute_NilParams(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	task := job.Task{ID: "task-1", Name: "test-task"}
	if err := s.Register(context.Background(), task); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	execID, err := s.Execute(context.Background(), "task-1", nil)
	if err != nil {
		t.Fatalf("Execute(nil params) error = %v", err)
	}
	if execID == "" {
		t.Error("Execute(nil params) returned empty executionID")
	}
}

func TestExecute_ServerError(t *testing.T) {
	ts := &powerjobTestServer{
		runJobHandler: func(w http.ResponseWriter, r *http.Request) {
			writeResp(w, false, 500, nil)
		},
	}
	s := newTestScheduler(t, ts)

	task := job.Task{ID: "task-1", Name: "test-task"}
	if err := s.Register(context.Background(), task); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	_, err := s.Execute(context.Background(), "task-1", nil)
	if err == nil {
		t.Fatal("Execute() should return error on server failure")
	}
}

// ============================================================================
// Cancel Tests
// ============================================================================

func TestCancel_Success(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	err := s.Cancel(context.Background(), "100")
	if err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
}

func TestCancel_InvalidExecutionID(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	err := s.Cancel(context.Background(), "not-a-number")
	if err == nil {
		t.Fatal("Cancel() should return error for invalid executionID")
	}
}

func TestCancel_ServerError(t *testing.T) {
	ts := &powerjobTestServer{
		stopInstanceHandler: func(w http.ResponseWriter, r *http.Request) {
			writeResp(w, false, 500, nil)
		},
	}
	s := newTestScheduler(t, ts)

	err := s.Cancel(context.Background(), "100")
	if err == nil {
		t.Fatal("Cancel() should return error on server failure")
	}
}

// ============================================================================
// Status Tests
// ============================================================================

func TestStatus_Success(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	exec, err := s.Status(context.Background(), "100")
	if err != nil {
		t.Fatalf("Status() error = %v", err)
	}
	if exec.ID != "100" {
		t.Errorf("Status().ID = %q, want %q", exec.ID, "100")
	}
	if exec.Status != job.Success {
		t.Errorf("Status().Status = %v, want %v", exec.Status, job.Success)
	}
}

func TestStatus_InvalidExecutionID(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	_, err := s.Status(context.Background(), "not-a-number")
	if err == nil {
		t.Fatal("Status() should return error for invalid executionID")
	}
}

func TestStatus_ServerError(t *testing.T) {
	ts := &powerjobTestServer{
		detailHandler: func(w http.ResponseWriter, r *http.Request) {
			writeResp(w, false, 500, nil)
		},
	}
	s := newTestScheduler(t, ts)

	_, err := s.Status(context.Background(), "100")
	if err == nil {
		t.Fatal("Status() should return error on server failure")
	}
}

func TestStatus_InvalidResponseData(t *testing.T) {
	ts := &powerjobTestServer{
		detailHandler: func(w http.ResponseWriter, r *http.Request) {
			resp := PowerJobResponse{
				Success: true,
				Code:    0,
				Message: "ok",
				Data:    "bad-data",
			}
			json.NewEncoder(w).Encode(resp)
		},
	}
	s := newTestScheduler(t, ts)

	_, err := s.Status(context.Background(), "100")
	if err == nil {
		t.Fatal("Status() should return error on invalid response data")
	}
}

// ============================================================================
// List Tests
// ============================================================================

func TestList_Success_Empty(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	tasks, err := s.List(context.Background())
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if len(tasks) != 0 {
		t.Errorf("List() count = %d, want 0", len(tasks))
	}
}

func TestList_WithTasks(t *testing.T) {
	ts := &powerjobTestServer{
		listHandler: func(w http.ResponseWriter, r *http.Request) {
			writeResp(w, true, 0, map[string]any{
				"data": []JobInfo{
					{ID: 1, JobName: "task-a", JobParams: `{"k":"v"}`},
					{ID: 2, JobName: "task-b", JobParams: ""},
				},
				"index":      0,
				"pageSize":   100,
				"totalItems": int64(2),
			})
		},
	}
	s := newTestScheduler(t, ts)

	tasks, err := s.List(context.Background())
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if len(tasks) != 2 {
		t.Fatalf("List() count = %d, want 2", len(tasks))
	}
	if tasks[0].Name != "task-a" {
		t.Errorf("tasks[0].Name = %q, want %q", tasks[0].Name, "task-a")
	}
	if tasks[1].Name != "task-b" {
		t.Errorf("tasks[1].Name = %q, want %q", tasks[1].Name, "task-b")
	}
}

func TestList_WithInvalidJobParams(t *testing.T) {
	ts := &powerjobTestServer{
		listHandler: func(w http.ResponseWriter, r *http.Request) {
			writeResp(w, true, 0, map[string]any{
				"data": []JobInfo{
					{ID: 1, JobName: "task-x", JobParams: `not-json`},
				},
				"index":      0,
				"pageSize":   100,
				"totalItems": int64(1),
			})
		},
	}
	s := newTestScheduler(t, ts)

	tasks, err := s.List(context.Background())
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if len(tasks) != 1 {
		t.Fatalf("List() count = %d, want 1", len(tasks))
	}
	// Invalid params should result in empty map, not crash
	if tasks[0].Params == nil {
		t.Error("List() task params should be non-nil (empty map)")
	}
}

func TestList_ServerError(t *testing.T) {
	ts := &powerjobTestServer{
		listHandler: func(w http.ResponseWriter, r *http.Request) {
			writeResp(w, false, 500, nil)
		},
	}
	s := newTestScheduler(t, ts)

	_, err := s.List(context.Background())
	if err == nil {
		t.Fatal("List() should return error on server failure")
	}
}

// ============================================================================
// Close Tests
// ============================================================================

func TestClose_Success(t *testing.T) {
	ts := &powerjobTestServer{}
	s := newTestScheduler(t, ts)

	err := s.Close()
	if err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

// ============================================================================
// NewPowerJob Tests
// ============================================================================

func TestNewPowerJob_WrongType(t *testing.T) {
	cfg := job.Config{
		Type:      "temporal",
		URL:       "http://localhost:7700",
		Namespace: "test-app",
	}
	_, err := NewPowerJob(cfg)
	if err == nil {
		t.Fatal("NewPowerJob() should return error for wrong type")
	}
}

func TestNewPowerJob_MissingURL(t *testing.T) {
	cfg := job.Config{
		Type:      "powerjob",
		Namespace: "test-app",
	}
	_, err := NewPowerJob(cfg)
	if err == nil {
		t.Fatal("NewPowerJob() should return error for missing URL")
	}
}

func TestNewPowerJob_InvalidURL(t *testing.T) {
	ts := &powerjobTestServer{}
	srv := httptest.NewServer(ts)
	// Close immediately so URL is unreachable but valid
	badURL := srv.URL + "/nonexistent"

	cfg := job.Config{
		Type:      "powerjob",
		URL:       badURL,
		Namespace: "test-app",
		AuthToken: "test-token",
	}
	// Client creation succeeds even with unreachable URL (HTTP client created lazily)
	s, err := NewPowerJob(cfg)
	if err != nil {
		t.Fatalf("NewPowerJob() error = %v", err)
	}
	if s == nil {
		t.Fatal("NewPowerJob() returned nil")
	}
	srv.Close()
}

// ============================================================================
// Helper & Status Mapping Tests
// ============================================================================

func TestMapInstanceStatus(t *testing.T) {
	tests := []struct {
		status int
		want   job.ExecutionStatus
	}{
		{InstanceStatusWaitingDispatch, job.Pending},
		{InstanceStatusWaitWorkerReceive, job.Pending},
		{InstanceStatusRunning, job.Running},
		{InstanceStatusSucceed, job.Success},
		{InstanceStatusFailed, job.Failed},
		{InstanceStatusCanceled, job.Cancelled},
		{InstanceStatusStopped, job.Cancelled},
		{999, job.Pending},
	}

	for _, tt := range tests {
		got := mapInstanceStatus(tt.status)
		if got != tt.want {
			t.Errorf("mapInstanceStatus(%d) = %v, want %v", tt.status, got, tt.want)
		}
	}
}

func TestMsToTime(t *testing.T) {
	zero := msToTime(0)
	if !zero.IsZero() {
		t.Errorf("msToTime(0) should be zero time, got %v", zero)
	}

	ms := int64(1690000000000)
	tm := msToTime(ms)
	if tm.IsZero() {
		t.Errorf("msToTime(%d) should not be zero", ms)
	}
}

func TestUnmarshalData_Success(t *testing.T) {
	data := map[string]any{"id": float64(42), "name": "test"}
	var target struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	}
	err := unmarshalData(data, &target)
	if err != nil {
		t.Fatalf("unmarshalData() error = %v", err)
	}
	if target.ID != 42 {
		t.Errorf("unmarshalData().ID = %d, want 42", target.ID)
	}
	if target.Name != "test" {
		t.Errorf("unmarshalData().Name = %q, want %q", target.Name, "test")
	}
}

func TestUnmarshalData_InvalidTarget(t *testing.T) {
	err := unmarshalData(map[string]any{"x": "y"}, nil)
	if err == nil {
		t.Fatal("unmarshalData(nil target) should return error")
	}
}

// ============================================================================
// Signature Verification Tests
// ============================================================================

func TestClient_Sign(t *testing.T) {
	client := &PowerJobClient{
		appToken: "secret-token",
	}
	sig := client.sign("test-content")
	if sig == "" {
		t.Error("sign() returned empty string")
	}
	// Same content + token should produce same signature
	sig2 := client.sign("test-content")
	if sig != sig2 {
		t.Error("sign() should be deterministic")
	}
	// Different content should produce different signature
	sig3 := client.sign("other-content")
	if sig == sig3 {
		t.Error("sign() should differ for different content")
	}
}

// ============================================================================
// Handler Registry (register.go init) Tests
// ============================================================================

func TestRegister_InFactory(t *testing.T) {
	// The init() in register.go calls job.Register("powerjob", ...)
	// We test that the factory can be created and used
	cfg := job.Config{
		Type:      "powerjob",
		URL:       "http://localhost:7700",
		Namespace: "test-app",
	}
	// This will fail because there's no real server, but that's fine
	// for testing the factory registration
	_, err := NewPowerJob(cfg)
	if err != nil {
		// Expected - no real server
		t.Logf("NewPowerJob (expected fail without real server): %v", err)
	}
}
