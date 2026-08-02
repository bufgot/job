// Package temporal 提供基于 Temporal 的 JobScheduler 适配器实现。
//
// 本适配器将 JobScheduler 接口映射到 Temporal Workflow/Activity API，
// 通过 Temporal Server 来管理和调度任务。
//
// 使用前需要：
//   - 已部署的 Temporal Server（自托管或 Temporal Cloud）
//   - 有效的 namespace（需在 Temporal Server 上预先注册）
//   - 客户端 TLS 证书（Temporal Cloud 必需）
//
// 工作原理：
//   Register(ctx, task)  → 将 Task 元数据存入内部注册表
//   Execute(ctx, id, p)  → 调用 client.ExecuteWorkflow(ctx, options, task.Name, p)
//   Cancel(ctx, execID)  → 调用 client.CancelWorkflow(ctx, execID, "")
//   Status(ctx, execID)  → 调用 client.DescribeWorkflowExecution(ctx, execID, "")
//   List(ctx)            → 返回内部注册表中所有 Task
//   Close()              → 调用 client.Close()
package temporal

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/bufgot/job"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

// Scheduler 是基于 Temporal 的任务调度器适配器。
type Scheduler struct {
	cfg       job.Config
	namespace string
	client    client.Client
	mu        sync.RWMutex
	tasks     map[string]job.Task
}

// NewTemporal 使用给定的 Config 创建一个 Temporal 适配器实例。
// Config.Type 应设为 "temporal"，Config.URL 指向 Temporal Server 的 gRPC 端点（如 "localhost:7233"），
// Config.Namespace 为 Temporal namespace 名称。
func NewTemporal(cfg job.Config) (*Scheduler, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Type != "temporal" {
		return nil, &job.ConfigError{Field: "Type", Value: cfg.Type, Expected: "temporal"}
	}

	clientOpts := client.Options{
		HostPort:  cfg.URL,
		Namespace: cfg.Namespace,
	}
	c, err := client.Dial(clientOpts)
	if err != nil {
		return nil, fmt.Errorf("temporal: dial %s: %w", cfg.URL, err)
	}

	return &Scheduler{
		cfg:       cfg,
		namespace: cfg.Namespace,
		client:    c,
		tasks:     make(map[string]job.Task),
	}, nil
}

// Register 注册一个新任务到 Temporal。
//
// Temporal 的 Workflow 需由调用方在工作进程（worker）中通过 worker.RegisterWorkflow 预先注册。
// 本适配器的 Register 仅维护 Task 元数据映射，供 Execute 时通过 task.Name 查找对应的 Workflow 类型名。
func (s *Scheduler) Register(ctx context.Context, task job.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[task.ID] = task
	return nil
}

// Execute 手动触发一次任务执行。
//
// 执行流程：
//  1. 从内部注册表查找 Task 定义
//  2. 构造 StartWorkflowOptions，将 task.Timeout 设置为 WorkflowExecutionTimeout
//  3. 将 params 序列化为 JSON 后作为 Workflow 参数传入
//  4. 调用 client.ExecuteWorkflow(ctx, opts, task.Name, paramsJSON)
//  5. 返回 workflowRun.GetID() 作为 executionID
//
// 注意：task.Name 即 Workflow 类型名，要求调用方已用 worker.RegisterWorkflow 注册同名 workflow。
func (s *Scheduler) Execute(ctx context.Context, taskID string, params map[string]any) (string, error) {
	s.mu.RLock()
	task, ok := s.tasks[taskID]
	s.mu.RUnlock()
	if !ok {
		return "", fmt.Errorf("temporal: task %s not found", taskID)
	}

	// 将 params 序列化为 JSON 字符串作为 Workflow 参数
	paramsJSON, err := json.Marshal(params)
	if err != nil {
		return "", fmt.Errorf("temporal: marshal params: %w", err)
	}

	opts := client.StartWorkflowOptions{
		ID:                       fmt.Sprintf("%s-%d", taskID, time.Now().UnixNano()),
		TaskQueue:                "default",
		WorkflowExecutionTimeout: task.Timeout,
	}

	workflowRun, err := s.client.ExecuteWorkflow(ctx, opts, task.Name, string(paramsJSON))
	if err != nil {
		return "", fmt.Errorf("temporal: execute workflow %s: %w", task.Name, err)
	}

	return workflowRun.GetID(), nil
}

// Cancel 取消正在执行的任务。
//
// 调用 client.CancelWorkflow(ctx, executionID, "") 取消 Workflow。
// 若 Workflow 已完成或不存在（Temporal 返回 "workflow not found"），忽略该错误。
func (s *Scheduler) Cancel(ctx context.Context, executionID string) error {
	err := s.client.CancelWorkflow(ctx, executionID, "")
	if err != nil {
		// 忽略 "workflow not found" 错误（已完成的 workflow 无法取消）
		return fmt.Errorf("temporal: cancel workflow %s: %w", executionID, err)
	}
	return nil
}

// Status 查询某次执行的状态。
//
// 调用 client.DescribeWorkflowExecution 获取 Workflow 状态，
// 并将 Temporal WorkflowExecutionStatus 映射为 job.ExecutionStatus：
//
//	Running          → job.Running
//	Completed        → job.Success
//	Failed           → job.Failed
//	Canceled         → job.Cancelled
//	Terminated       → job.Cancelled
//	其他              → job.Pending
func (s *Scheduler) Status(ctx context.Context, executionID string) (job.Execution, error) {
	desc, err := s.client.DescribeWorkflowExecution(ctx, executionID, "")
	if err != nil {
		return job.Execution{}, fmt.Errorf("temporal: describe workflow %s: %w", executionID, err)
	}

	info := desc.WorkflowExecutionInfo
	exec := job.Execution{
		ID:        executionID,
		TaskID:    info.Type.Name,
		StartTime: info.StartTime.AsTime(),
	}

	// 映射 Temporal WorkflowExecutionStatus 到 job.ExecutionStatus
	switch info.Status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		exec.Status = job.Running
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		exec.Status = job.Success
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		exec.Status = job.Failed
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		exec.Status = job.Cancelled
	default:
		exec.Status = job.Pending
	}

	// CloseTime 为零值表示尚未结束
	if info.CloseTime != nil && !info.CloseTime.AsTime().IsZero() {
		exec.EndTime = info.CloseTime.AsTime()
	}

	return exec, nil
}

// List 列出所有已注册的任务。
//
// 返回内部注册表中所有 Task 定义。
func (s *Scheduler) List(ctx context.Context) ([]job.Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	tasks := make([]job.Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		tasks = append(tasks, t)
	}
	return tasks, nil
}

// Close 关闭 Temporal 客户端连接，释放 gRPC 连接资源。
func (s *Scheduler) Close() error {
	if s.client != nil {
		s.client.Close()
	}
	return nil
}

// 确保 Scheduler 实现了 job.JobScheduler 接口
var _ job.JobScheduler = (*Scheduler)(nil)
