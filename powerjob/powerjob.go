// Package powerjob 提供基于 PowerJob Server 的 JobScheduler 适配器实现。
//
// 本适配器通过 HTTP 协议与 PowerJob Server 通信，
// 使用 PowerJob OpenAPI 来管理和调度任务。
//
// 使用前需要：
//   - 已部署的 PowerJob Server（版本 >= 4.3.0）
//   - 有效的 appName（即 job.Config.Namespace）
//   - 已注册的 app 及其密码（即 job.Config.AuthToken）
package powerjob

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/bufgot/job"
)

// Scheduler 是基于 PowerJob Server 的任务调度器适配器。
type Scheduler struct {
	cfg    job.Config
	host   string
	client *PowerJobClient

	// mu 保护 tasks 和 jobIDs 的并发读写。
	mu sync.RWMutex

	// tasks 映射用户指定的 taskID 到完整的 Task 定义。
	tasks map[string]job.Task

	// jobIDs 映射用户指定的 taskID 到 PowerJob Server 分配的 jobID（int64）。
	jobIDs map[string]int64

	// appID 为 PowerJob 应用 ID，当前暂用 0，后续可扩展为从配置或查询获取。
	appID int64
}

// NewPowerJob 使用给定的 Config 创建一个 PowerJob 适配器实例。
// Config.Type 应设为 "powerjob"，Config.URL 指向 PowerJob Server 的 HTTP 端点（如 "http://localhost:7700"），
// Config.Namespace 为 PowerJob 的 appName（需在 PowerJob 控制台预先注册），
// Config.AuthToken 为 app 密码。
func NewPowerJob(cfg job.Config) (*Scheduler, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Type != "powerjob" {
		return nil, &job.ConfigError{Field: "Type", Value: cfg.Type, Expected: "powerjob"}
	}

	client, err := NewPowerJobClient(cfg.URL, cfg.Namespace, cfg.AuthToken)
	if err != nil {
		return nil, fmt.Errorf("powerjob: create client: %w", err)
	}

	s := &Scheduler{
		cfg:    cfg,
		host:   cfg.URL,
		client: client,
		tasks:  make(map[string]job.Task),
		jobIDs: make(map[string]int64),
		appID:  0, // TODO: 后续可从配置扩展或通过 appName 查询获取
	}

	return s, nil
}

// Register 注册一个新任务到 PowerJob Server。
//
// 调用 POST /job/save 接口，将 job.Task 映射为 SaveJobRequest：
//   - Task.Cron 映射为 timeExpression
//   - Task.Timeout 映射为 instanceTimeLimit（毫秒）
//   - Task.Params 映射为 jobParams（JSON 字符串）
//
// 注册成功后，将 PowerJob 分配的 jobID 存入内部注册表。
func (s *Scheduler) Register(ctx context.Context, task job.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 检查是否已注册
	if _, exists := s.tasks[task.ID]; exists {
		return fmt.Errorf("powerjob: task %q already registered", task.ID)
	}

	// 序列化默认参数
	paramsJSON, err := json.Marshal(task.Params)
	if err != nil {
		return fmt.Errorf("powerjob: marshal task params: %w", err)
	}

	// 构造 SaveJobRequest
	req := SaveJobRequest{
		AppID:              s.appID,
		JobName:            task.Name,
		JobDescription:     task.Description,
		JobParams:          string(paramsJSON),
		TimeExpression:     task.Cron,
		TimeExpressionType: "CRON",
		ExecuteType:        "STANDALONE",
		ProcessorType:      "BUILT_IN",
		InstanceTimeLimit:  task.Timeout.Milliseconds(),
		IsEnabled:          true,
	}

	reqBytes, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("powerjob: marshal save job request: %w", err)
	}

	resp, err := s.client.Post("/job/save", string(reqBytes))
	if err != nil {
		return fmt.Errorf("powerjob: register task: %w", err)
	}

	// 解析响应，获取 PowerJob 分配的 jobID
	var saveResp SaveJobResponse
	if err := unmarshalData(resp.Data, &saveResp); err != nil {
		return fmt.Errorf("powerjob: parse save job response: %w", err)
	}

	// 存入注册表
	s.tasks[task.ID] = task
	s.jobIDs[task.ID] = saveResp.JobID

	return nil
}

// Execute 手动触发一次任务执行。
//
// 调用 POST /job/run 接口：
//   - 从注册表查找 taskID 对应的 jobID
//   - params 序列化为 instanceParams JSON 字符串
//   - 返回 RunJobResponse 中的 instanceId（字符串形式）
func (s *Scheduler) Execute(ctx context.Context, taskID string, params map[string]any) (string, error) {
	s.mu.RLock()
	jobID, exists := s.jobIDs[taskID]
	s.mu.RUnlock()

	if !exists {
		return "", fmt.Errorf("powerjob: task %q not registered", taskID)
	}

	// 序列化执行参数
	paramsJSON, err := json.Marshal(params)
	if err != nil {
		return "", fmt.Errorf("powerjob: marshal execute params: %w", err)
	}

	req := RunJobRequest{
		AppID:          s.appID,
		JobID:          jobID,
		InstanceParams: string(paramsJSON),
		DelayMs:        0, // 立即执行
	}

	reqBytes, err := json.Marshal(req)
	if err != nil {
		return "", fmt.Errorf("powerjob: marshal run job request: %w", err)
	}

	resp, err := s.client.Post("/job/run", string(reqBytes))
	if err != nil {
		return "", fmt.Errorf("powerjob: execute task: %w", err)
	}

	var runResp RunJobResponse
	if err := unmarshalData(resp.Data, &runResp); err != nil {
		return "", fmt.Errorf("powerjob: parse run job response: %w", err)
	}

	return strconv.FormatInt(runResp.InstanceID, 10), nil
}

// Cancel 取消正在执行的任务实例。
//
// 调用 POST /instance/stop 接口，传入 executionID 作为 instanceId。
func (s *Scheduler) Cancel(ctx context.Context, executionID string) error {
	instanceID, err := strconv.ParseInt(executionID, 10, 64)
	if err != nil {
		return fmt.Errorf("powerjob: invalid execution ID %q: %w", executionID, err)
	}

	req := StopInstanceRequest{
		AppID:      s.appID,
		InstanceID: instanceID,
	}

	reqBytes, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("powerjob: marshal stop instance request: %w", err)
	}

	if _, err := s.client.Post("/instance/stop", string(reqBytes)); err != nil {
		return fmt.Errorf("powerjob: cancel execution: %w", err)
	}

	return nil
}

// Status 查询某次执行的状态与结果。
//
// 调用 GET /instance/detail 接口，将返回的 InstanceStatus
// 映射为 job.ExecutionStatus：
//
//	WaitingDispatch / WaitWorkerReceive → job.Pending
//	Running                            → job.Running
//	Succeed                            → job.Success
//	Failed                             → job.Failed
//	Stopped / Canceled                 → job.Cancelled
func (s *Scheduler) Status(ctx context.Context, executionID string) (job.Execution, error) {
	instanceID, err := strconv.ParseInt(executionID, 10, 64)
	if err != nil {
		return job.Execution{}, fmt.Errorf("powerjob: invalid execution ID %q: %w", executionID, err)
	}

	req := InstanceDetailRequest{
		InstanceID: instanceID,
	}

	reqBytes, err := json.Marshal(req)
	if err != nil {
		return job.Execution{}, fmt.Errorf("powerjob: marshal instance detail request: %w", err)
	}

	resp, err := s.client.Get("/instance/detail", string(reqBytes))
	if err != nil {
		return job.Execution{}, fmt.Errorf("powerjob: query instance status: %w", err)
	}

	var detail InstanceDetailResponse
	if err := unmarshalData(resp.Data, &detail); err != nil {
		return job.Execution{}, fmt.Errorf("powerjob: parse instance detail response: %w", err)
	}

	return job.Execution{
		ID:        executionID,
		TaskID:    strconv.FormatInt(detail.JobID, 10),
		Status:    mapInstanceStatus(detail.Status),
		StartTime: msToTime(detail.ActualTriggerTime),
		EndTime:   msToTime(detail.FinishedTime),
		Result:    detail.Result,
	}, nil
}

// List 列出 PowerJob Server 上所有已注册的任务。
//
// 调用 GET /job/list 接口，分页获取全部任务，
// 将 JobInfo 映射为 job.Task 返回。
func (s *Scheduler) List(ctx context.Context) ([]job.Task, error) {
	req := QueryJobRequest{
		AppID:    s.appID,
		Index:    0,
		PageSize: 100,
	}

	reqBytes, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("powerjob: marshal query job request: %w", err)
	}

	resp, err := s.client.Get("/job/list", string(reqBytes))
	if err != nil {
		return nil, fmt.Errorf("powerjob: list tasks: %w", err)
	}

	var queryResp QueryJobResponse
	if err := unmarshalData(resp.Data, &queryResp); err != nil {
		return nil, fmt.Errorf("powerjob: parse job list response: %w", err)
	}

	tasks := make([]job.Task, 0, len(queryResp.Data))
	for _, info := range queryResp.Data {
		// 尝试解析任务默认参数
		var params map[string]any
		if info.JobParams != "" {
			if err := json.Unmarshal([]byte(info.JobParams), &params); err != nil {
				params = make(map[string]any)
			}
		}
		if params == nil {
			params = make(map[string]any)
		}

		tasks = append(tasks, job.Task{
			ID:          strconv.FormatInt(info.ID, 10),
			Name:        info.JobName,
			Cron:        info.TimeExpression,
			Timeout:     time.Duration(info.InstanceTimeLimit) * time.Millisecond,
			Params:      params,
			Description: info.JobDescription,
		})
	}

	return tasks, nil
}

// Close 释放 PowerJob HTTP 客户端资源。
// PowerJob 基于 HTTP 短连接，无持久连接，无需额外清理。
func (s *Scheduler) Close() error {
	return nil
}

// mapInstanceStatus 将 PowerJob 实例状态码映射为 job.ExecutionStatus。
func mapInstanceStatus(status int) job.ExecutionStatus {
	switch status {
	case InstanceStatusWaitingDispatch, InstanceStatusWaitWorkerReceive:
		return job.Pending
	case InstanceStatusRunning:
		return job.Running
	case InstanceStatusSucceed:
		return job.Success
	case InstanceStatusFailed:
		return job.Failed
	case InstanceStatusCanceled, InstanceStatusStopped:
		return job.Cancelled
	default:
		return job.Pending
	}
}

// msToTime 将毫秒时间戳转换为 time.Time，0 值返回零值 time.Time。
func msToTime(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.Unix(0, ms*int64(time.Millisecond))
}

// unmarshalData 将 PowerJobResponse.Data（类型为 any）转换为目标类型。
// 通过 JSON 序列化再反序列化的方式完成类型转换。
func unmarshalData(data any, target interface{}) error {
	dataBytes, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("marshal data: %w", err)
	}
	if err := json.Unmarshal(dataBytes, target); err != nil {
		return fmt.Errorf("unmarshal data: %w", err)
	}
	return nil
}

// 确保 Scheduler 实现了 job.JobScheduler 接口
var _ job.JobScheduler = (*Scheduler)(nil)
