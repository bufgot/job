// Package powerjob 提供基于 PowerJob Server 的 JobScheduler 适配器实现。
package powerjob

// ============================================================================
// PowerJob OpenAPI 协议定义
//
// 参考文档: https://www.yuque.com/powerjob/guidence/openapi
//
// TODO: 以下结构体基于 PowerJob 4.3.x OpenAPI 协议定义，
//   部分字段为推断，实际对接时需对照官方文档修正。
// ============================================================================

// ============================================================================
// 通用结构
// ============================================================================

// PowerJobRequest 为所有 PowerJob OpenAPI 请求的基础包装。
// 实际请求体需填充 content 字段并计算 signature。
type PowerJobRequest struct {
	// Content 为业务请求体的 JSON 序列化字符串。
	Content string `json:"content"`

	// Signature 为签名字段，算法：MD5(content + appPassword)。
	// 计算公式：signature = MD5(content + AuthToken)
	Signature string `json:"signature"`
}

// PowerJobResponse 为所有 PowerJob OpenAPI 响应的通用包装。
type PowerJobResponse struct {
	// Success 表示请求是否成功。
	Success bool `json:"success"`

	// Code 为业务错误码，0 表示成功。
	Code int `json:"code"`

	// Message 为错误信息描述。
	Message string `json:"message"`

	// Data 为业务响应数据（JSON 对象）。
	Data any `json:"data"`
}

// ============================================================================
// 任务管理（Job）
// ============================================================================

// SaveJobRequest 为 POST /job/save 请求体。
type SaveJobRequest struct {
	// AppID 为应用 ID，从 Namespace 解析（TODO: 需 appName → appID 映射或直接使用 appName）。
	AppID int64 `json:"appId,omitempty"`

	// JobName 为任务名称。
	JobName string `json:"jobName"`

	// JobDescription 为任务描述。
	JobDescription string `json:"jobDescription"`

	// JobParams 为任务默认参数（JSON 字符串）。
	JobParams string `json:"jobParams"`

	// TimeExpression 为定时表达式（CRON），留空表示仅手动触发。
	TimeExpression string `json:"timeExpression"`

	// TimeExpressionType 为定时表达式类型，通常为 CRON。
	TimeExpressionType string `json:"timeExpressionType"`

	// ExecuteType 为执行类型：STANDALONE / BROADCAST / MAP_REDUCE / MAP。
	ExecuteType string `json:"executeType"`

	// ProcessorType 为处理器类型：BUILT_IN / EXTERNAL / SHELL / PYTHON。
	ProcessorType string `json:"processorType"`

	// ProcessorInfo 为处理器信息，EXTERNAL 时填全限定类名。
	ProcessorInfo string `json:"processorInfo"`

	// InstanceTimeLimit 为单次执行超时时间（毫秒）。
	InstanceTimeLimit int64 `json:"instanceTimeLimit"`

	// MinCpuCores 为最小 CPU 核数要求。
	MinCpuCores float64 `json:"minCpuCores"`

	// MinMemory 为最小内存要求（GB）。
	MinMemory float64 `json:"minMemory"`

	// MinDiskSpace 为最小磁盘空间要求（GB）。
	MinDiskSpace float64 `json:"minDiskSpace"`

	// MaxInstanceNum 为最大同时运行实例数。
	MaxInstanceNum int `json:"maxInstanceNum"`

	// Concurrency 为并发度。
	Concurrency int `json:"concurrency"`

	// IsEnabled 为是否启用。
	IsEnabled bool `json:"isEnabled"`
}

// SaveJobResponse 为 POST /job/save 响应。
type SaveJobResponse struct {
	// JobID 为新创建或更新的任务 ID。
	JobID int64 `json:"id,omitempty"`
}

// QueryJobRequest 为 GET /job/list 请求参数。
type QueryJobRequest struct {
	// AppID 为应用 ID。
	AppID int64 `json:"appId"`

	// Index 为分页页码（从 0 开始）。
	Index int `json:"index"`

	// PageSize 为每页记录数。
	PageSize int `json:"pageSize"`
}

// QueryJobResponse 为 GET /job/list 响应。
type QueryJobResponse struct {
	// Data 为任务列表。
	Data []JobInfo `json:"data"`

	// Index 为当前页码。
	Index int `json:"index"`

	// PageSize 为当前页大小。
	PageSize int `json:"pageSize"`

	// TotalItems 为总记录数。
	TotalItems int64 `json:"totalItems"`
}

// JobInfo 为任务信息详情。
type JobInfo struct {
	// ID 为任务 ID。
	ID int64 `json:"id"`

	// JobName 为任务名称。
	JobName string `json:"jobName"`

	// JobDescription 为任务描述。
	JobDescription string `json:"jobDescription"`

	// JobParams 为任务默认参数。
	JobParams string `json:"jobParams"`

	// TimeExpression 为定时表达式。
	TimeExpression string `json:"timeExpression"`

	// InstanceTimeLimit 为单次执行超时（毫秒）。
	InstanceTimeLimit int64 `json:"instanceTimeLimit"`

	// Status 为任务状态：1-启用 0-禁用。
	Status int `json:"status"`
}

// ============================================================================
// 实例管理（Instance）
// ============================================================================

// RunJobRequest 为 POST /job/run 请求体。
type RunJobRequest struct {
	// AppID 为应用 ID。
	AppID int64 `json:"appId"`

	// JobID 为任务 ID。
	JobID int64 `json:"jobId"`

	// InstanceParams 为本次执行参数（JSON 字符串），覆盖任务默认参数。
	InstanceParams string `json:"instanceParams"`

	// DelayMs 为延迟执行毫秒数，0 表示立即执行。
	DelayMs int64 `json:"delayMs"`
}

// RunJobResponse 为 POST /job/run 响应。
type RunJobResponse struct {
	// InstanceID 为新创建的执行实例 ID。
	InstanceID int64 `json:"instanceId"`
}

// StopInstanceRequest 为 POST /instance/stop 请求体。
type StopInstanceRequest struct {
	// AppID 为应用 ID。
	AppID int64 `json:"appId"`

	// InstanceID 为要停止的实例 ID。
	InstanceID int64 `json:"instanceId"`
}

// InstanceDetailRequest 为 GET /instance/detail 请求参数。
type InstanceDetailRequest struct {
	// InstanceID 为实例 ID。
	InstanceID int64 `json:"instanceId"`
}

// InstanceDetailResponse 为 GET /instance/detail 响应。
type InstanceDetailResponse struct {
	// InstanceID 为实例 ID。
	InstanceID int64 `json:"instanceId"`

	// JobID 为所属任务 ID。
	JobID int64 `json:"jobId"`

	// Status 为实例状态码（见 InstanceStatus 常量）。
	Status int `json:"status"`

	// Result 为执行结果文本。
	Result string `json:"result"`

	// ExpectedTriggerTime 为计划触发时间（毫秒时间戳）。
	ExpectedTriggerTime int64 `json:"expectedTriggerTime"`

	// ActualTriggerTime 为实际触发时间（毫秒时间戳）。
	ActualTriggerTime int64 `json:"actualTriggerTime"`

	// FinishedTime 为完成时间（毫秒时间戳），0 表示未完成。
	FinishedTime int64 `json:"finishedTime"`

	// RunningTimes 为已运行时长（毫秒）。
	RunningTimes int64 `json:"runningTimes"`

	// TaskTrackerAddress 为执行 worker 地址。
	TaskTrackerAddress string `json:"taskTrackerAddress"`
}

// InstanceStatus 枚举（PowerJob 4.3.x 定义）。
const (
	// InstanceStatusWaitingDispatch 等待调度（Worker 分配）。
	InstanceStatusWaitingDispatch = 1

	// InstanceStatusWaitWorkerReceive 等待 Worker 接收。
	InstanceStatusWaitWorkerReceive = 2

	// InstanceStatusRunning 运行中。
	InstanceStatusRunning = 3

	// InstanceStatusFailed 执行失败。
	InstanceStatusFailed = 4

	// InstanceStatusSucceed 执行成功。
	InstanceStatusSucceed = 5

	// InstanceStatusCanceled 已取消。
	InstanceStatusCanceled = 9

	// InstanceStatusStopped 已手动停止。
	InstanceStatusStopped = 10
)
