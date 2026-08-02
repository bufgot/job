// Package job 提供统一的 JobScheduler 任务调度抽象接口。
// 通过门面+适配器模式，支持 Temporal、PowerJob 等多种后端，
// 调用方只需依赖本接口，无需关心具体实现。
package job

import (
	"context"
	"time"
)

// Task 表示一个注册到调度器的任务定义。
type Task struct {
	// ID 为任务的唯一标识符，由调用方指定。
	ID string

	// Name 为任务的可读名称。
	Name string

	// Cron 为定时调度表达式（兼容 cron 标准），
	// 留空表示任务仅支持手动触发。
	Cron string

	// Timeout 为单次执行的最大超时时间。
	Timeout time.Duration

	// Params 为任务的默认参数表，执行时可被 Execute 传入的 params 覆盖或合并。
	Params map[string]any

	// Description 为任务用途的简要描述。
	Description string
}

// ExecutionStatus 表示一次任务执行的生命周期状态。
type ExecutionStatus int

const (
	// Pending 表示执行已创建但尚未开始。
	Pending ExecutionStatus = iota

	// Running 表示执行正在进行中。
	Running

	// Success 表示执行已成功完成。
	Success

	// Failed 表示执行已失败。
	Failed

	// Cancelled 表示执行已被取消。
	Cancelled
)

// String 返回 ExecutionStatus 的可读名称。
func (s ExecutionStatus) String() string {
	switch s {
	case Pending:
		return "Pending"
	case Running:
		return "Running"
	case Success:
		return "Success"
	case Failed:
		return "Failed"
	case Cancelled:
		return "Cancelled"
	default:
		return "Unknown"
	}
}

// Execution 表示一次任务执行实例。
type Execution struct {
	// ID 为执行的唯一标识符，由调度器生成。
	ID string

	// TaskID 为本次执行对应的任务 ID。
	TaskID string

	// Status 为当前执行状态。
	Status ExecutionStatus

	// StartTime 为执行开始时间，零值表示尚未开始。
	StartTime time.Time

	// EndTime 为执行结束时间，零值表示尚未结束。
	EndTime time.Time

	// Result 为执行成功时的输出结果。
	Result string

	// Error 为执行失败时的错误信息。
	Error string
}

// JobScheduler 是任务调度器的统一抽象接口。
// 所有后端适配器（Temporal、PowerJob 等）必须实现本接口。
type JobScheduler interface {
	// Register 向调度器注册一个新任务。
	// 返回错误表示注册失败（如 ID 冲突、连接不可用等）。
	Register(ctx context.Context, task Task) error

	// Execute 手动触发一次任务执行，可传入覆盖参数。
	// 返回本次执行的唯一标识符。
	Execute(ctx context.Context, taskID string, params map[string]any) (executionID string, err error)

	// Cancel 取消正在运行或等待中的执行。
	Cancel(ctx context.Context, executionID string) error

	// Status 查询某次执行的当前状态与结果。
	Status(ctx context.Context, executionID string) (Execution, error)

	// List 列出所有已注册的任务。
	List(ctx context.Context) ([]Task, error)

	// Close 释放调度器占用的连接资源，调用后不可再使用。
	Close() error
}
