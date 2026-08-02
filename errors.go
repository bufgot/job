// Package job 提供统一的 JobScheduler 任务调度抽象接口。
package job

import "fmt"

// ConfigError 表示配置参数不符合预期的错误。
type ConfigError struct {
	Field    string
	Value    string
	Expected string
}

// Error 实现 error 接口。
func (e *ConfigError) Error() string {
	if e.Expected != "" {
		return fmt.Sprintf("job: invalid config %s: got %q, expected %q", e.Field, e.Value, e.Expected)
	}
	return fmt.Sprintf("job: invalid config %s: %q", e.Field, e.Value)
}

// NotImplementedError 表示适配器方法尚未实现的错误。
type NotImplementedError struct {
	Method  string
	Backend string
}

// Error 实现 error 接口。
func (e *NotImplementedError) Error() string {
	return fmt.Sprintf("job: %s.%s is not yet implemented", e.Backend, e.Method)
}
