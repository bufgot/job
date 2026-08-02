// Package job 提供统一的 JobScheduler 任务调度抽象接口。
package job

import (
	"fmt"
	"os"
	"strings"
)

// Config 为任务调度器的配置结构。
// 支持从环境变量或直接赋值填充，URL 字段为必填项。
type Config struct {
	// Type 指定调度后端类型，可选值：temporal、powerjob。
	// 大小写不敏感，空值将尝试从环境变量 JOB_SCHEDULER_TYPE 读取。
	Type string

	// URL 为调度后端的服务地址。
	// 空值将尝试从环境变量 JOB_SCHEDULER_URL 读取。
	URL string

	// Namespace 为调度后端的命名空间（Temporal namespace 或 PowerJob appName）。
	// 空值将尝试从环境变量 JOB_SCHEDULER_NAMESPACE 读取。
	Namespace string

	// AuthToken 为认证令牌（Temporal 可忽略，PowerJob 使用）。
	// 空值将尝试从环境变量 JOB_SCHEDULER_AUTH_TOKEN 读取。
	AuthToken string
}

// envNames 定义了各字段对应的环境变量名。
var envNames = [][2]string{
	{"JOB_SCHEDULER_TYPE", "Type"},
	{"JOB_SCHEDULER_URL", "URL"},
	{"JOB_SCHEDULER_NAMESPACE", "Namespace"},
	{"JOB_SCHEDULER_AUTH_TOKEN", "AuthToken"},
}

// Resolve 使用环境变量填充 Config 中的空字段。
// 返回值始终非 nil，若必填字段仍为空则返回错误。
func (c *Config) Resolve() error {
	for _, e := range envNames {
		if v, ok := os.LookupEnv(e[0]); ok && v != "" {
			switch e[1] {
			case "Type":
				if c.Type == "" {
					c.Type = v
				}
			case "URL":
				if c.URL == "" {
					c.URL = v
				}
			case "Namespace":
				if c.Namespace == "" {
					c.Namespace = v
				}
			case "AuthToken":
				if c.AuthToken == "" {
					c.AuthToken = v
				}
			}
		}
	}

	// 规范化 Type 为小写
	c.Type = strings.ToLower(c.Type)

	return c.Validate()
}

// Validate 校验 Config 的必填字段。
func (c *Config) Validate() error {
	var missing []string

	if c.Type == "" {
		missing = append(missing, "Type")
	}
	if c.URL == "" {
		missing = append(missing, "URL")
	}

	if len(missing) > 0 {
		return fmt.Errorf("job: missing required config fields: %s", strings.Join(missing, ", "))
	}

	return nil
}

// NewConfigFromEnv 从环境变量创建并解析 Config。
// 等价于 (&Config{}).Resolve()。
func NewConfigFromEnv() (*Config, error) {
	cfg := &Config{}
	if err := cfg.Resolve(); err != nil {
		return nil, err
	}
	return cfg, nil
}
