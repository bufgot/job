# bufgot/job

统一任务调度门面，为 bufgot 生态提供 Temporal / PowerJob 双后端抽象。通过接口 + 适配器模式，调用方只需依赖 `JobScheduler` 接口，无需关心具体远程调度实现。

## 后端支持

| 后端 | 协议 | 适配器路径 |
|------|------|-----------|
| Temporal | gRPC（官方 SDK） | `github.com/bufgot/job/temporal` |
| PowerJob | HTTP OpenAPI | `github.com/bufgot/job/powerjob` |

## 快速开始

```go
import (
    "github.com/bufgot/job"
    _ "github.com/bufgot/job/temporal"  // 自动注册适配器
)

func main() {
    cfg := job.Config{
        Type:      "temporal",
        URL:       "localhost:7233",
        Namespace: "default",
    }

    scheduler, err := job.New(cfg)
    // ...
}
```

Config 字段为空时自动从环境变量回填：`JOB_SCHEDULER_TYPE` / `JOB_SCHEDULER_URL` / `JOB_SCHEDULER_NAMESPACE` / `JOB_SCHEDULER_AUTH_TOKEN`。

## 接口

```go
type JobScheduler interface {
    Register(ctx context.Context, task Task) error
    Execute(ctx context.Context, taskID string, params map[string]any) (executionID string, err error)
    Cancel(ctx context.Context, executionID string) error
    Status(ctx context.Context, executionID string) (Execution, error)
    List(ctx context.Context) ([]Task, error)
    Close() error
}
```

## 测试

```bash
# 单元测试
go test ./...

# Temporal 集成测试（需本地运行 Temporal DevServer）
go test -tags=devserver,integration -v -timeout 300s ./temporal/
```

## 自定义适配器

实现 `JobScheduler` 接口后通过 `job.Register(name, factory)` 注册即可，与内置适配器用法一致。
*（内容由AI生成，仅供参考）*
