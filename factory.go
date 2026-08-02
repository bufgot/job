// Package job 提供统一的 JobScheduler 任务调度抽象接口。
package job

import (
	"fmt"
	"sync"
)

// AdapterFactory 是适配器构造函数类型。
// 每个后端包通过 Register 注册自身的工厂函数。
type AdapterFactory func(cfg Config) (JobScheduler, error)

var (
	mu       sync.RWMutex
	adapters = make(map[string]AdapterFactory)
)

// Register 注册一个调度后端适配器的工厂函数。
// name 为后端名称（小写，如 "temporal"、"powerjob"），
// factory 为对应的构造函数。
// 重复注册同名后端会触发 panic。
func Register(name string, factory AdapterFactory) {
	mu.Lock()
	defer mu.Unlock()

	if _, exists := adapters[name]; exists {
		panic(fmt.Sprintf("job: adapter %q already registered", name))
	}
	adapters[name] = factory
}

// New 根据 Config 创建对应的 JobScheduler 实例。
// 从已注册的适配器中查找 cfg.Type 对应的工厂函数并调用。
//
// 内置适配器（temporal、powerjob）通过子包的 init() 自动注册，
// 使用时需空白导入对应包：
//
//	import _ "github.com/bufgot/job/temporal"
//	import _ "github.com/bufgot/job/powerjob"
//
// 也可通过 Register 注册自定义适配器。
func New(cfg Config) (JobScheduler, error) {
	if err := cfg.Resolve(); err != nil {
		return nil, err
	}

	mu.RLock()
	factory, ok := adapters[cfg.Type]
	mu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("job: unknown scheduler type %q; did you import the adapter package?", cfg.Type)
	}

	return factory(cfg)
}
