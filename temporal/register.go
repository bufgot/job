// Package temporal 提供基于 Temporal 的 JobScheduler 适配器实现。
package temporal

import "github.com/bufgot/job"

func init() {
	job.Register("temporal", func(cfg job.Config) (job.JobScheduler, error) {
		return NewTemporal(cfg)
	})
}
