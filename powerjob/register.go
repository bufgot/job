// Package powerjob 提供基于 PowerJob Server 的 JobScheduler 适配器实现。
package powerjob

import "github.com/bufgot/job"

func init() {
	job.Register("powerjob", func(cfg job.Config) (job.JobScheduler, error) {
		return NewPowerJob(cfg)
	})
}
