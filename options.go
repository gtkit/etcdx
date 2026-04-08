package etcdx

import "time"

// Option 是创建 Client 时的可选配置函数。
type Option func(*newOptions)

type newOptions struct {
	logger  Logger
	metrics Metrics
}

// Metrics 是用于收集操作指标的回调接口。
// 实现方可桥接到 Prometheus、OpenTelemetry 或任何其他指标系统。
// 所有方法必须支持并发安全调用。
type Metrics interface {
	// ObserveOpDuration 在每次 KV/Lease/Txn/Maintenance 操作完成后调用。
	// op 为操作名称（如 "put"、"get"、"delete"、"grant_lease"、"txn"、"compact"、
	// "defragment"、"status"），成功时 err 为 nil。
	ObserveOpDuration(op string, duration time.Duration, err error)
}

type nopMetrics struct{}

func (nopMetrics) ObserveOpDuration(string, time.Duration, error) {}

// WithLogger 设置客户端使用的日志记录器。
func WithLogger(logger Logger) Option {
	return func(opts *newOptions) {
		opts.logger = logger
	}
}

// WithMetrics 设置客户端的指标收集器。设置后，客户端会将操作耗时和错误
// 上报到提供的 Metrics 实现。
func WithMetrics(m Metrics) Option {
	return func(opts *newOptions) {
		opts.metrics = m
	}
}
