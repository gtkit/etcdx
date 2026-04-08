package etcdx

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// StatusResult 表示单个 etcd 节点的状态信息。
type StatusResult struct {
	// Endpoint 是被查询的 etcd 节点地址。
	Endpoint string
	// Version 是 etcd 服务器版本。
	Version string
	// Leader 是当前集群 Leader 节点的成员 ID。
	Leader uint64
	// Revision 是当前键空间的全局修订版本号。
	Revision int64
	// RaftIndex 是当前 Raft 日志索引。
	RaftIndex uint64
	// RaftTerm 是当前 Raft 任期。
	RaftTerm uint64
	// DBSize 是 etcd 数据库的总大小（字节）。
	DBSize int64
	// DBSizeInUse 是 etcd 数据库实际使用的大小（字节）。
	DBSizeInUse int64
	// IsLearner 表示该节点是否为 Learner 角色。
	IsLearner bool
	// MemberID 是该节点的成员 ID。
	MemberID uint64
}

// EndpointHealth 表示单个 etcd 端点的健康检查结果。
type EndpointHealth struct {
	// Endpoint 是被检查的 etcd 节点地址。
	Endpoint string
	// Healthy 表示该端点是否健康。
	Healthy bool
	// Status 是该端点的详细状态信息，当检查失败时为 nil。
	Status *StatusResult
	// Error 是健康检查过程中的错误信息，健康时为 nil。
	Error error
}

// HealthResult 表示整个 etcd 集群的健康检查结果。
type HealthResult struct {
	// Healthy 表示所有端点是否都健康，任一端点不健康则为 false。
	Healthy bool
	// Endpoints 包含每个端点的健康检查详情。
	Endpoints []EndpointHealth
}

// Status 查询指定 etcd 端点的状态信息。
func (c *Client) Status(ctx context.Context, endpoint string) (*StatusResult, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	reqCtx, cancel, err := c.withHealthTimeout(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	start := time.Now()
	resp, err := c.raw.Status(reqCtx, endpoint)
	c.observeOp("status", start, err)
	if err != nil {
		return nil, fmt.Errorf("etcdx: status %q: %w", endpoint, err)
	}
	return &StatusResult{
		Endpoint:    endpoint,
		Version:     resp.Version,
		Leader:      resp.Leader,
		Revision:    resp.Header.Revision,
		RaftIndex:   resp.RaftIndex,
		RaftTerm:    resp.RaftTerm,
		DBSize:      resp.DbSize,
		DBSizeInUse: resp.DbSizeInUse,
		IsLearner:   resp.IsLearner,
		MemberID:    resp.Header.MemberId,
	}, nil
}

// Health 并发检查所有配置的 etcd 端点的健康状态，返回汇总结果。
func (c *Client) Health(ctx context.Context) (*HealthResult, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}

	endpoints := c.cfg.Endpoints
	results := make([]EndpointHealth, len(endpoints))

	var wg sync.WaitGroup
	wg.Add(len(endpoints))
	for i, endpoint := range endpoints {
		go func(idx int, ep string) {
			defer wg.Done()
			status, err := c.Status(ctx, ep)
			results[idx] = EndpointHealth{
				Endpoint: ep,
				Healthy:  err == nil,
				Status:   status,
				Error:    err,
			}
		}(i, endpoint)
	}
	wg.Wait()

	result := &HealthResult{
		Healthy:   true,
		Endpoints: results,
	}
	for _, ep := range results {
		if !ep.Healthy {
			result.Healthy = false
			break
		}
	}
	return result, nil
}

func (c *Client) withHealthTimeout(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok || c.cfg.Health.Timeout <= 0 {
		return ctx, noopCancel, nil
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.cfg.Health.Timeout)
	return reqCtx, cancel, nil
}
