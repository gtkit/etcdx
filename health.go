package etcdx

import (
	"context"
	"fmt"
)

type StatusResult struct {
	Endpoint    string
	Version     string
	Leader      uint64
	Revision    int64
	RaftIndex   uint64
	RaftTerm    uint64
	DBSize      int64
	DBSizeInUse int64
	IsLearner   bool
	MemberID    uint64
}

type EndpointHealth struct {
	Endpoint string
	Healthy  bool
	Status   *StatusResult
	Error    error
}

type HealthResult struct {
	Healthy   bool
	Endpoints []EndpointHealth
}

func (c *Client) Status(ctx context.Context, endpoint string) (*StatusResult, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	reqCtx, cancel, err := c.withHealthTimeout(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	resp, err := c.raw.Status(reqCtx, endpoint)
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

func (c *Client) Health(ctx context.Context) (*HealthResult, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}

	result := &HealthResult{
		Healthy:   true,
		Endpoints: make([]EndpointHealth, 0, len(c.cfg.Endpoints)),
	}
	for _, endpoint := range c.cfg.Endpoints {
		status, err := c.Status(ctx, endpoint)
		health := EndpointHealth{
			Endpoint: endpoint,
			Healthy:  err == nil,
			Status:   status,
			Error:    err,
		}
		if err != nil {
			result.Healthy = false
		}
		result.Endpoints = append(result.Endpoints, health)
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
