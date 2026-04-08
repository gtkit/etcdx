package etcdx

import (
	"context"
	"fmt"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// CompactOption 是压缩操作的可选配置函数。
type CompactOption func(*compactOptions)

type compactOptions struct {
	physical bool
}

// WithCompactPhysical 设置压缩操作同时触发物理空间回收。
func WithCompactPhysical() CompactOption {
	return func(opts *compactOptions) {
		opts.physical = true
	}
}

// Compact 压缩 etcd 键空间历史到指定版本，删除该版本之前的所有历史记录。
func (c *Client) Compact(ctx context.Context, rev int64, opts ...CompactOption) error {
	if err := c.ensureOpen(); err != nil {
		return err
	}
	reqCtx, cancel, err := c.withRequestTimeout(ctx)
	if err != nil {
		return err
	}
	defer cancel()

	var compactOpts compactOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&compactOpts)
		}
	}

	clientOpts := make([]clientv3.CompactOption, 0, 1)
	if compactOpts.physical {
		clientOpts = append(clientOpts, clientv3.WithCompactPhysical())
	}

	start := time.Now()
	_, err = c.raw.Compact(reqCtx, rev, clientOpts...)
	c.observeOp("compact", start, err)
	if err != nil {
		return fmt.Errorf("etcdx: compact revision %d: %w", rev, err)
	}
	return nil
}

// Defragment 对指定 etcd 端点执行碎片整理，回收存储空间。
func (c *Client) Defragment(ctx context.Context, endpoint string) error {
	if err := c.ensureOpen(); err != nil {
		return err
	}
	reqCtx, cancel, err := c.withDefragmentTimeout(ctx)
	if err != nil {
		return err
	}
	defer cancel()

	start := time.Now()
	_, err = c.raw.Defragment(reqCtx, endpoint)
	c.observeOp("defragment", start, err)
	if err != nil {
		return fmt.Errorf("etcdx: defragment %q: %w", endpoint, err)
	}
	return nil
}

func (c *Client) withDefragmentTimeout(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok || c.cfg.Maintenance.DefragmentTimeout <= 0 {
		return ctx, noopCancel, nil
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.cfg.Maintenance.DefragmentTimeout)
	return reqCtx, cancel, nil
}
