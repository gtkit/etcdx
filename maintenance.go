package etcdx

import (
	"context"
	"fmt"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type CompactOption func(*compactOptions)

type compactOptions struct {
	physical bool
}

func WithCompactPhysical() CompactOption {
	return func(opts *compactOptions) {
		opts.physical = true
	}
}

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

	if _, err := c.raw.Compact(reqCtx, rev, clientOpts...); err != nil {
		return fmt.Errorf("etcdx: compact revision %d: %w", rev, err)
	}
	return nil
}

func (c *Client) Defragment(ctx context.Context, endpoint string) error {
	if err := c.ensureOpen(); err != nil {
		return err
	}
	reqCtx, cancel, err := c.withRequestTimeout(ctx)
	if err != nil {
		return err
	}
	defer cancel()

	if _, err := c.raw.Defragment(reqCtx, endpoint); err != nil {
		return fmt.Errorf("etcdx: defragment %q: %w", endpoint, err)
	}
	return nil
}
