package etcdx

import (
	"context"
	"fmt"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// Lease 表示 etcd 租约的授予结果，包含租约 ID、TTL 及原始响应。
type Lease struct {
	Response *clientv3.LeaseGrantResponse
	ID       clientv3.LeaseID
	TTL      int64
}

// KeepAliveResponse 表示租约续期的响应，包含租约 ID、剩余 TTL 及原始响应。
type KeepAliveResponse struct {
	Response *clientv3.LeaseKeepAliveResponse
	ID       clientv3.LeaseID
	TTL      int64
}

// KeepAliveStream 是租约续期流的接口，提供续期响应通道、错误查询、停止和完成信号等方法。
type KeepAliveStream interface {
	// C 返回接收续期响应的只读通道。
	C() <-chan KeepAliveResponse
	// Err 返回续期流中发生的错误。
	Err() error
	// Stop 停止续期流并释放相关资源。
	Stop() error
	// Done 返回一个通道，当续期流结束时该通道会被关闭。
	Done() <-chan struct{}
}

type keepAliveStream struct {
	out             chan KeepAliveResponse
	done            chan struct{}
	cancel          context.CancelFunc
	stopWaitTimeout time.Duration
	stopOnce        sync.Once
	stopRequested   bool
	mu              sync.RWMutex
	err             error
}

// GrantLease 向 etcd 申请一个指定 TTL（秒）的租约，返回包含租约 ID 的 Lease 对象。
func (c *Client) GrantLease(ctx context.Context, ttl int64) (*Lease, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	if ttl < c.cfg.Lease.MinimumTTL {
		return nil, fmt.Errorf("%w: ttl %d below minimum %d", ErrInvalidLeaseTTL, ttl, c.cfg.Lease.MinimumTTL)
	}

	reqCtx, cancel, err := c.withRequestTimeout(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	start := time.Now()
	resp, err := c.raw.Grant(reqCtx, ttl)
	c.observeOp("grant_lease", start, err)
	if err != nil {
		return nil, fmt.Errorf("etcdx: grant lease: %w", err)
	}
	return &Lease{
		Response: resp,
		ID:       resp.ID,
		TTL:      resp.TTL,
	}, nil
}

// RevokeLease 撤销指定的租约，关联该租约的所有键将被同时删除。
func (c *Client) RevokeLease(ctx context.Context, leaseID clientv3.LeaseID) error {
	if err := c.ensureOpen(); err != nil {
		return err
	}
	reqCtx, cancel, err := c.withRequestTimeout(ctx)
	if err != nil {
		return err
	}
	defer cancel()

	start := time.Now()
	_, err = c.raw.Revoke(reqCtx, leaseID)
	c.observeOp("revoke_lease", start, err)
	if err != nil {
		return fmt.Errorf("etcdx: revoke lease %d: %w", leaseID, err)
	}
	return nil
}

// KeepAlive 为指定租约启动自动续期，返回一个 KeepAliveStream 用于接收续期响应。
func (c *Client) KeepAlive(ctx context.Context, leaseID clientv3.LeaseID, _ ...KeepAliveOption) (KeepAliveStream, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	if leaseID == 0 {
		return nil, fmt.Errorf("%w: lease id must not be zero", ErrInvalidLeaseTTL)
	}
	if err := c.beginAsyncOp(); err != nil {
		return nil, err
	}

	streamCtx, cancel := context.WithCancel(context.Background())
	userDone := DoneChan(ctx)
	upstream, err := c.raw.KeepAlive(streamCtx, leaseID)
	if err != nil {
		c.wg.Done()
		cancel()
		return nil, fmt.Errorf("etcdx: keepalive %d: %w", leaseID, err)
	}

	stream := &keepAliveStream{
		out:             make(chan KeepAliveResponse, 1),
		done:            make(chan struct{}),
		cancel:          cancel,
		stopWaitTimeout: c.cfg.Lease.KeepAliveTimeout,
	}

	go func() {
		defer c.wg.Done()
		defer close(stream.out)
		defer close(stream.done)
		defer cancel()

		for {
			select {
			case <-c.ctx.Done():
				stream.setErr(ErrClosed)
				return
			case <-userDone:
				return
			case resp, ok := <-upstream:
				if !ok {
					if !stream.isStopRequested() {
						if c.ctx.Err() != nil {
							stream.setErr(ErrClosed)
						} else {
							stream.setErr(ErrStopped)
							c.logWarn("etcdx keepalive stream closed unexpectedly", zap.Int64("lease_id", int64(leaseID)))
						}
					}
					return
				}
				if resp == nil {
					continue
				}
				event := KeepAliveResponse{
					Response: resp,
					ID:       resp.ID,
					TTL:      resp.TTL,
				}
				select {
				case stream.out <- event:
				case <-c.ctx.Done():
					stream.setErr(ErrClosed)
					return
				case <-userDone:
					return
				case <-streamCtx.Done():
					if !stream.isStopRequested() {
						stream.setErr(ErrStopped)
						if c.ctx.Err() == nil {
							c.logWarn("etcdx keepalive stream stopped", zap.Int64("lease_id", int64(leaseID)))
						}
					}
					return
				}
			case <-streamCtx.Done():
				if !stream.isStopRequested() && c.ctx.Err() != nil {
					stream.setErr(ErrClosed)
				}
				return
			}
		}
	}()

	return stream, nil
}

// KeepAliveOption 是 KeepAlive 操作的可选配置函数类型。
type KeepAliveOption func(*keepAliveOptions)

type keepAliveOptions struct{}

func (s *keepAliveStream) C() <-chan KeepAliveResponse {
	return s.out
}

func (s *keepAliveStream) Err() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.err
}

func (s *keepAliveStream) Done() <-chan struct{} {
	return s.done
}

func (s *keepAliveStream) Stop() error {
	if s == nil {
		return nil
	}
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopRequested = true
		s.mu.Unlock()
		if s.cancel != nil {
			s.cancel()
		}
	})
	if s.stopWaitTimeout <= 0 {
		<-s.done
		return nil
	}

	select {
	case <-s.done:
		return nil
	case <-time.After(s.stopWaitTimeout):
		err := fmt.Errorf("etcdx: keepalive stop timed out: %w", context.DeadlineExceeded)
		s.setErr(err)
		return err
	}
}

func (s *keepAliveStream) setErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil {
		s.err = err
	}
}

func (s *keepAliveStream) isStopRequested() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stopRequested
}
