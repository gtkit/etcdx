package etcdx

import (
	"context"
	"fmt"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

type Lease struct {
	Response *clientv3.LeaseGrantResponse
	ID       clientv3.LeaseID
	TTL      int64
}

type KeepAliveResponse struct {
	Response *clientv3.LeaseKeepAliveResponse
	ID       clientv3.LeaseID
	TTL      int64
}

type KeepAliveStream interface {
	C() <-chan KeepAliveResponse
	Err() error
	Stop() error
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

	resp, err := c.raw.Grant(reqCtx, ttl)
	if err != nil {
		return nil, fmt.Errorf("etcdx: grant lease: %w", err)
	}
	return &Lease{
		Response: resp,
		ID:       resp.ID,
		TTL:      resp.TTL,
	}, nil
}

func (c *Client) RevokeLease(ctx context.Context, leaseID clientv3.LeaseID) error {
	if err := c.ensureOpen(); err != nil {
		return err
	}
	reqCtx, cancel, err := c.withRequestTimeout(ctx)
	if err != nil {
		return err
	}
	defer cancel()

	if _, err := c.raw.Revoke(reqCtx, leaseID); err != nil {
		return fmt.Errorf("etcdx: revoke lease %d: %w", leaseID, err)
	}
	return nil
}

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
	userDone := doneChan(ctx)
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
					if !stream.isStopRequested() && c.ctx.Err() == nil {
						c.logWarn("etcdx keepalive stream closed", zap.Int64("lease_id", int64(leaseID)))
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
