package etcdx

import (
	"context"
	"fmt"
	"sync"

	mvccpb "go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

type WatchEventType string

const (
	WatchEventTypePut    WatchEventType = "put"
	WatchEventTypeDelete WatchEventType = "delete"
)

type WatchEvent struct {
	Type           WatchEventType
	KV             KeyValue
	PrevKV         *KeyValue
	Revision       int64
	Created        bool
	ProgressNotify bool
	Canceled       bool
}

type WatchStream interface {
	C() <-chan WatchEvent
	Err() error
	Stop() error
	Done() <-chan struct{}
}

type watchOptions struct {
	prefix            bool
	startRevision     int64
	prevKV            bool
	createdNotify     bool
	progressNotify    bool
	progressNotifySet bool
	filterPut         bool
	filterDelete      bool
	fragment          bool
	rangeEnd          string
	bufferSize        int
}

type WatchOption func(*watchOptions)

type watchStream struct {
	out           chan WatchEvent
	done          chan struct{}
	cancel        context.CancelFunc
	stopOnce      sync.Once
	stopRequested bool
	mu            sync.RWMutex
	err           error
}

func WithWatchPrefix() WatchOption {
	return func(opts *watchOptions) {
		opts.prefix = true
	}
}

func WithWatchStartRevision(rev int64) WatchOption {
	return func(opts *watchOptions) {
		opts.startRevision = rev
	}
}

func WithWatchPrevKV() WatchOption {
	return func(opts *watchOptions) {
		opts.prevKV = true
	}
}

func WithWatchCreatedNotify() WatchOption {
	return func(opts *watchOptions) {
		opts.createdNotify = true
	}
}

func WithWatchProgressNotify(enabled bool) WatchOption {
	return func(opts *watchOptions) {
		opts.progressNotify = enabled
		opts.progressNotifySet = true
	}
}

func WithWatchFilterPut() WatchOption {
	return func(opts *watchOptions) {
		opts.filterPut = true
	}
}

func WithWatchFilterDelete() WatchOption {
	return func(opts *watchOptions) {
		opts.filterDelete = true
	}
}

func WithWatchFragment() WatchOption {
	return func(opts *watchOptions) {
		opts.fragment = true
	}
}

func WithWatchRangeEnd(end string) WatchOption {
	return func(opts *watchOptions) {
		opts.rangeEnd = end
	}
}

func WithWatchBuffer(size int) WatchOption {
	return func(opts *watchOptions) {
		opts.bufferSize = size
	}
}

func (c *Client) Watch(ctx context.Context, key string, opts ...WatchOption) (WatchStream, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	appliedKey, err := c.applyKey(key)
	if err != nil {
		return nil, err
	}

	parsed, clientOpts, err := c.buildWatchOptions(key, appliedKey, opts...)
	if err != nil {
		return nil, err
	}
	if err := c.beginAsyncOp(); err != nil {
		return nil, err
	}

	streamCtx, cancel := context.WithCancel(context.Background())
	userDone := doneChan(ctx)
	upstream := c.raw.Watch(streamCtx, appliedKey, clientOpts...)

	stream := &watchStream{
		out:    make(chan WatchEvent, parsed.bufferSize),
		done:   make(chan struct{}),
		cancel: cancel,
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
					return
				}
				if err := resp.Err(); err != nil {
					if !stream.isStopRequested() {
						if c.ctx.Err() != nil {
							stream.setErr(ErrClosed)
						} else {
							stream.setErr(err)
							c.logWarn("etcdx watch terminated", zap.String("key", key), zap.Error(err))
						}
					}
					return
				}
				if resp.Created {
					if !stream.send(c, userDone, streamCtx.Done(), WatchEvent{
						Created:  true,
						Revision: resp.Header.Revision,
					}) {
						return
					}
				}
				if resp.IsProgressNotify() {
					if !stream.send(c, userDone, streamCtx.Done(), WatchEvent{
						ProgressNotify: true,
						Revision:       resp.Header.Revision,
					}) {
						return
					}
				}
				for _, event := range resp.Events {
					if !stream.send(c, userDone, streamCtx.Done(), c.watchEventFromResponse(resp, event)) {
						return
					}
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

func (c *Client) WatchPrefix(ctx context.Context, prefix string, opts ...WatchOption) (WatchStream, error) {
	opts = append(opts, WithWatchPrefix())
	return c.Watch(ctx, prefix, opts...)
}

func (c *Client) buildWatchOptions(key, appliedKey string, opts ...WatchOption) (watchOptions, []clientv3.OpOption, error) {
	out := watchOptions{
		bufferSize: c.cfg.Watch.BufferSize,
	}
	if c.cfg.Watch.ProgressNotify {
		out.progressNotify = true
		out.progressNotifySet = true
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	if out.bufferSize <= 0 {
		out.bufferSize = c.cfg.Watch.BufferSize
		if out.bufferSize <= 0 {
			out.bufferSize = defaultWatchBufferSize
		}
	}
	if out.prefix && out.rangeEnd != "" {
		return watchOptions{}, nil, fmt.Errorf("%w: watch options prefix and range end are mutually exclusive", ErrInvalidConfig)
	}
	if key == "" || appliedKey == "" {
		return watchOptions{}, nil, fmt.Errorf("%w: key must not be empty", ErrEmptyKey)
	}

	clientOpts := make([]clientv3.OpOption, 0, 8)
	if out.prefix {
		clientOpts = append(clientOpts, clientv3.WithPrefix())
	}
	if out.startRevision > 0 {
		clientOpts = append(clientOpts, clientv3.WithRev(out.startRevision))
	}
	if out.prevKV {
		clientOpts = append(clientOpts, clientv3.WithPrevKV())
	}
	if out.createdNotify {
		clientOpts = append(clientOpts, clientv3.WithCreatedNotify())
	}
	if out.progressNotifySet && out.progressNotify {
		clientOpts = append(clientOpts, clientv3.WithProgressNotify())
	}
	if out.filterPut {
		clientOpts = append(clientOpts, clientv3.WithFilterPut())
	}
	if out.filterDelete {
		clientOpts = append(clientOpts, clientv3.WithFilterDelete())
	}
	if out.fragment {
		clientOpts = append(clientOpts, clientv3.WithFragment())
	}
	if out.rangeEnd != "" {
		end, err := c.applyKey(out.rangeEnd)
		if err != nil {
			return watchOptions{}, nil, err
		}
		clientOpts = append(clientOpts, clientv3.WithRange(end))
	}
	return out, clientOpts, nil
}

func (c *Client) watchEventFromResponse(resp clientv3.WatchResponse, event *clientv3.Event) WatchEvent {
	out := WatchEvent{
		Revision: resp.Header.Revision,
		Canceled: resp.Canceled,
	}
	if event == nil {
		return out
	}
	switch event.Type {
	case mvccpb.PUT:
		out.Type = WatchEventTypePut
	case mvccpb.DELETE:
		out.Type = WatchEventTypeDelete
	}
	out.KV = c.fromMVCC(event.Kv)
	if event.PrevKv != nil {
		prev := c.fromMVCC(event.PrevKv)
		out.PrevKV = &prev
	}
	return out
}

func doneChan(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	return ctx.Done()
}

func (s *watchStream) C() <-chan WatchEvent {
	return s.out
}

func (s *watchStream) Err() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.err
}

func (s *watchStream) Done() <-chan struct{} {
	return s.done
}

func (s *watchStream) Stop() error {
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
	<-s.done
	return nil
}

func (s *watchStream) send(c *Client, userDone <-chan struct{}, streamDone <-chan struct{}, event WatchEvent) bool {
	select {
	case s.out <- event:
		return true
	case <-c.ctx.Done():
		s.setErr(ErrClosed)
		return false
	case <-userDone:
		return false
	case <-streamDone:
		if !s.isStopRequested() && c.ctx.Err() != nil {
			s.setErr(ErrClosed)
		}
		return false
	}
}

func (s *watchStream) setErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil {
		s.err = err
	}
}

func (s *watchStream) isStopRequested() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stopRequested
}
