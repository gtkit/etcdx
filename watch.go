package etcdx

import (
	"context"
	"errors"
	"fmt"
	"sync"

	mvccpb "go.etcd.io/etcd/api/v3/mvccpb"
	rpctypes "go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// WatchEventType 表示监听事件的类型。
type WatchEventType string

const (
	// WatchEventTypePut 表示键被创建或更新的事件类型。
	WatchEventTypePut WatchEventType = "put"
	// WatchEventTypeDelete 表示键被删除的事件类型。
	WatchEventTypeDelete WatchEventType = "delete"
)

// WatchEvent 表示一个监听事件，包含事件类型、键值对、修订版本号等信息。
type WatchEvent struct {
	Type           WatchEventType
	KV             KeyValue
	PrevKV         *KeyValue
	Revision       int64
	Created        bool
	ProgressNotify bool
	Canceled       bool
}

// WatchStream 是监听流的接口，提供事件通道、错误查询、停止和完成信号等方法。
type WatchStream interface {
	// C 返回接收监听事件的只读通道。
	C() <-chan WatchEvent
	// Err 返回监听流中发生的错误。
	Err() error
	// Stop 停止监听流并释放相关资源。
	Stop() error
	// Done 返回一个通道，当监听流结束时该通道会被关闭。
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
	autoReconnect     bool
	maxReconnects     int
}

// WatchOption 是 Watch 操作的可选配置函数类型。
type WatchOption func(*watchOptions)

type watchStream struct {
	out           chan WatchEvent
	done          chan struct{}
	cancel        context.CancelFunc
	stopOnce      sync.Once
	stopRequested bool
	mu            sync.RWMutex
	err           error
	lastRevision  int64
}

// WithWatchPrefix 启用前缀监听，监听所有以指定键为前缀的键变更事件。
func WithWatchPrefix() WatchOption {
	return func(opts *watchOptions) {
		opts.prefix = true
	}
}

// WithWatchStartRevision 设置监听的起始修订版本号，从该版本开始接收事件。
func WithWatchStartRevision(rev int64) WatchOption {
	return func(opts *watchOptions) {
		opts.startRevision = rev
	}
}

// WithWatchPrevKV 启用在监听事件中返回变更前的键值对。
func WithWatchPrevKV() WatchOption {
	return func(opts *watchOptions) {
		opts.prevKV = true
	}
}

// WithWatchCreatedNotify 启用监听流创建成功的通知事件。
func WithWatchCreatedNotify() WatchOption {
	return func(opts *watchOptions) {
		opts.createdNotify = true
	}
}

// WithWatchProgressNotify 设置是否启用进度通知，启用后会定期收到当前修订版本号的通知。
func WithWatchProgressNotify(enabled bool) WatchOption {
	return func(opts *watchOptions) {
		opts.progressNotify = enabled
		opts.progressNotifySet = true
	}
}

// WithWatchFilterPut 过滤掉 Put 类型的事件，仅接收 Delete 事件。
func WithWatchFilterPut() WatchOption {
	return func(opts *watchOptions) {
		opts.filterPut = true
	}
}

// WithWatchFilterDelete 过滤掉 Delete 类型的事件，仅接收 Put 事件。
func WithWatchFilterDelete() WatchOption {
	return func(opts *watchOptions) {
		opts.filterDelete = true
	}
}

// WithWatchFragment 启用事件分片，允许将大型事件拆分为多个较小的片段传输。
func WithWatchFragment() WatchOption {
	return func(opts *watchOptions) {
		opts.fragment = true
	}
}

// WithWatchRangeEnd 设置监听的范围结束键，与起始键一起定义监听范围。
func WithWatchRangeEnd(end string) WatchOption {
	return func(opts *watchOptions) {
		opts.rangeEnd = end
	}
}

// WithWatchBuffer 设置监听事件通道的缓冲区大小。
func WithWatchBuffer(size int) WatchOption {
	return func(opts *watchOptions) {
		opts.bufferSize = size
	}
}

// WithWatchAutoReconnect 启用自动重连功能，当监听流因压缩错误而中断时自动恢复。
// maxReconnects 控制最大连续重连次数，0 表示无限制。
func WithWatchAutoReconnect(maxReconnects int) WatchOption {
	return func(opts *watchOptions) {
		opts.autoReconnect = true
		opts.maxReconnects = maxReconnects
	}
}

// Watch 监听指定键的变更事件，返回一个 WatchStream 用于接收事件通知。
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
	userDone := DoneChan(ctx)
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

		reconnects := 0
		currentUpstream := upstream

		for {
			select {
			case <-c.ctx.Done():
				stream.setErr(ErrClosed)
				return
			case <-userDone:
				return
			case resp, ok := <-currentUpstream:
				if !ok {
					return
				}
				if err := resp.Err(); err != nil {
					if !stream.isStopRequested() {
						if c.ctx.Err() != nil {
							stream.setErr(ErrClosed)
							return
						}
						if parsed.autoReconnect && isCompactedError(err) {
							if parsed.maxReconnects > 0 && reconnects >= parsed.maxReconnects {
								stream.setErr(fmt.Errorf("etcdx: watch reconnect limit reached (%d): %w", parsed.maxReconnects, err))
								c.logWarn("etcdx watch reconnect limit reached", zap.String("key", key), zap.Int("reconnects", reconnects))
								return
							}
							reconnects++
							lastRev := stream.getLastRevision()
							reconnOpts := rebuildWatchOptsFromRevision(clientOpts, lastRev+1)
							currentUpstream = c.raw.Watch(streamCtx, appliedKey, reconnOpts...)
							c.logWarn("etcdx watch auto-reconnecting after compaction",
								zap.String("key", key),
								zap.Int64("from_revision", lastRev+1),
								zap.Int("reconnect_count", reconnects))
							continue
						}
						stream.setErr(err)
						c.logWarn("etcdx watch terminated", zap.String("key", key), zap.Error(err))
					}
					return
				}
				reconnects = 0
				if resp.Header.Revision > 0 {
					stream.setLastRevision(resp.Header.Revision)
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

func isCompactedError(err error) bool {
	return errors.Is(err, rpctypes.ErrCompacted)
}

func rebuildWatchOptsFromRevision(original []clientv3.OpOption, rev int64) []clientv3.OpOption {
	out := make([]clientv3.OpOption, 0, len(original)+1)
	out = append(out, original...)
	out = append(out, clientv3.WithRev(rev))
	return out
}

// WatchPrefix 监听指定前缀下所有键的变更事件，是 Watch 配合 WithWatchPrefix 选项的便捷方法。
func (c *Client) WatchPrefix(ctx context.Context, prefix string, opts ...WatchOption) (WatchStream, error) {
	opts = append(opts, WithWatchPrefix())
	return c.Watch(ctx, prefix, opts...)
}

func (c *Client) buildWatchOptions(key, appliedKey string, opts ...WatchOption) (watchOptions, []clientv3.OpOption, error) {
	out := watchOptions{
		bufferSize: c.cfg.Watch.BufferSize,
	}
	if progressNotifyEnabled(c.cfg.Watch) {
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

func (s *watchStream) setLastRevision(rev int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rev > s.lastRevision {
		s.lastRevision = rev
	}
}

func (s *watchStream) getLastRevision() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastRevision
}
