// Package election 提供基于 etcd 的分布式领导者选举功能，
// 支持竞选、观察领导者变更和主动放弃领导权等操作。
package election

import (
	"context"
	"fmt"
	"sync"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/gtkit/etcdx"
)

const defaultTTL = 10

// Elector 是分布式选举器，封装了 etcd 客户端和选举配置，
// 提供 Campaign 和 Observe 方法来参与或观察领导者选举。
type Elector struct {
	client *etcdx.Client
	opts   options
}

// Leadership 表示一次成功的领导者选举结果，
// 持有当选后的 key、value、租约 ID 以及底层 session 信息。
type Leadership struct {
	key        string
	value      string
	leaseID    clientv3.LeaseID
	election   *concurrency.Election
	session    *concurrency.Session
	done       <-chan struct{}
	resignOnce sync.Once
	resignErr  error
}

// Event 表示一次领导者变更事件，包含选举 key、领导者 key、值和修订版本号。
type Event struct {
	// Key 是选举使用的逻辑 key。
	Key string
	// LeaderKey 是当前领导者在 etcd 中的实际 key（已去除命名空间前缀）。
	LeaderKey string
	// Value 是当前领导者竞选时设置的值。
	Value string
	// Revision 是该事件对应的 etcd 修订版本号。
	Revision int64
}

// Observer 是领导者选举的观察者接口，用于接收领导者变更事件。
type Observer interface {
	// C 返回一个只读通道，用于接收领导者变更事件。
	C() <-chan Event
	// Err 返回观察过程中发生的错误（如果有）。
	Err() error
	// Stop 停止观察并释放相关资源，阻塞直到清理完成。
	Stop() error
	// Done 返回一个通道，当观察者停止时该通道会被关闭。
	Done() <-chan struct{}
}

type observer struct {
	out           chan Event
	done          chan struct{}
	cancel        context.CancelFunc
	session       *concurrency.Session
	stopOnce      sync.Once
	stopRequested bool
	mu            sync.RWMutex
	err           error
}

// Option 是 Elector 的配置选项函数类型。
type Option func(*options)

// CampaignOption 是 Campaign 方法的配置选项函数类型。
type CampaignOption func(*campaignOptions)

// ObserveOption 是 Observe 方法的配置选项函数类型。
type ObserveOption func(*observeOptions)

type options struct {
	defaultTTL int
}

type campaignOptions struct {
	ttl int
}

type observeOptions struct {
	ttl int
}

// New 创建一个新的 Elector 实例，使用给定的 etcd 客户端和可选配置。
func New(client *etcdx.Client, opts ...Option) *Elector {
	out := options{defaultTTL: defaultTTL}
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	if out.defaultTTL <= 0 {
		out.defaultTTL = defaultTTL
	}
	return &Elector{client: client, opts: out}
}

// WithDefaultTTL 设置 Elector 的默认租约 TTL（秒），用于 Campaign 和 Observe 的默认超时。
func WithDefaultTTL(ttl int) Option {
	return func(opts *options) {
		opts.defaultTTL = ttl
	}
}

// WithTTL 设置单次竞选的租约 TTL（秒），覆盖 Elector 的默认 TTL。
func WithTTL(ttl int) CampaignOption {
	return func(opts *campaignOptions) {
		opts.ttl = ttl
	}
}

// WithObserveTTL 设置观察者 session 的租约 TTL（秒），覆盖 Elector 的默认 TTL。
func WithObserveTTL(ttl int) ObserveOption {
	return func(opts *observeOptions) {
		opts.ttl = ttl
	}
}

// Campaign 参与指定 key 的领导者竞选，阻塞直到当选成功或上下文取消。
// 当选成功后返回 Leadership 实例，调用者可通过其 Done 通道感知领导权丢失。
func (e *Elector) Campaign(ctx context.Context, key, value string, opts ...CampaignOption) (*Leadership, error) {
	if e == nil || e.client == nil {
		return nil, etcdx.ErrClosed
	}
	if key == "" {
		return nil, fmt.Errorf("%w: election key must not be empty", etcdx.ErrEmptyKey)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	campaignOpts := campaignOptions{ttl: e.opts.defaultTTL}
	for _, opt := range opts {
		if opt != nil {
			opt(&campaignOpts)
		}
	}
	if campaignOpts.ttl <= 0 {
		return nil, fmt.Errorf("%w: election ttl must be positive", etcdx.ErrInvalidLeaseTTL)
	}

	session, err := concurrency.NewSession(
		e.client.Raw(),
		concurrency.WithTTL(campaignOpts.ttl),
	)
	if err != nil {
		return nil, fmt.Errorf("election: create session for %q: %w", key, err)
	}

	election := concurrency.NewElection(session, etcdx.NamespacedKey(e.client.Config().Namespace, key))
	if err := election.Campaign(ctx, value); err != nil {
		_ = session.Close()
		return nil, fmt.Errorf("election: campaign %q: %w", key, err)
	}

	return &Leadership{
		key:      key,
		value:    value,
		leaseID:  session.Lease(),
		election: election,
		session:  session,
		done:     session.Done(),
	}, nil
}

// Observe 开始观察指定 key 的领导者变更事件，返回一个 Observer 用于接收事件通知。
func (e *Elector) Observe(ctx context.Context, key string, opts ...ObserveOption) (Observer, error) {
	if e == nil || e.client == nil {
		return nil, etcdx.ErrClosed
	}
	if key == "" {
		return nil, fmt.Errorf("%w: election key must not be empty", etcdx.ErrEmptyKey)
	}

	observeOpts := observeOptions{ttl: e.opts.defaultTTL}
	for _, opt := range opts {
		if opt != nil {
			opt(&observeOpts)
		}
	}
	if observeOpts.ttl <= 0 {
		return nil, fmt.Errorf("%w: election ttl must be positive", etcdx.ErrInvalidLeaseTTL)
	}

	observeCtx, cancel := context.WithCancel(context.Background())
	userDone := etcdx.DoneChan(ctx)

	session, err := concurrency.NewSession(
		e.client.Raw(),
		concurrency.WithContext(observeCtx),
		concurrency.WithTTL(observeOpts.ttl),
	)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("election: create observer session for %q: %w", key, err)
	}

	election := concurrency.NewElection(session, etcdx.NamespacedKey(e.client.Config().Namespace, key))
	upstream := election.Observe(observeCtx)

	obs := &observer{
		out:     make(chan Event, 1),
		done:    make(chan struct{}),
		cancel:  cancel,
		session: session,
	}

	go func() {
		defer close(obs.out)
		defer close(obs.done)
		defer cancel()
		defer session.Close()

		for {
			select {
			case <-e.client.Raw().Ctx().Done():
				obs.setErr(etcdx.ErrClosed)
				return
			case <-userDone:
				return
			case resp, ok := <-upstream:
				if !ok {
					return
				}
				if len(resp.Kvs) == 0 {
					continue
				}
				kv := resp.Kvs[0]
				event := Event{
					Key:       key,
					LeaderKey: etcdx.StripNamespace(e.client.Config().Namespace, string(kv.Key)),
					Value:     string(kv.Value),
					Revision:  kv.ModRevision,
				}
				select {
				case obs.out <- event:
				case <-e.client.Raw().Ctx().Done():
					obs.setErr(etcdx.ErrClosed)
					return
				case <-userDone:
					return
				case <-observeCtx.Done():
					if !obs.isStopRequested() {
						obs.setErr(etcdx.ErrStopped)
					}
					return
				}
			case <-observeCtx.Done():
				if !obs.isStopRequested() && e.client.Raw().Ctx().Err() != nil {
					obs.setErr(etcdx.ErrClosed)
				}
				return
			}
		}
	}()

	return obs, nil
}

// Resign 主动放弃领导权并关闭底层 session。该方法是幂等的，多次调用安全。
func (l *Leadership) Resign(ctx context.Context) error {
	if l == nil {
		return nil
	}
	l.resignOnce.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}
		if l.election != nil {
			if err := l.election.Resign(ctx); err != nil {
				l.resignErr = fmt.Errorf("election: resign %q: %w", l.key, err)
			}
		}
		if l.session != nil {
			if err := l.session.Close(); err != nil && l.resignErr == nil {
				l.resignErr = fmt.Errorf("election: close session for %q: %w", l.key, err)
			}
		}
	})
	return l.resignErr
}

// Key 返回当前领导者竞选使用的逻辑 key。
func (l *Leadership) Key() string {
	if l == nil {
		return ""
	}
	return l.key
}

// Value 返回当前领导者竞选时设置的值。
func (l *Leadership) Value() string {
	if l == nil {
		return ""
	}
	return l.value
}

// LeaseID 返回当前领导者 session 的租约 ID。
func (l *Leadership) LeaseID() clientv3.LeaseID {
	if l == nil {
		return 0
	}
	return l.leaseID
}

// Done 返回一个通道，当领导权丢失（session 过期或被关闭）时该通道会被关闭。
func (l *Leadership) Done() <-chan struct{} {
	if l == nil {
		return nil
	}
	return l.done
}

func (o *observer) C() <-chan Event {
	return o.out
}

func (o *observer) Err() error {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.err
}

func (o *observer) Done() <-chan struct{} {
	return o.done
}

func (o *observer) Stop() error {
	if o == nil {
		return nil
	}
	o.stopOnce.Do(func() {
		o.mu.Lock()
		o.stopRequested = true
		o.mu.Unlock()
		if o.cancel != nil {
			o.cancel()
		}
	})
	<-o.done
	return nil
}

func (o *observer) setErr(err error) {
	if err == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err == nil {
		o.err = err
	}
}

func (o *observer) isStopRequested() bool {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.stopRequested
}

