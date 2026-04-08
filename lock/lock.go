// Package lock 提供基于 etcd 的分布式互斥锁实现，支持自动续约和超时控制。
package lock

import (
	"context"
	"fmt"
	"sync"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/gtkit/etcdx"
)

const defaultTTL = 10

// Locker 是分布式锁管理器，负责创建和管理基于 etcd 的分布式互斥锁。
type Locker struct {
	client *etcdx.Client
	opts   options
}

// Mutex 表示一个已获取的分布式互斥锁实例，包含锁的键、租约及底层会话信息。
type Mutex struct {
	key        string
	leaseID    clientv3.LeaseID
	mutex      *concurrency.Mutex
	session    *concurrency.Session
	done       <-chan struct{}
	unlockOnce sync.Once
	unlockErr  error
}

// Option 是 Locker 的配置选项函数类型。
type Option func(*options)

// AcquireOption 是获取锁时的配置选项函数类型。
type AcquireOption func(*acquireOptions)

type options struct {
	defaultTTL int
}

type acquireOptions struct {
	ttl int
}

// New 创建一个新的分布式锁管理器 Locker，可通过 Option 配置默认租约 TTL。
func New(client *etcdx.Client, opts ...Option) *Locker {
	out := options{defaultTTL: defaultTTL}
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	if out.defaultTTL <= 0 {
		out.defaultTTL = defaultTTL
	}
	return &Locker{client: client, opts: out}
}

// WithDefaultTTL 设置 Locker 的默认租约 TTL（秒），用于所有未单独指定 TTL 的锁获取操作。
func WithDefaultTTL(ttl int) Option {
	return func(opts *options) {
		opts.defaultTTL = ttl
	}
}

// WithTTL 设置单次获取锁操作的租约 TTL（秒），覆盖 Locker 的默认 TTL。
func WithTTL(ttl int) AcquireOption {
	return func(opts *acquireOptions) {
		opts.ttl = ttl
	}
}

// Acquire 根据指定的 key 获取分布式互斥锁，返回 Mutex 实例。调用方使用完毕后应调用 Unlock 释放锁。
func (l *Locker) Acquire(ctx context.Context, key string, opts ...AcquireOption) (*Mutex, error) {
	if l == nil || l.client == nil {
		return nil, etcdx.ErrClosed
	}
	if key == "" {
		return nil, fmt.Errorf("%w: lock key must not be empty", etcdx.ErrEmptyKey)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	acquireOpts := acquireOptions{ttl: l.opts.defaultTTL}
	for _, opt := range opts {
		if opt != nil {
			opt(&acquireOpts)
		}
	}
	if acquireOpts.ttl <= 0 {
		return nil, fmt.Errorf("%w: lock ttl must be positive", etcdx.ErrInvalidLeaseTTL)
	}

	session, err := concurrency.NewSession(
		l.client.Raw(),
		concurrency.WithTTL(acquireOpts.ttl),
	)
	if err != nil {
		return nil, fmt.Errorf("lock: create session for %q: %w", key, err)
	}

	lockKey := etcdx.NamespacedKey(l.client.Config().Namespace, key)
	mutex := concurrency.NewMutex(session, lockKey)
	if err := mutex.Lock(ctx); err != nil {
		_ = session.Close()
		return nil, fmt.Errorf("lock: acquire %q: %w", key, err)
	}

	return &Mutex{
		key:     key,
		leaseID: session.Lease(),
		mutex:   mutex,
		session: session,
		done:    session.Done(),
	}, nil
}

// Unlock 释放当前持有的分布式锁并关闭底层会话，该方法通过 sync.Once 保证只执行一次。
func (m *Mutex) Unlock(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.unlockOnce.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}
		if m.mutex != nil {
			if err := m.mutex.Unlock(ctx); err != nil {
				m.unlockErr = fmt.Errorf("lock: unlock %q: %w", m.key, err)
			}
		}
		if m.session != nil {
			if err := m.session.Close(); err != nil && m.unlockErr == nil {
				m.unlockErr = fmt.Errorf("lock: close session for %q: %w", m.key, err)
			}
		}
	})
	return m.unlockErr
}

// Key 返回当前锁对应的键名。
func (m *Mutex) Key() string {
	if m == nil {
		return ""
	}
	return m.key
}

// LeaseID 返回当前锁关联的 etcd 租约 ID。
func (m *Mutex) LeaseID() clientv3.LeaseID {
	if m == nil {
		return 0
	}
	return m.leaseID
}

// Done 返回一个通道，当底层 etcd 会话过期或被关闭时该通道会被关闭。
func (m *Mutex) Done() <-chan struct{} {
	if m == nil {
		return nil
	}
	return m.done
}

