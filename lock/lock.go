package lock

import (
	"context"
	"fmt"
	"strings"
	"sync"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/gtkit/etcdx"
)

const defaultTTL = 10

type Locker struct {
	client *etcdx.Client
	opts   options
}

type Mutex struct {
	key        string
	leaseID    clientv3.LeaseID
	mutex      *concurrency.Mutex
	session    *concurrency.Session
	done       <-chan struct{}
	unlockOnce sync.Once
	unlockErr  error
}

type Option func(*options)
type AcquireOption func(*acquireOptions)

type options struct {
	defaultTTL int
}

type acquireOptions struct {
	ttl int
}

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

func WithDefaultTTL(ttl int) Option {
	return func(opts *options) {
		opts.defaultTTL = ttl
	}
}

func WithTTL(ttl int) AcquireOption {
	return func(opts *acquireOptions) {
		opts.ttl = ttl
	}
}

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

	lockKey := namespacedKey(l.client.Config().Namespace, key)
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

func (m *Mutex) Key() string {
	if m == nil {
		return ""
	}
	return m.key
}

func (m *Mutex) LeaseID() clientv3.LeaseID {
	if m == nil {
		return 0
	}
	return m.leaseID
}

func (m *Mutex) Done() <-chan struct{} {
	if m == nil {
		return nil
	}
	return m.done
}

func namespacedKey(namespace, key string) string {
	if namespace == "" {
		return key
	}
	if strings.HasPrefix(key, "/") {
		return namespace + key
	}
	return namespace + "/" + key
}
