package election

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

type Elector struct {
	client *etcdx.Client
	opts   options
}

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

type Event struct {
	Key       string
	LeaderKey string
	Value     string
	Revision  int64
}

type Observer interface {
	C() <-chan Event
	Err() error
	Stop() error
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

type Option func(*options)
type CampaignOption func(*campaignOptions)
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

func WithDefaultTTL(ttl int) Option {
	return func(opts *options) {
		opts.defaultTTL = ttl
	}
}

func WithTTL(ttl int) CampaignOption {
	return func(opts *campaignOptions) {
		opts.ttl = ttl
	}
}

func WithObserveTTL(ttl int) ObserveOption {
	return func(opts *observeOptions) {
		opts.ttl = ttl
	}
}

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

	election := concurrency.NewElection(session, namespacedKey(e.client.Config().Namespace, key))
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
	userDone := doneChan(ctx)

	session, err := concurrency.NewSession(
		e.client.Raw(),
		concurrency.WithContext(observeCtx),
		concurrency.WithTTL(observeOpts.ttl),
	)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("election: create observer session for %q: %w", key, err)
	}

	election := concurrency.NewElection(session, namespacedKey(e.client.Config().Namespace, key))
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
					LeaderKey: stripNamespace(e.client.Config().Namespace, string(kv.Key)),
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

func (l *Leadership) Key() string {
	if l == nil {
		return ""
	}
	return l.key
}

func (l *Leadership) Value() string {
	if l == nil {
		return ""
	}
	return l.value
}

func (l *Leadership) LeaseID() clientv3.LeaseID {
	if l == nil {
		return 0
	}
	return l.leaseID
}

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

func doneChan(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	return ctx.Done()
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

func stripNamespace(namespace, key string) string {
	if namespace == "" {
		return key
	}
	prefix := namespace + "/"
	if strings.HasPrefix(key, prefix) {
		return strings.TrimPrefix(key, prefix)
	}
	return key
}
