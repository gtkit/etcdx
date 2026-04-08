package registry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	gtjson "github.com/gtkit/json"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/gtkit/etcdx"
)

const (
	defaultTTL      int64 = 10
	defaultBasePath       = "registry"
)

type Registry struct {
	client *etcdx.Client
	opts   options
}

type Service struct {
	Name     string            `json:"name"`
	ID       string            `json:"id"`
	Address  string            `json:"address"`
	Version  string            `json:"version,omitempty"`
	Weight   int               `json:"weight,omitempty"`
	Tags     []string          `json:"tags,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
	Status   string            `json:"status,omitempty"`
}

type Registration struct {
	client    *etcdx.Client
	service   Service
	path      string
	leaseID   clientv3.LeaseID
	keepAlive etcdx.KeepAliveStream
	done      chan struct{}
	stopOnce  sync.Once
	wg        sync.WaitGroup
	mu        sync.RWMutex
	err       error
}

type EventType string

const (
	EventTypeUpsert EventType = "upsert"
	EventTypeDelete EventType = "delete"
)

type Event struct {
	Type    EventType
	Service Service
}

type WatchStream interface {
	C() <-chan Event
	Err() error
	Stop() error
	Done() <-chan struct{}
}

type watchStream struct {
	out      chan Event
	done     chan struct{}
	upstream etcdx.WatchStream
	stopOnce sync.Once
	mu       sync.RWMutex
	err      error
}

type Option func(*options)
type RegisterOption func(*registerOptions)
type DiscoverOption func(*discoverOptions)
type WatchOption func(*watchOptions)

type options struct {
	defaultTTL int64
	basePath   string
}

type registerOptions struct {
	ttl int64
}

type discoverOptions struct{}

type watchOptions struct {
	buffer int
}

func New(client *etcdx.Client, opts ...Option) *Registry {
	out := options{
		defaultTTL: defaultTTL,
		basePath:   defaultBasePath,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	out.basePath = strings.Trim(out.basePath, "/")
	if out.basePath == "" {
		out.basePath = defaultBasePath
	}
	if out.defaultTTL <= 0 {
		out.defaultTTL = defaultTTL
	}
	return &Registry{client: client, opts: out}
}

func WithDefaultTTL(ttl int64) Option {
	return func(opts *options) {
		opts.defaultTTL = ttl
	}
}

func WithBasePath(path string) Option {
	return func(opts *options) {
		opts.basePath = path
	}
}

func WithTTL(ttl int64) RegisterOption {
	return func(opts *registerOptions) {
		opts.ttl = ttl
	}
}

func (r *Registry) Register(ctx context.Context, service Service, opts ...RegisterOption) (*Registration, error) {
	service, err := validateService(service)
	if err != nil {
		return nil, err
	}
	if r == nil || r.client == nil {
		return nil, etcdx.ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	registerOpts := registerOptions{ttl: r.opts.defaultTTL}
	for _, opt := range opts {
		if opt != nil {
			opt(&registerOpts)
		}
	}
	if registerOpts.ttl <= 0 {
		return nil, fmt.Errorf("%w: registration ttl must be positive", etcdx.ErrInvalidLeaseTTL)
	}

	lease, err := r.client.GrantLease(ctx, registerOpts.ttl)
	if err != nil {
		return nil, err
	}

	payload, err := gtjson.Marshal(service)
	if err != nil {
		_ = r.client.RevokeLease(ctx, lease.ID)
		return nil, fmt.Errorf("registry: marshal service %q/%q: %w", service.Name, service.ID, err)
	}

	path := r.servicePath(service.Name, service.ID)
	if _, err := r.client.Put(ctx, path, string(payload), etcdx.WithPutLease(lease.ID)); err != nil {
		_ = r.client.RevokeLease(ctx, lease.ID)
		return nil, fmt.Errorf("registry: register service %q/%q: %w", service.Name, service.ID, err)
	}

	keepAlive, err := r.client.KeepAlive(context.Background(), lease.ID)
	if err != nil {
		_, _ = r.client.Delete(ctx, path)
		_ = r.client.RevokeLease(ctx, lease.ID)
		return nil, fmt.Errorf("registry: keepalive service %q/%q: %w", service.Name, service.ID, err)
	}

	registration := &Registration{
		client:    r.client,
		service:   service,
		path:      path,
		leaseID:   lease.ID,
		keepAlive: keepAlive,
		done:      make(chan struct{}),
	}
	registration.wg.Add(1)
	go func() {
		defer registration.wg.Done()
		defer close(registration.done)
		for range keepAlive.C() {
		}
		registration.setErr(keepAlive.Err())
	}()

	return registration, nil
}

func (r *Registry) Discover(ctx context.Context, service string, _ ...DiscoverOption) ([]Service, error) {
	if r == nil || r.client == nil {
		return nil, etcdx.ErrClosed
	}
	if strings.TrimSpace(service) == "" {
		return nil, fmt.Errorf("%w: service name must not be empty", etcdx.ErrInvalidConfig)
	}

	result, err := r.client.Get(ctx, r.servicePrefix(service), etcdx.WithGetPrefix())
	if err != nil {
		return nil, err
	}

	instances := make([]Service, 0, len(result.KVs))
	for _, kv := range result.KVs {
		instance, err := decodeService(kv.Value)
		if err != nil {
			return nil, err
		}
		instances = append(instances, instance)
	}
	return instances, nil
}

func (r *Registry) Watch(ctx context.Context, service string, _ ...WatchOption) (WatchStream, error) {
	if r == nil || r.client == nil {
		return nil, etcdx.ErrClosed
	}
	if strings.TrimSpace(service) == "" {
		return nil, fmt.Errorf("%w: service name must not be empty", etcdx.ErrInvalidConfig)
	}

	upstream, err := r.client.WatchPrefix(ctx, r.servicePrefix(service), etcdx.WithWatchPrevKV(), etcdx.WithWatchCreatedNotify())
	if err != nil {
		return nil, err
	}

	select {
	case event, ok := <-upstream.C():
		if !ok {
			return nil, upstream.Err()
		}
		if !event.Created {
			// This should not happen with created notify, but preserve the event by replaying it.
			ws := newWatchStream(upstream)
			ws.start(r, &event)
			return ws, nil
		}
	case <-upstream.Done():
		return nil, upstream.Err()
	case <-doneChan(ctx):
		_ = upstream.Stop()
		return nil, ctx.Err()
	}

	ws := newWatchStream(upstream)
	ws.start(r, nil)
	return ws, nil
}

func (r *Registry) servicePrefix(name string) string {
	return r.opts.basePath + "/" + name + "/"
}

func (r *Registry) servicePath(name, id string) string {
	return r.opts.basePath + "/" + name + "/" + id
}

func (r *Registration) Deregister(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.stopOnce.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}
		if r.keepAlive != nil {
			_ = r.keepAlive.Stop()
		}
		if r.client != nil {
			if _, err := r.client.Delete(ctx, r.path); err != nil && !errors.Is(err, etcdx.ErrClosed) {
				r.setErr(err)
			}
			if err := r.client.RevokeLease(ctx, r.leaseID); err != nil && !errors.Is(err, etcdx.ErrClosed) {
				r.setErr(err)
			}
		}
		r.wg.Wait()
	})
	return r.Err()
}

func (r *Registration) KeepAliveDone() <-chan struct{} {
	if r == nil {
		return nil
	}
	return r.done
}

func (r *Registration) Service() Service {
	if r == nil {
		return Service{}
	}
	return cloneService(r.service)
}

func (r *Registration) Err() error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.err
}

func (r *Registration) setErr(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err == nil {
		r.err = err
	}
}

func (w *watchStream) C() <-chan Event {
	return w.out
}

func (w *watchStream) Err() error {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.err
}

func (w *watchStream) Done() <-chan struct{} {
	return w.done
}

func (w *watchStream) Stop() error {
	if w == nil {
		return nil
	}
	w.stopOnce.Do(func() {
		if w.upstream != nil {
			if err := w.upstream.Stop(); err != nil {
				w.setErr(err)
			}
		}
	})
	<-w.done
	return w.Err()
}

func (w *watchStream) setErr(err error) {
	if err == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err == nil {
		w.err = err
	}
}

func newWatchStream(upstream etcdx.WatchStream) *watchStream {
	return &watchStream{
		out:      make(chan Event, 16),
		done:     make(chan struct{}),
		upstream: upstream,
	}
}

func (w *watchStream) start(r *Registry, pending *etcdx.WatchEvent) {
	go func() {
		defer close(w.out)
		defer close(w.done)

		if pending != nil {
			if event, ok, err := decodeWatchEvent(*pending); ok {
				if err != nil {
					w.setErr(err)
					return
				}
				if !w.send(event) {
					return
				}
			}
		}

		for event := range w.upstream.C() {
			decoded, ok, err := decodeWatchEvent(event)
			if err != nil {
				w.setErr(err)
				return
			}
			if !ok {
				continue
			}
			if !w.send(decoded) {
				return
			}
		}
		w.setErr(w.upstream.Err())
	}()
}

func (w *watchStream) send(event Event) bool {
	select {
	case w.out <- event:
		return true
	case <-w.upstream.Done():
		w.setErr(w.upstream.Err())
		return false
	}
}

func decodeWatchEvent(event etcdx.WatchEvent) (Event, bool, error) {
	switch {
	case event.Created, event.ProgressNotify:
		return Event{}, false, nil
	case event.Type == etcdx.WatchEventTypePut:
		service, err := decodeService(event.KV.Value)
		if err != nil {
			return Event{}, false, err
		}
		return Event{Type: EventTypeUpsert, Service: service}, true, nil
	case event.Type == etcdx.WatchEventTypeDelete:
		if event.PrevKV == nil {
			return Event{}, false, nil
		}
		service, err := decodeService(event.PrevKV.Value)
		if err != nil {
			return Event{}, false, err
		}
		return Event{Type: EventTypeDelete, Service: service}, true, nil
	default:
		return Event{}, false, nil
	}
}

func validateService(service Service) (Service, error) {
	service = cloneService(service)
	switch {
	case strings.TrimSpace(service.Name) == "":
		return Service{}, fmt.Errorf("%w: service name must not be empty", etcdx.ErrInvalidConfig)
	case strings.TrimSpace(service.ID) == "":
		return Service{}, fmt.Errorf("%w: service id must not be empty", etcdx.ErrInvalidConfig)
	case strings.TrimSpace(service.Address) == "":
		return Service{}, fmt.Errorf("%w: service address must not be empty", etcdx.ErrInvalidConfig)
	case strings.Contains(service.Name, "/"):
		return Service{}, fmt.Errorf("%w: service name must not contain '/'", etcdx.ErrInvalidConfig)
	case strings.Contains(service.ID, "/"):
		return Service{}, fmt.Errorf("%w: service id must not contain '/'", etcdx.ErrInvalidConfig)
	}
	return service, nil
}

func decodeService(value []byte) (Service, error) {
	var service Service
	if err := gtjson.Unmarshal(value, &service); err != nil {
		return Service{}, fmt.Errorf("registry: decode service: %w", err)
	}
	return cloneService(service), nil
}

func cloneService(service Service) Service {
	out := service
	out.Tags = append([]string(nil), service.Tags...)
	if service.Metadata != nil {
		out.Metadata = make(map[string]string, len(service.Metadata))
		for key, value := range service.Metadata {
			out.Metadata[key] = value
		}
	}
	return out
}

func doneChan(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	return ctx.Done()
}
