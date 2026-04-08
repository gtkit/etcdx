// Package registry 提供基于 etcd 的服务注册与发现功能，支持服务注册、服务发现和变更监听。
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

// Registry 是基于 etcd 的服务注册中心，提供服务注册、发现和监听功能。
type Registry struct {
	client *etcdx.Client
	opts   options
}

// Service 表示一个已注册的服务实例信息。
type Service struct {
	// Name 是服务名称。
	Name string `json:"name"`
	// ID 是服务实例的唯一标识。
	ID string `json:"id"`
	// Address 是服务实例的网络地址。
	Address string `json:"address"`
	// Version 是服务实例的版本号。
	Version string `json:"version,omitempty"`
	// Weight 是服务实例的权重，用于负载均衡。
	Weight int `json:"weight,omitempty"`
	// Tags 是服务实例的标签列表，用于分类和筛选。
	Tags []string `json:"tags,omitempty"`
	// Metadata 是服务实例的自定义元数据。
	Metadata map[string]string `json:"metadata,omitempty"`
	// Status 是服务实例的当前状态。
	Status string `json:"status,omitempty"`
}

// OnKeepAliveLost 是当心跳保活流意外中断时调用的回调函数类型。
// 这通常意味着服务注册已丢失，租约将在 etcd 服务器上过期。
// 回调函数接收对应的服务实例和错误信息作为参数。
type OnKeepAliveLost func(service Service, err error)

// Registration 表示一个活跃的服务注册，包含租约续期和注销功能。
type Registration struct {
	client          *etcdx.Client
	service         Service
	path            string
	leaseID         clientv3.LeaseID
	keepAlive       etcdx.KeepAliveStream
	done            chan struct{}
	stopOnce        sync.Once
	wg              sync.WaitGroup
	mu              sync.RWMutex
	err             error
	onKeepAliveLost OnKeepAliveLost
}

// EventType 表示服务变更事件的类型。
type EventType string

const (
	// EventTypeUpsert 表示服务实例被创建或更新的事件。
	EventTypeUpsert EventType = "upsert"
	// EventTypeDelete 表示服务实例被删除的事件。
	EventTypeDelete EventType = "delete"
)

// Event 表示一个服务变更事件，包含事件类型和相关的服务实例。
type Event struct {
	// Type 是事件类型，可以是 upsert 或 delete。
	Type EventType
	// Service 是与该事件关联的服务实例。
	Service Service
}

// WatchStream 是服务变更监听流的接口，用于接收服务变更事件。
type WatchStream interface {
	// C 返回一个只读通道，用于接收服务变更事件。
	C() <-chan Event
	// Err 返回监听流中发生的错误，如果没有错误则返回 nil。
	Err() error
	// Stop 停止监听流并释放相关资源。
	Stop() error
	// Done 返回一个通道，当监听流结束时该通道会被关闭。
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

// Option 是 Registry 的配置选项函数类型。
type Option func(*options)

// RegisterOption 是服务注册的配置选项函数类型。
type RegisterOption func(*registerOptions)

// DiscoverOption 是服务发现的配置选项函数类型。
type DiscoverOption func(*discoverOptions)

// WatchOption 是服务监听的配置选项函数类型。
type WatchOption func(*watchOptions)

type options struct {
	defaultTTL int64
	basePath   string
}

type registerOptions struct {
	ttl             int64
	onKeepAliveLost OnKeepAliveLost
}

type discoverOptions struct{}

type watchOptions struct {
	buffer int
}

// New 创建一个新的 Registry 实例，使用给定的 etcd 客户端和可选配置项。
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

// WithDefaultTTL 设置服务注册的默认租约 TTL（秒），未单独指定 TTL 的注册将使用此值。
func WithDefaultTTL(ttl int64) Option {
	return func(opts *options) {
		opts.defaultTTL = ttl
	}
}

// WithBasePath 设置服务注册在 etcd 中的基础路径前缀。
func WithBasePath(path string) Option {
	return func(opts *options) {
		opts.basePath = path
	}
}

// WithTTL 设置单次服务注册的租约 TTL（秒），会覆盖默认 TTL 值。
func WithTTL(ttl int64) RegisterOption {
	return func(opts *registerOptions) {
		opts.ttl = ttl
	}
}

// WithOnKeepAliveLost 注册一个回调函数，当心跳保活流意外丢失时会被调用。
// 调用者可以通过该回调检测到服务注册已丢失，并采取补救措施（例如重新注册）。
func WithOnKeepAliveLost(fn OnKeepAliveLost) RegisterOption {
	return func(opts *registerOptions) {
		opts.onKeepAliveLost = fn
	}
}

// Register 将服务实例注册到 etcd，并自动维护租约续期。返回一个 Registration 对象用于管理注册生命周期。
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
		client:          r.client,
		service:         service,
		path:            path,
		leaseID:         lease.ID,
		keepAlive:       keepAlive,
		done:            make(chan struct{}),
		onKeepAliveLost: registerOpts.onKeepAliveLost,
	}
	registration.wg.Add(1)
	go func() {
		defer registration.wg.Done()
		defer close(registration.done)
		for range keepAlive.C() {
		}
		if err := keepAlive.Err(); err != nil {
			registration.setErr(err)
			if registration.onKeepAliveLost != nil {
				registration.onKeepAliveLost(cloneService(service), err)
			}
		}
	}()

	return registration, nil
}

// Discover 查询指定服务名称下所有已注册的服务实例列表。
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

// Watch 监听指定服务名称下的服务实例变更事件，返回一个 WatchStream 用于接收事件。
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
	case <-etcdx.DoneChan(ctx):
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

// Deregister 注销服务实例，停止心跳保活并从 etcd 中删除注册信息。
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

// KeepAliveDone 返回一个通道，当心跳保活流结束时该通道会被关闭。
func (r *Registration) KeepAliveDone() <-chan struct{} {
	if r == nil {
		return nil
	}
	return r.done
}

// Service 返回该注册对应的服务实例信息的副本。
func (r *Registration) Service() Service {
	if r == nil {
		return Service{}
	}
	return cloneService(r.service)
}

// Err 返回注册过程中发生的错误，如果没有错误则返回 nil。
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

