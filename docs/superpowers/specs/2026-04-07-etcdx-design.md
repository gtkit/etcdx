# etcdx Design

## Goal

Build an enterprise-grade Go package at `github.com/gtkit/etcdx` that wraps etcd client capabilities with:

- Go-idiomatic APIs
- strong config validation
- concurrency-safe lifecycle management
- explicit resource ownership
- leak-resistant watch, lease, lock, election, and registry flows
- comprehensive tests using a real embedded etcd server

## Scope

The first version includes:

- root package `etcdx`
- subpackages `lock`, `election`, `registry`
- high-level convenience APIs
- controlled access to the underlying `clientv3.Client`

The package does not attempt to hide etcd semantics. It wraps them in safer defaults and clearer resource management.

## Non-Goals

- custom RPC layer on top of etcd
- automatic business-specific service routing
- cross-process leader callbacks hidden behind reflection or magic hooks
- unbounded background retries or invisible goroutine pools

## Dependency Baseline

- Go `1.26`
- `go.etcd.io/etcd/client/v3 v3.6.10`
- `go.etcd.io/etcd/server/v3 v3.6.10` for integration tests

## Package Layout

```text
etcdx/
  client.go
  config.go
  errors.go
  kv.go
  maintenance.go
  namespace.go
  options.go
  txn.go
  watch.go
  lease.go
  health.go
  internal/testetcd/
    embed.go
  lock/
    lock.go
  election/
    election.go
  registry/
    registry.go
```

## Architecture

### Root Client

`etcdx.Client` owns:

- validated immutable config
- the underlying `clientv3.Client`
- a root context canceled on `Close`
- idempotent shutdown
- a wait group for wrapper goroutines

The root client exposes:

- `New(Config, ...Option) (*Client, error)`
- `Close() error`
- `Raw() *clientv3.Client`
- `Config() Config`
- `Health(ctx context.Context) (*HealthResult, error)`
- `Status(ctx context.Context, endpoint string) (*StatusResult, error)`
- `Defragment(ctx context.Context, endpoint string) error`
- `Compact(ctx context.Context, rev int64, opts ...CompactOption) error`

### KV API

The root package provides:

- `Put`
- `Get`
- `Delete`
- `Txn`
- `GrantLease`
- `RevokeLease`
- `KeepAlive`
- `Watch`
- `WatchPrefix`

Optional behavior is expressed via typed option functions, not large parameter structs in method signatures.

### High-Level Modules

`lock`, `election`, and `registry` each depend on `*etcdx.Client` and do not manage the transport client themselves.

This keeps connection management centralized and preserves a single shutdown model.

## Configuration Model

```go
type Config struct {
    Endpoints        []string
    Username         string
    Password         string
    TLS              *TLSConfig

    DialTimeout      time.Duration
    RequestTimeout   time.Duration
    AutoSyncInterval time.Duration
    Namespace        string

    Retry            RetryConfig
    Watch            WatchConfig
    Lease            LeaseConfig
    Health           HealthConfig

    Logger           Logger
}
```

### Defaults

- `DialTimeout`: `5s`
- `RequestTimeout`: `5s`
- `AutoSyncInterval`: `5m`
- `Watch.BufferSize`: `128`
- `Watch.ProgressNotify`: `true`
- `Retry.MaxAttempts`: `3`
- `Retry.BackoffMin`: `50ms`
- `Retry.BackoffMax`: `1s`
- `Lease.KeepAliveTimeout`: `5s`
- `Lease.MinimumTTL`: `1`
- `Health.Timeout`: `3s`

### Validation Rules

- endpoints must be non-empty after trimming
- duplicate endpoints are removed
- namespace is normalized to a clean prefix without trailing slash duplication
- request and dial timeouts must be positive
- retry counts and buffer sizes must be bounded
- TLS config must either be complete and loadable or absent
- invalid mixed states return explicit errors instead of silent fallback

## Lifecycle and Leak Safety

### Client Close

`Close()` must be safe for concurrent repeated calls. The first caller:

1. marks the client closed
2. cancels the root context
3. closes the underlying etcd client
4. waits for wrapper goroutines to exit

Subsequent calls return `nil`.

### Watch Streams

`Watch` returns a `WatchStream` object instead of a raw channel:

```go
type WatchStream interface {
    C() <-chan WatchEvent
    Err() error
    Stop() error
    Done() <-chan struct{}
}
```

Design constraints:

- `Stop` is idempotent
- output channel is bounded
- forwarding goroutine exits on stream stop, client close, or upstream watch closure
- blocked sends must be interruptible by stop signals

### KeepAlive Streams

`KeepAlive` returns a stream object with:

- bounded response channel
- explicit `Stop`
- terminal error capture
- root-client-aware cancellation

### Lock and Election Sessions

Each acquired mutex or leadership handle owns exactly one etcd concurrency session.

- success path requires explicit release
- release is idempotent
- client close or context cancellation must break waiters
- session close must happen exactly once

### Registry Registrations

Each registration owns:

- one lease
- one keepalive stream
- one monitor goroutine

`Deregister` deletes the key, stops keepalive, revokes the lease, and is idempotent.

## Concurrency Model

- root client state uses `sync.Once`, `sync.WaitGroup`, `sync.RWMutex`, and `atomic.Bool`
- result objects are immutable after construction
- stream objects guard terminal error and stop state with synchronization
- no exported mutable maps are returned without copying
- registry metadata and tag slices are copied on input and output

## Error Model

Sentinel errors:

- `ErrClosed`
- `ErrInvalidConfig`
- `ErrEmptyKey`
- `ErrEmptyValue`
- `ErrInvalidLeaseTTL`
- `ErrStopped`
- `ErrNoLeader`

Errors should wrap the underlying cause with `%w` and include operation context.

## Retry and Timeout Strategy

The wrapper does not hide etcd consistency semantics with aggressive automatic retries.

Rules:

- construction validates static config only
- unary convenience operations may retry only transport-level transient failures and only when the request is safe to retry
- watch, lock, election, and registry flows do not invent retry loops that could duplicate mutations
- every blocking operation uses a context, and helper methods derive a timeout only when the caller has not already provided one

## Registry Data Model

```go
type Service struct {
    Name     string
    ID       string
    Address  string
    Version  string
    Weight   int
    Tags     []string
    Metadata map[string]string
    Status   string
}
```

Storage layout:

`/<namespace>/registry/<service>/<id>`

Value format:

- JSON encoded `Service`
- lease-attached
- suitable for prefix queries and watches

## Testing Strategy

### Unit Tests

- config validation
- namespace normalization
- option application
- idempotent close behavior
- stream stop behavior
- registry payload validation and copying behavior

### Integration Tests

Use `go.etcd.io/etcd/server/v3/embed` to launch a real etcd instance in tests. Cover:

- `Put/Get/Delete`
- prefix reads
- transactions
- watch create, receive, and stop
- lease grant and keepalive
- lock mutual exclusion
- election leader observe and resign
- registry register, discover, watch, and deregister
- client close while streams are active

### Correctness and Stability Checks

- race detector: `go test ./... -race`
- repeated runs: `go test ./... -count=3`
- targeted integration reruns for flaky surfaces
- goroutine leak checks by asserting stream termination and clean shutdown paths

## Performance Constraints

- avoid reflection-heavy APIs
- avoid unbounded buffering
- minimize copying for KV paths
- copy only when protecting ownership boundaries
- reuse existing etcd primitives rather than layering custom polling loops

## Observability

Expose a minimal logger interface:

```go
type Logger interface {
    Debug(msg string, fields ...Field)
    Info(msg string, fields ...Field)
    Warn(msg string, fields ...Field)
    Error(msg string, fields ...Field)
}
```

If no logger is supplied, use a no-op logger.

The wrapper logs lifecycle edges and abnormal stream termination, not every successful KV request.

## Delivery Notes

- The current workspace is not a git repository, so spec and plan files are saved locally without commit steps.
- Subagent review loops from the workflow are not used here because this session is executing inline.
