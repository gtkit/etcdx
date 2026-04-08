# etcdx

`github.com/gtkit/etcdx` is an enterprise-oriented Go wrapper for etcd v3.

It keeps the official etcd semantics, but adds:

- strong config validation
- namespace-aware KV APIs
- explicit stream lifecycle management
- idempotent `Close` / `Stop` / `Unlock` / `Resign` / `Deregister`
- safer watch and keepalive wrappers
- focused subpackages for lock, election, and registry
- direct support for `github.com/gtkit/logger`
- internal JSON encoding via `github.com/gtkit/json`

## Install

```bash
go get github.com/gtkit/etcdx
```

## Runnable Demo

Run the full embedded-etcd demo with:

```bash
go run ./examples/full_demo
```

It demonstrates:

- client creation
- KV put/get
- watch
- lease keepalive
- distributed lock
- leader election
- service registry

## Packages

- `github.com/gtkit/etcdx`
  Provides config, lifecycle, KV, transaction, lease, watch, health, and maintenance APIs.
- `github.com/gtkit/etcdx/lock`
  Distributed mutex on top of etcd concurrency primitives.
- `github.com/gtkit/etcdx/election`
  Leader election and observer APIs.
- `github.com/gtkit/etcdx/registry`
  Service register, discover, and watch APIs.

## Quick Start

```go
package main

import (
	"context"
	"log"
	"time"

	gtlogger "github.com/gtkit/logger"

	"github.com/gtkit/etcdx"
)

func main() {
	client, err := etcdx.New(
		etcdx.Config{
			Endpoints: []string{"127.0.0.1:2379"},
			Namespace: "/prod/app",
			Lease: etcdx.LeaseConfig{
				KeepAliveTimeout: 2 * time.Second,
				MinimumTTL:       1,
			},
		},
		etcdx.WithLogger(gtlogger.Channel("etcdx")),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if _, err := client.Put(ctx, "config/db_dsn", "postgres://app:secret@db:5432/app"); err != nil {
		log.Fatal(err)
	}

	resp, err := client.Get(ctx, "config/db_dsn")
	if err != nil {
		log.Fatal(err)
	}
	if resp.Count == 0 {
		log.Fatal("missing config")
	}
}
```

## Logger Integration

`etcdx` accepts any external logger that matches:

```go
type Logger interface {
	Debug(msg string, fields ...zap.Field)
	Info(msg string, fields ...zap.Field)
	Warn(msg string, fields ...zap.Field)
	Error(msg string, fields ...zap.Field)
}
```

This works directly with:

- `*zap.Logger`
- `github.com/gtkit/logger.Channel("...")`
- `github.com/gtkit/logger.Zap()`

Example:

```go
client, err := etcdx.New(
	etcdx.Config{
		Endpoints: []string{"127.0.0.1:2379"},
	},
	etcdx.WithLogger(gtlogger.Channel("infra.etcd")),
)
```

`etcdx` uses the injected logger for wrapper lifecycle warnings, such as abnormal watch or keepalive termination.

## Config

```go
cfg := etcdx.Config{
	Endpoints:      []string{"127.0.0.1:2379", "127.0.0.1:22379"},
	Namespace:      "/prod/app",
	DialTimeout:    5 * time.Second,
	RequestTimeout: 5 * time.Second,

	Retry: etcdx.RetryConfig{
		MaxAttempts: 3,
		BackoffMin:  50 * time.Millisecond,
		BackoffMax:  1 * time.Second,
	},

	Watch: etcdx.WatchConfig{
		BufferSize:     128,
		ProgressNotify: true,
	},

	Lease: etcdx.LeaseConfig{
		KeepAliveTimeout: 5 * time.Second,
		MinimumTTL:       1,
	},

	Health: etcdx.HealthConfig{
		Timeout: 3 * time.Second,
	},
}
```

Notes:

- `Namespace` is applied transparently to KV, watch, transaction, lock, election, and registry operations.
- `RetryConfig` maps to the underlying etcd unary retry/backoff settings.
- `KeepAliveTimeout` bounds how long `KeepAliveStream.Stop()` waits for shutdown.

## Watch

```go
stream, err := client.WatchPrefix(
	context.Background(),
	"services/",
	etcdx.WithWatchCreatedNotify(),
	etcdx.WithWatchPrevKV(),
)
if err != nil {
	return err
}
defer stream.Stop()

for event := range stream.C() {
	if event.Created || event.ProgressNotify {
		continue
	}
	log.Printf("type=%s key=%s", event.Type, event.KV.Key)
}
```

## Lease

```go
lease, err := client.GrantLease(context.Background(), 10)
if err != nil {
	return err
}

stream, err := client.KeepAlive(context.Background(), lease.ID)
if err != nil {
	return err
}
defer stream.Stop()
```

## Lock

```go
locker := lock.New(client, lock.WithDefaultTTL(15))

mutex, err := locker.Acquire(context.Background(), "jobs/reconcile")
if err != nil {
	return err
}
defer mutex.Unlock(context.Background())
```

## Election

```go
elector := election.New(client, election.WithDefaultTTL(10))

leader, err := elector.Campaign(context.Background(), "leaders/api", "node-a")
if err != nil {
	return err
}
defer leader.Resign(context.Background())
```

## Registry

```go
reg := registry.New(client)

registration, err := reg.Register(context.Background(), registry.Service{
	Name:    "api",
	ID:      "node-a",
	Address: "10.0.0.10:8080",
	Version: "v1.2.3",
	Status:  "passing",
})
if err != nil {
	return err
}
defer registration.Deregister(context.Background())

instances, err := reg.Discover(context.Background(), "api")
if err != nil {
	return err
}
_ = instances
```

## JSON

The registry package uses `github.com/gtkit/json` for service payload encoding and decoding.

## Verification

The library is covered by:

- unit tests
- embedded etcd integration tests
- repeated test runs with `go test ./... -count=3`
- `go vet ./...`

`go test ./... -race` still depends on a local C toolchain being available.
