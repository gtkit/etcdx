package main

import (
	"context"
	"fmt"
	"os"
	"time"

	gtlogger "github.com/gtkit/logger"

	"github.com/gtkit/etcdx"
	"github.com/gtkit/etcdx/election"
	"github.com/gtkit/etcdx/internal/etcdembed"
	"github.com/gtkit/etcdx/lock"
	"github.com/gtkit/etcdx/registry"
)

func main() {
	if err := run(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "demo error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	gtlogger.NewZap(
		gtlogger.WithConsole(true),
		gtlogger.WithFile(false),
		gtlogger.WithLevel("info"),
	)
	defer gtlogger.Sync()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	server, err := etcdembed.Start(ctx)
	if err != nil {
		return err
	}
	defer server.Close()

	fmt.Println("demo: embedded etcd ready")

	client, err := etcdx.New(
		etcdx.Config{
			Endpoints:      []string{server.Endpoint()},
			Namespace:      "/demo/app",
			RequestTimeout: 3 * time.Second,
			Lease: etcdx.LeaseConfig{
				KeepAliveTimeout: 2 * time.Second,
				MinimumTTL:       1,
			},
		},
		etcdx.WithLogger(gtlogger.Channel("etcdx-demo")),
	)
	if err != nil {
		return err
	}
	defer client.Close()

	if err := runKV(ctx, client); err != nil {
		return err
	}
	fmt.Println("demo: kv ok")

	if err := runWatch(ctx, client); err != nil {
		return err
	}
	fmt.Println("demo: watch ok")

	if err := runLease(ctx, client); err != nil {
		return err
	}
	fmt.Println("demo: lease ok")

	if err := runLock(ctx, client); err != nil {
		return err
	}
	fmt.Println("demo: lock ok")

	if err := runElection(ctx, client); err != nil {
		return err
	}
	fmt.Println("demo: election ok")

	if err := runRegistry(ctx, client); err != nil {
		return err
	}
	fmt.Println("demo: registry ok")

	fmt.Println("demo: completed")
	return nil
}

func runKV(ctx context.Context, client *etcdx.Client) error {
	if _, err := client.Put(ctx, "config/name", "etcdx-demo"); err != nil {
		return err
	}
	resp, err := client.Get(ctx, "config/name")
	if err != nil {
		return err
	}
	if resp.Count != 1 || string(resp.KVs[0].Value) != "etcdx-demo" {
		return fmt.Errorf("unexpected kv response: %#v", resp.KVs)
	}
	return nil
}

func runWatch(ctx context.Context, client *etcdx.Client) error {
	stream, err := client.WatchPrefix(ctx, "watch/", etcdx.WithWatchCreatedNotify())
	if err != nil {
		return err
	}
	defer stream.Stop()

	for {
		select {
		case event, ok := <-stream.C():
			if !ok {
				return fmt.Errorf("watch stream closed before data: %w", stream.Err())
			}
			if event.Created {
				if _, err := client.Put(ctx, "watch/item", "v1"); err != nil {
					return err
				}
				continue
			}
			if event.Type == etcdx.WatchEventTypePut && string(event.KV.Key) == "watch/item" {
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func runLease(ctx context.Context, client *etcdx.Client) error {
	lease, err := client.GrantLease(ctx, 10)
	if err != nil {
		return err
	}
	stream, err := client.KeepAlive(ctx, lease.ID)
	if err != nil {
		return err
	}
	defer stream.Stop()

	select {
	case ka, ok := <-stream.C():
		if !ok {
			return fmt.Errorf("keepalive stream closed: %w", stream.Err())
		}
		if ka.ID != lease.ID {
			return fmt.Errorf("unexpected keepalive lease id: %d", ka.ID)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func runLock(ctx context.Context, client *etcdx.Client) error {
	locker := lock.New(client, lock.WithDefaultTTL(10))
	mutex, err := locker.Acquire(ctx, "locks/demo")
	if err != nil {
		return err
	}
	return mutex.Unlock(ctx)
}

func runElection(ctx context.Context, client *etcdx.Client) error {
	elector := election.New(client, election.WithDefaultTTL(10))
	leader, err := elector.Campaign(ctx, "leaders/demo", "node-a")
	if err != nil {
		return err
	}
	defer leader.Resign(ctx)

	observer, err := elector.Observe(ctx, "leaders/demo")
	if err != nil {
		return err
	}
	defer observer.Stop()

	select {
	case event, ok := <-observer.C():
		if !ok {
			return fmt.Errorf("observer closed: %w", observer.Err())
		}
		if event.Value != "node-a" {
			return fmt.Errorf("unexpected leader value: %q", event.Value)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func runRegistry(ctx context.Context, client *etcdx.Client) error {
	reg := registry.New(client)
	registration, err := reg.Register(ctx, registry.Service{
		Name:    "api",
		ID:      "node-a",
		Address: "127.0.0.1:8080",
		Version: "v1.0.0",
		Status:  "passing",
	})
	if err != nil {
		return err
	}
	defer registration.Deregister(ctx)

	instances, err := reg.Discover(ctx, "api")
	if err != nil {
		return err
	}
	if len(instances) != 1 || instances[0].ID != "node-a" {
		return fmt.Errorf("unexpected registry instances: %#v", instances)
	}
	return nil
}
