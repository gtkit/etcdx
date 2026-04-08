package etcdx

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gtkit/etcdx/internal/testetcd"
)

func TestLeaseGrantAndKeepAliveStop(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/lease",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	lease, err := client.GrantLease(context.Background(), 2)
	if err != nil {
		t.Fatalf("grant lease: %v", err)
	}
	if lease.ID == 0 {
		t.Fatal("expected lease id")
	}
	if lease.TTL < 2 {
		t.Fatalf("unexpected lease ttl: %d", lease.TTL)
	}

	stream, err := client.KeepAlive(context.Background(), lease.ID)
	if err != nil {
		t.Fatalf("keepalive: %v", err)
	}

	select {
	case resp, ok := <-stream.C():
		if !ok {
			t.Fatal("keepalive channel closed unexpectedly")
		}
		if resp.ID != lease.ID {
			t.Fatalf("unexpected lease id: %v", resp.ID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for keepalive response")
	}

	if err := stream.Stop(); err != nil {
		t.Fatalf("stop keepalive: %v", err)
	}

	select {
	case <-stream.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("keepalive stream did not stop")
	}
}

func TestClientCloseStopsActiveKeepAlive(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/lease-close",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	lease, err := client.GrantLease(context.Background(), 2)
	if err != nil {
		t.Fatalf("grant lease: %v", err)
	}

	stream, err := client.KeepAlive(context.Background(), lease.ID)
	if err != nil {
		t.Fatalf("keepalive: %v", err)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}

	select {
	case <-stream.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("keepalive stream did not stop after client close")
	}
}

func TestKeepAliveUsesConfiguredStopTimeout(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/lease-timeout",
		Lease: LeaseConfig{
			KeepAliveTimeout: 250 * time.Millisecond,
			MinimumTTL:       1,
		},
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	lease, err := client.GrantLease(context.Background(), 2)
	if err != nil {
		t.Fatalf("grant lease: %v", err)
	}

	stream, err := client.KeepAlive(context.Background(), lease.ID)
	if err != nil {
		t.Fatalf("keepalive: %v", err)
	}
	t.Cleanup(func() {
		_ = stream.Stop()
	})

	internal, ok := stream.(*keepAliveStream)
	if !ok {
		t.Fatalf("unexpected stream type: %T", stream)
	}
	if internal.stopWaitTimeout != 250*time.Millisecond {
		t.Fatalf("unexpected stop wait timeout: %v", internal.stopWaitTimeout)
	}
}

func TestKeepAliveStopReturnsTimeoutWhenDoneDoesNotClose(t *testing.T) {
	t.Parallel()

	stream := &keepAliveStream{
		done:            make(chan struct{}),
		stopWaitTimeout: 20 * time.Millisecond,
		cancel:          noopCancel,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- stream.Stop()
	}()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		close(stream.done)
		t.Fatal("stop did not time out")
	}
}
