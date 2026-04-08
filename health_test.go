package etcdx

import (
	"context"
	"testing"

	"github.com/gtkit/etcdx/internal/testetcd"
)

func TestStatusAndHealth(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	status, err := client.Status(context.Background(), srv.Endpoint())
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if status.Endpoint != srv.Endpoint() {
		t.Fatalf("unexpected endpoint: %q", status.Endpoint)
	}
	if status.Version == "" {
		t.Fatal("expected version")
	}

	health, err := client.Health(context.Background())
	if err != nil {
		t.Fatalf("health: %v", err)
	}
	if !health.Healthy {
		t.Fatalf("expected healthy result: %#v", health)
	}
	if len(health.Endpoints) != 1 {
		t.Fatalf("unexpected health endpoints: %d", len(health.Endpoints))
	}
	if !health.Endpoints[0].Healthy {
		t.Fatalf("expected healthy endpoint: %#v", health.Endpoints[0])
	}
}

func TestCompactAndDefragment(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	put, err := client.Put(context.Background(), "compact/item", "value")
	if err != nil {
		t.Fatalf("put: %v", err)
	}

	if err := client.Compact(context.Background(), put.Revision); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := client.Defragment(context.Background(), srv.Endpoint()); err != nil {
		t.Fatalf("defragment: %v", err)
	}
}
