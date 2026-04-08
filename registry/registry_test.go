package registry

import (
	"context"
	"testing"
	"time"

	"github.com/gtkit/etcdx"
	"github.com/gtkit/etcdx/internal/testetcd"
)

func TestRegistryValidateService(t *testing.T) {
	t.Parallel()

	registry := New(nil)
	_, err := registry.Register(context.Background(), Service{})
	if err == nil {
		t.Fatal("expected validation error")
	}
}

func TestRegistryRegisterDiscoverAndDeregister(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := etcdx.New(etcdx.Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	registry := New(client)
	service := Service{
		Name:     "api",
		ID:       "node-1",
		Address:  "127.0.0.1:8080",
		Version:  "v1",
		Weight:   10,
		Tags:     []string{"blue"},
		Metadata: map[string]string{"zone": "a"},
		Status:   "passing",
	}

	registration, err := registry.Register(context.Background(), service)
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	instances, err := registry.Discover(context.Background(), "api")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("unexpected instance count: %d", len(instances))
	}
	if instances[0].ID != service.ID {
		t.Fatalf("unexpected service id: %q", instances[0].ID)
	}
	if instances[0].Metadata["zone"] != "a" {
		t.Fatalf("unexpected metadata: %#v", instances[0].Metadata)
	}

	if err := registration.Deregister(context.Background()); err != nil {
		t.Fatalf("deregister: %v", err)
	}
	if err := registration.Deregister(context.Background()); err != nil {
		t.Fatalf("second deregister: %v", err)
	}

	instances, err = registry.Discover(context.Background(), "api")
	if err != nil {
		t.Fatalf("discover after deregister: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected no instances, got %d", len(instances))
	}
}

func TestRegistryWatchEmitsUpsertAndDelete(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := etcdx.New(etcdx.Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	registry := New(client)
	stream, err := registry.Watch(context.Background(), "api")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	t.Cleanup(func() {
		_ = stream.Stop()
	})

	registration, err := registry.Register(context.Background(), Service{
		Name:    "api",
		ID:      "node-1",
		Address: "127.0.0.1:8080",
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	upsert := readEvent(t, stream.C())
	if upsert.Type != EventTypeUpsert {
		t.Fatalf("unexpected event type: %v", upsert.Type)
	}
	if upsert.Service.ID != "node-1" {
		t.Fatalf("unexpected service id: %q", upsert.Service.ID)
	}

	if err := registration.Deregister(context.Background()); err != nil {
		t.Fatalf("deregister: %v", err)
	}

	deleted := readEvent(t, stream.C())
	if deleted.Type != EventTypeDelete {
		t.Fatalf("unexpected event type: %v", deleted.Type)
	}
	if deleted.Service.ID != "node-1" {
		t.Fatalf("unexpected deleted service id: %q", deleted.Service.ID)
	}
}

func readEvent(t testing.TB, ch <-chan Event) Event {
	t.Helper()

	select {
	case event, ok := <-ch:
		if !ok {
			t.Fatal("watch channel closed unexpectedly")
		}
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for watch event")
		return Event{}
	}
}
