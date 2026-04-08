package etcdx

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gtkit/etcdx/internal/testetcd"
)

func TestWatchReceivesUpdates(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/watch",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	stream, err := client.WatchPrefix(context.Background(), "items/", WithWatchCreatedNotify())
	if err != nil {
		t.Fatalf("watch prefix: %v", err)
	}
	t.Cleanup(func() {
		_ = stream.Stop()
	})

	created := readWatchEvent(t, stream.C())
	if !created.Created {
		t.Fatalf("expected created event, got %#v", created)
	}

	if _, err := client.Put(context.Background(), "items/a", "value"); err != nil {
		t.Fatalf("put: %v", err)
	}

	event := readWatchEvent(t, stream.C())
	if event.Type != WatchEventTypePut {
		t.Fatalf("unexpected event type: %v", event.Type)
	}
	if string(event.KV.Key) != "items/a" {
		t.Fatalf("unexpected key: %q", string(event.KV.Key))
	}
	if string(event.KV.Value) != "value" {
		t.Fatalf("unexpected value: %q", string(event.KV.Value))
	}
}

func TestWatchStopClosesChannels(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/watch-stop",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	stream, err := client.Watch(context.Background(), "items/a")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	if err := stream.Stop(); err != nil {
		t.Fatalf("stop watch: %v", err)
	}

	select {
	case <-stream.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("watch did not stop in time")
	}

	select {
	case _, ok := <-stream.C():
		if ok {
			t.Fatal("expected watch channel to be closed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("watch channel did not close in time")
	}
}

func TestClientCloseStopsActiveWatch(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/watch-close",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	stream, err := client.Watch(context.Background(), "items/a", WithWatchCreatedNotify())
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	created := readWatchEvent(t, stream.C())
	if !created.Created {
		t.Fatalf("expected created event, got %#v", created)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}

	select {
	case <-stream.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("watch did not stop after client close")
	}

	if err := stream.Err(); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func readWatchEvent(t testing.TB, ch <-chan WatchEvent) WatchEvent {
	t.Helper()

	select {
	case event, ok := <-ch:
		if !ok {
			t.Fatal("watch channel closed unexpectedly")
		}
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for watch event")
		return WatchEvent{}
	}
}
