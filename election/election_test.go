package election

import (
	"context"
	"testing"
	"time"

	"github.com/gtkit/etcdx"
	"github.com/gtkit/etcdx/internal/testetcd"
)

func TestElectionCampaignAndObserve(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := etcdx.New(etcdx.Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	elector := New(client)
	leadership, err := elector.Campaign(context.Background(), "leaders/app", "node-1")
	if err != nil {
		t.Fatalf("campaign: %v", err)
	}
	t.Cleanup(func() {
		_ = leadership.Resign(context.Background())
	})

	observer, err := elector.Observe(context.Background(), "leaders/app")
	if err != nil {
		t.Fatalf("observe: %v", err)
	}
	t.Cleanup(func() {
		_ = observer.Stop()
	})

	event := readEvent(t, observer.C())
	if event.Value != "node-1" {
		t.Fatalf("unexpected leader value: %q", event.Value)
	}
	if leadership.Key() != "leaders/app" {
		t.Fatalf("unexpected leadership key: %q", leadership.Key())
	}
	if leadership.LeaseID() == 0 {
		t.Fatal("expected leadership lease id")
	}
}

func TestElectionResignReleasesLeadership(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := etcdx.New(etcdx.Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	elector := New(client)
	first, err := elector.Campaign(context.Background(), "leaders/app", "node-1")
	if err != nil {
		t.Fatalf("campaign first: %v", err)
	}

	leadershipCh := make(chan *Leadership, 1)
	errCh := make(chan error, 1)
	go func() {
		second, err := elector.Campaign(context.Background(), "leaders/app", "node-2")
		if err != nil {
			errCh <- err
			return
		}
		leadershipCh <- second
	}()

	select {
	case <-leadershipCh:
		t.Fatal("second leader acquired before first resigned")
	case err := <-errCh:
		t.Fatalf("second campaign failed: %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	if err := first.Resign(context.Background()); err != nil {
		t.Fatalf("resign first: %v", err)
	}

	select {
	case second := <-leadershipCh:
		t.Cleanup(func() {
			_ = second.Resign(context.Background())
		})
	case err := <-errCh:
		t.Fatalf("second campaign failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("second leader did not acquire after resign")
	}
}

func TestElectionCampaignSurvivesAcquireContextCancellation(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := etcdx.New(etcdx.Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	elector := New(client)
	campaignCtx, cancel := context.WithCancel(context.Background())
	first, err := elector.Campaign(campaignCtx, "leaders/stable", "node-1")
	if err != nil {
		t.Fatalf("campaign first: %v", err)
	}
	cancel()
	t.Cleanup(func() {
		_ = first.Resign(context.Background())
	})

	leadershipCh := make(chan *Leadership, 1)
	errCh := make(chan error, 1)
	go func() {
		second, err := elector.Campaign(context.Background(), "leaders/stable", "node-2")
		if err != nil {
			errCh <- err
			return
		}
		leadershipCh <- second
	}()

	select {
	case <-leadershipCh:
		t.Fatal("second leader acquired after campaign context cancellation")
	case err := <-errCh:
		t.Fatalf("second campaign failed: %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	if err := first.Resign(context.Background()); err != nil {
		t.Fatalf("resign first: %v", err)
	}

	select {
	case second := <-leadershipCh:
		t.Cleanup(func() {
			_ = second.Resign(context.Background())
		})
	case err := <-errCh:
		t.Fatalf("second campaign failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("second leader did not acquire after explicit resign")
	}
}

func readEvent(t testing.TB, ch <-chan Event) Event {
	t.Helper()

	select {
	case event, ok := <-ch:
		if !ok {
			t.Fatal("observer channel closed unexpectedly")
		}
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for event")
		return Event{}
	}
}
