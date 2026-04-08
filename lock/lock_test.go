package lock

import (
	"context"
	"testing"
	"time"

	"github.com/gtkit/etcdx"
	"github.com/gtkit/etcdx/internal/testetcd"
)

func TestLockAcquireAndUnlock(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := etcdx.New(etcdx.Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	locker := New(client)
	mutex, err := locker.Acquire(context.Background(), "jobs/one")
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if mutex.Key() != "jobs/one" {
		t.Fatalf("unexpected key: %q", mutex.Key())
	}
	if mutex.LeaseID() == 0 {
		t.Fatal("expected lease id")
	}

	if err := mutex.Unlock(context.Background()); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	if err := mutex.Unlock(context.Background()); err != nil {
		t.Fatalf("second unlock: %v", err)
	}
}

func TestLockMutualExclusion(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := etcdx.New(etcdx.Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	locker := New(client)
	first, err := locker.Acquire(context.Background(), "jobs/exclusive")
	if err != nil {
		t.Fatalf("acquire first: %v", err)
	}
	t.Cleanup(func() {
		_ = first.Unlock(context.Background())
	})

	acquired := make(chan *Mutex, 1)
	errCh := make(chan error, 1)
	go func() {
		second, err := locker.Acquire(context.Background(), "jobs/exclusive")
		if err != nil {
			errCh <- err
			return
		}
		acquired <- second
	}()

	select {
	case <-acquired:
		t.Fatal("second lock acquired before first unlock")
	case err := <-errCh:
		t.Fatalf("second acquire failed: %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	if err := first.Unlock(context.Background()); err != nil {
		t.Fatalf("unlock first: %v", err)
	}

	select {
	case second := <-acquired:
		t.Cleanup(func() {
			_ = second.Unlock(context.Background())
		})
	case err := <-errCh:
		t.Fatalf("second acquire failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("second lock did not acquire after release")
	}
}

func TestLockAcquireSurvivesAcquireContextCancellation(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := etcdx.New(etcdx.Config{Endpoints: []string{srv.Endpoint()}})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	locker := New(client)
	acquireCtx, cancel := context.WithCancel(context.Background())
	first, err := locker.Acquire(acquireCtx, "jobs/stable")
	if err != nil {
		t.Fatalf("acquire first: %v", err)
	}
	cancel()
	t.Cleanup(func() {
		_ = first.Unlock(context.Background())
	})

	acquired := make(chan *Mutex, 1)
	errCh := make(chan error, 1)
	go func() {
		second, err := locker.Acquire(context.Background(), "jobs/stable")
		if err != nil {
			errCh <- err
			return
		}
		acquired <- second
	}()

	select {
	case <-acquired:
		t.Fatal("second lock acquired after acquire context cancellation")
	case err := <-errCh:
		t.Fatalf("second acquire failed: %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	if err := first.Unlock(context.Background()); err != nil {
		t.Fatalf("unlock first: %v", err)
	}

	select {
	case second := <-acquired:
		t.Cleanup(func() {
			_ = second.Unlock(context.Background())
		})
	case err := <-errCh:
		t.Fatalf("second acquire failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("second lock did not acquire after explicit unlock")
	}
}
