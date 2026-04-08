package etcdx

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
	"unsafe"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestNewRejectsInvalidConfig(t *testing.T) {
	t.Parallel()

	_, err := New(Config{})
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
}

func TestClientCloseIsIdempotent(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	client := &Client{
		cfg:    Config{Endpoints: []string{"127.0.0.1:2379"}},
		ctx:    ctx,
		cancel: cancel,
	}

	if err := client.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}

	select {
	case <-ctx.Done():
	default:
		t.Fatal("expected client context to be canceled")
	}
}

func TestClientConfigReturnsDefensiveCopy(t *testing.T) {
	t.Parallel()

	client := &Client{
		cfg: Config{
			Endpoints: []string{"127.0.0.1:2379"},
			Namespace: "/prod",
		},
	}

	cfg := client.Config()
	cfg.Endpoints[0] = "mutated"
	cfg.Namespace = "/changed"

	got := client.Config()
	if got.Endpoints[0] != "127.0.0.1:2379" {
		t.Fatalf("endpoints mutated: %#v", got.Endpoints)
	}
	if got.Namespace != "/prod" {
		t.Fatalf("namespace mutated: %q", got.Namespace)
	}
}

func TestClientEnsureOpenOnClosedClient(t *testing.T) {
	t.Parallel()

	var client Client
	client.closed.Store(true)

	err := client.ensureOpen()
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestClientCloseLogsWithProvidedLogger(t *testing.T) {
	t.Parallel()

	core, logs := observer.New(zap.DebugLevel)
	ctx, cancel := context.WithCancel(context.Background())
	client := &Client{
		cfg: Config{
			Endpoints: []string{"127.0.0.1:2379"},
			Logger:    zap.New(core),
		},
		ctx:    ctx,
		cancel: cancel,
	}

	if err := client.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}

	entries := logs.All()
	if len(entries) == 0 {
		t.Fatal("expected close to emit a log entry")
	}
	if entries[0].Message != "etcdx client closed" {
		t.Fatalf("unexpected log message: %q", entries[0].Message)
	}
}

func TestNewAppliesRetryConfigToUnderlyingClient(t *testing.T) {
	t.Parallel()

	client, err := New(Config{
		Endpoints: []string{"127.0.0.1:2379"},
		Retry: RetryConfig{
			MaxAttempts: 5,
			BackoffMin:  100 * time.Millisecond,
			BackoffMax:  300 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	rawCfg := rawClientConfig(t, client.Raw())
	if rawCfg.MaxUnaryRetries != 4 {
		t.Fatalf("unexpected max unary retries: %d", rawCfg.MaxUnaryRetries)
	}
	if rawCfg.BackoffWaitBetween != 200*time.Millisecond {
		t.Fatalf("unexpected backoff wait: %v", rawCfg.BackoffWaitBetween)
	}
	if rawCfg.BackoffJitterFraction != 0.5 {
		t.Fatalf("unexpected backoff jitter: %v", rawCfg.BackoffJitterFraction)
	}
}

func rawClientConfig(t testing.TB, raw *clientv3.Client) clientv3.Config {
	t.Helper()

	value := reflect.ValueOf(raw).Elem().FieldByName("cfg")
	if !value.IsValid() {
		t.Fatal("clientv3.Client.cfg field not found")
	}

	ptr := reflect.NewAt(value.Type(), unsafe.Pointer(value.UnsafeAddr()))
	cfg, ok := ptr.Elem().Interface().(clientv3.Config)
	if !ok {
		t.Fatal("clientv3.Client.cfg has unexpected type")
	}
	return cfg
}
