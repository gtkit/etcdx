package etcdx

import (
	"errors"
	"testing"
	"time"

	gtkitlogger "github.com/gtkit/logger"
)

func TestConfigValidateAndNormalizeRejectsEmptyEndpoints(t *testing.T) {
	t.Parallel()

	_, err := validateAndNormalizeConfig(Config{})
	if err == nil {
		t.Fatal("expected error for empty endpoints")
	}
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
}

func TestConfigValidateAndNormalizeAppliesDefaults(t *testing.T) {
	t.Parallel()

	cfg, err := validateAndNormalizeConfig(Config{
		Endpoints: []string{" 127.0.0.1:2379 ", "127.0.0.1:2379"},
		Namespace: "/prod//app/",
	})
	if err != nil {
		t.Fatalf("validate config: %v", err)
	}

	if len(cfg.Endpoints) != 1 || cfg.Endpoints[0] != "127.0.0.1:2379" {
		t.Fatalf("unexpected endpoints: %#v", cfg.Endpoints)
	}
	if cfg.Namespace != "/prod/app" {
		t.Fatalf("unexpected namespace: %q", cfg.Namespace)
	}
	if cfg.DialTimeout != 5*time.Second {
		t.Fatalf("unexpected dial timeout: %v", cfg.DialTimeout)
	}
	if cfg.RequestTimeout != 5*time.Second {
		t.Fatalf("unexpected request timeout: %v", cfg.RequestTimeout)
	}
	if cfg.AutoSyncInterval != 5*time.Minute {
		t.Fatalf("unexpected autosync interval: %v", cfg.AutoSyncInterval)
	}
	if cfg.Watch.BufferSize != 128 {
		t.Fatalf("unexpected watch buffer size: %d", cfg.Watch.BufferSize)
	}
	if cfg.Watch.ProgressNotify == nil || !*cfg.Watch.ProgressNotify {
		t.Fatal("expected watch progress notify default")
	}
	if cfg.Retry.MaxAttempts != 3 {
		t.Fatalf("unexpected retry max attempts: %d", cfg.Retry.MaxAttempts)
	}
	if cfg.Health.Timeout != 3*time.Second {
		t.Fatalf("unexpected health timeout: %v", cfg.Health.Timeout)
	}
	if cfg.Logger == nil {
		t.Fatal("expected default logger")
	}
}

func TestConfigValidateAndNormalizeRejectsInvalidTimeouts(t *testing.T) {
	t.Parallel()

	_, err := validateAndNormalizeConfig(Config{
		Endpoints:      []string{"127.0.0.1:2379"},
		DialTimeout:    -time.Second,
		RequestTimeout: time.Second,
	})
	if err == nil {
		t.Fatal("expected error for invalid dial timeout")
	}
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
}

func TestConfigValidateAndNormalizeKeepsWatchProgressNotifyDefaultWhenOnlyBufferSizeSet(t *testing.T) {
	t.Parallel()

	cfg, err := validateAndNormalizeConfig(Config{
		Endpoints: []string{"127.0.0.1:2379"},
		Watch: WatchConfig{
			BufferSize: 64,
		},
	})
	if err != nil {
		t.Fatalf("validate config: %v", err)
	}
	if cfg.Watch.ProgressNotify == nil || !*cfg.Watch.ProgressNotify {
		t.Fatal("expected watch progress notify default to remain enabled")
	}
}

func TestConfigValidateAndNormalizeAcceptsExternalLogger(t *testing.T) {
	t.Parallel()

	cfg, err := validateAndNormalizeConfig(Config{
		Endpoints: []string{"127.0.0.1:2379"},
		Logger:    gtkitlogger.Channel("etcdx"),
	})
	if err != nil {
		t.Fatalf("validate config: %v", err)
	}
	if cfg.Logger == nil {
		t.Fatal("expected external logger to be preserved")
	}
}

func TestNormalizeNamespace(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"":            "",
		"/":           "",
		"prod":        "/prod",
		"/prod/":      "/prod",
		"/prod//app/": "/prod/app",
	}

	for input, want := range tests {
		input := input
		want := want
		t.Run(input, func(t *testing.T) {
			t.Parallel()

			if got := normalizeNamespace(input); got != want {
				t.Fatalf("normalizeNamespace(%q) = %q, want %q", input, got, want)
			}
		})
	}
}
