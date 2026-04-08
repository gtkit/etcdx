package etcdx

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"go.uber.org/zap"
)

const (
	defaultDialTimeout      = 5 * time.Second
	defaultRequestTimeout   = 5 * time.Second
	defaultAutoSyncInterval = 5 * time.Minute
	defaultWatchBufferSize  = 128
	defaultRetryMaxAttempts = 3
	defaultRetryBackoffMin  = 50 * time.Millisecond
	defaultRetryBackoffMax  = time.Second
	defaultKeepAliveTimeout = 5 * time.Second
	defaultMinimumLeaseTTL  = 1
	defaultHealthTimeout    = 3 * time.Second
)

type Config struct {
	Endpoints        []string
	Username         string
	Password         string
	TLS              *TLSConfig
	DialTimeout      time.Duration
	RequestTimeout   time.Duration
	AutoSyncInterval time.Duration
	Namespace        string
	Retry            RetryConfig
	Watch            WatchConfig
	Lease            LeaseConfig
	Health           HealthConfig
	Logger           Logger
}

type TLSConfig struct {
	CertFile           string
	KeyFile            string
	CAFile             string
	ServerName         string
	InsecureSkipVerify bool
}

type RetryConfig struct {
	MaxAttempts int
	BackoffMin  time.Duration
	BackoffMax  time.Duration
}

type WatchConfig struct {
	BufferSize     int
	ProgressNotify bool
}

type LeaseConfig struct {
	KeepAliveTimeout time.Duration
	MinimumTTL       int64
}

type HealthConfig struct {
	Timeout time.Duration
}

type Logger interface {
	Debug(msg string, fields ...Field)
	Info(msg string, fields ...Field)
	Warn(msg string, fields ...Field)
	Error(msg string, fields ...Field)
}

type Field = zap.Field

type nopLogger struct{}

func (nopLogger) Debug(string, ...Field) {}
func (nopLogger) Info(string, ...Field)  {}
func (nopLogger) Warn(string, ...Field)  {}
func (nopLogger) Error(string, ...Field) {}

func validateAndNormalizeConfig(cfg Config) (Config, error) {
	cfg.Endpoints = normalizeEndpoints(cfg.Endpoints)
	if len(cfg.Endpoints) == 0 {
		return Config{}, fmt.Errorf("%w: endpoints must not be empty", ErrInvalidConfig)
	}

	if cfg.DialTimeout < 0 {
		return Config{}, fmt.Errorf("%w: dial timeout must be positive", ErrInvalidConfig)
	}
	if cfg.RequestTimeout < 0 {
		return Config{}, fmt.Errorf("%w: request timeout must be positive", ErrInvalidConfig)
	}
	if cfg.AutoSyncInterval < 0 {
		return Config{}, fmt.Errorf("%w: autosync interval must be positive", ErrInvalidConfig)
	}
	if cfg.Watch.BufferSize < 0 {
		return Config{}, fmt.Errorf("%w: watch buffer size must be positive", ErrInvalidConfig)
	}
	if cfg.Retry.MaxAttempts < 0 {
		return Config{}, fmt.Errorf("%w: retry max attempts must be positive", ErrInvalidConfig)
	}
	if cfg.Retry.BackoffMin < 0 || cfg.Retry.BackoffMax < 0 {
		return Config{}, fmt.Errorf("%w: retry backoff must be positive", ErrInvalidConfig)
	}
	if cfg.Lease.KeepAliveTimeout < 0 {
		return Config{}, fmt.Errorf("%w: lease keepalive timeout must be positive", ErrInvalidConfig)
	}
	if cfg.Lease.MinimumTTL < 0 {
		return Config{}, fmt.Errorf("%w: minimum ttl must be positive", ErrInvalidConfig)
	}
	if cfg.Health.Timeout < 0 {
		return Config{}, fmt.Errorf("%w: health timeout must be positive", ErrInvalidConfig)
	}
	if err := validateTLSConfig(cfg.TLS); err != nil {
		return Config{}, err
	}

	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = defaultDialTimeout
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = defaultRequestTimeout
	}
	if cfg.AutoSyncInterval == 0 {
		cfg.AutoSyncInterval = defaultAutoSyncInterval
	}

	cfg.Namespace = normalizeNamespace(cfg.Namespace)

	if cfg.Retry.MaxAttempts == 0 {
		cfg.Retry.MaxAttempts = defaultRetryMaxAttempts
	}
	if cfg.Retry.BackoffMin == 0 {
		cfg.Retry.BackoffMin = defaultRetryBackoffMin
	}
	if cfg.Retry.BackoffMax == 0 {
		cfg.Retry.BackoffMax = defaultRetryBackoffMax
	}
	if cfg.Retry.BackoffMax < cfg.Retry.BackoffMin {
		return Config{}, fmt.Errorf("%w: retry backoff max must be >= min", ErrInvalidConfig)
	}

	watchWasZero := cfg.Watch == (WatchConfig{})
	if cfg.Watch.BufferSize == 0 {
		cfg.Watch.BufferSize = defaultWatchBufferSize
	}
	if watchWasZero || !cfg.Watch.ProgressNotify {
		cfg.Watch.ProgressNotify = true
	}

	if cfg.Lease.KeepAliveTimeout == 0 {
		cfg.Lease.KeepAliveTimeout = defaultKeepAliveTimeout
	}
	if cfg.Lease.MinimumTTL == 0 {
		cfg.Lease.MinimumTTL = defaultMinimumLeaseTTL
	}

	if cfg.Health.Timeout == 0 {
		cfg.Health.Timeout = defaultHealthTimeout
	}

	if cfg.Logger == nil {
		cfg.Logger = nopLogger{}
	}

	return cfg, nil
}

func validateTLSConfig(cfg *TLSConfig) error {
	if cfg == nil {
		return nil
	}

	hasCert := strings.TrimSpace(cfg.CertFile) != ""
	hasKey := strings.TrimSpace(cfg.KeyFile) != ""
	if hasCert != hasKey {
		return fmt.Errorf("%w: cert and key files must be provided together", ErrInvalidConfig)
	}

	return nil
}

func (cfg *TLSConfig) load() (*tls.Config, error) {
	if cfg == nil {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         strings.TrimSpace(cfg.ServerName),
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}

	if strings.TrimSpace(cfg.CAFile) != "" {
		caData, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("%w: read ca file: %v", ErrInvalidConfig, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caData) {
			return nil, fmt.Errorf("%w: append ca file", ErrInvalidConfig)
		}
		tlsCfg.RootCAs = pool
	}

	if strings.TrimSpace(cfg.CertFile) != "" || strings.TrimSpace(cfg.KeyFile) != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("%w: load client cert: %v", ErrInvalidConfig, err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}

func normalizeEndpoints(endpoints []string) []string {
	if len(endpoints) == 0 {
		return nil
	}

	seen := make(map[string]struct{}, len(endpoints))
	out := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		endpoint = strings.TrimSpace(endpoint)
		if endpoint == "" {
			continue
		}
		if _, ok := seen[endpoint]; ok {
			continue
		}
		seen[endpoint] = struct{}{}
		out = append(out, endpoint)
	}

	slices.Sort(out)
	return out
}

func cloneConfig(cfg Config) Config {
	out := cfg
	out.Endpoints = slices.Clone(cfg.Endpoints)
	if cfg.TLS != nil {
		tlsCfg := *cfg.TLS
		out.TLS = &tlsCfg
	}
	return out
}
