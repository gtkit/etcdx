package etcdx

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

type Client struct {
	cfg       Config
	raw       *clientv3.Client
	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	asyncMu   sync.Mutex
	wg        sync.WaitGroup
	closed    atomic.Bool
}

var noopCancel = func() {}

func New(cfg Config, opts ...Option) (*Client, error) {
	cfg, err := validateAndNormalizeConfig(cfg)
	if err != nil {
		return nil, err
	}

	var applied newOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&applied)
		}
	}
	if applied.logger != nil {
		cfg.Logger = applied.logger
	}

	tlsCfg, err := cfg.TLS.load()
	if err != nil {
		return nil, err
	}
	maxUnaryRetries, backoffWaitBetween, backoffJitterFraction := retrySettings(cfg.Retry)

	raw, err := clientv3.New(clientv3.Config{
		Endpoints:             cfg.Endpoints,
		Username:              cfg.Username,
		Password:              cfg.Password,
		TLS:                   tlsCfg,
		DialTimeout:           cfg.DialTimeout,
		AutoSyncInterval:      cfg.AutoSyncInterval,
		Logger:                toZapLogger(cfg.Logger),
		MaxUnaryRetries:       maxUnaryRetries,
		BackoffWaitBetween:    backoffWaitBetween,
		BackoffJitterFraction: backoffJitterFraction,
	})
	if err != nil {
		return nil, fmt.Errorf("etcdx: create client: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Client{
		cfg:    cfg,
		raw:    raw,
		ctx:    ctx,
		cancel: cancel,
	}, nil
}

func (c *Client) Close() error {
	if c == nil {
		return nil
	}

	var err error
	c.closeOnce.Do(func() {
		c.asyncMu.Lock()
		c.closed.Store(true)
		if c.cancel != nil {
			c.cancel()
		}
		if c.raw != nil {
			err = c.raw.Close()
		}
		c.logDebug("etcdx client closed", zap.Int("endpoint_count", len(c.cfg.Endpoints)))
		c.asyncMu.Unlock()
		c.wg.Wait()
	})
	return err
}

func (c *Client) Raw() *clientv3.Client {
	if c == nil {
		return nil
	}
	return c.raw
}

func (c *Client) Config() Config {
	if c == nil {
		return Config{}
	}
	return cloneConfig(c.cfg)
}

func (c *Client) ensureOpen() error {
	if c == nil || c.closed.Load() {
		return ErrClosed
	}
	return nil
}

func (c *Client) withRequestTimeout(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok || c.cfg.RequestTimeout <= 0 {
		return ctx, noopCancel, nil
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	return reqCtx, cancel, nil
}

func (c *Client) beginAsyncOp() error {
	c.asyncMu.Lock()
	defer c.asyncMu.Unlock()
	if err := c.ensureOpen(); err != nil {
		return err
	}
	c.wg.Add(1)
	return nil
}

func (c *Client) logDebug(msg string, fields ...Field) {
	if c == nil || c.cfg.Logger == nil {
		return
	}
	c.cfg.Logger.Debug(msg, fields...)
}

func (c *Client) logWarn(msg string, fields ...Field) {
	if c == nil || c.cfg.Logger == nil {
		return
	}
	c.cfg.Logger.Warn(msg, fields...)
}

type zapLoggerProvider interface {
	Zap() *zap.Logger
}

func toZapLogger(logger Logger) *zap.Logger {
	switch l := any(logger).(type) {
	case nil:
		return nil
	case *zap.Logger:
		return l
	case zapLoggerProvider:
		return l.Zap()
	default:
		return nil
	}
}

func retrySettings(cfg RetryConfig) (uint, time.Duration, float64) {
	maxUnaryRetries := uint(0)
	if cfg.MaxAttempts > 1 {
		maxUnaryRetries = uint(cfg.MaxAttempts - 1)
	}

	waitBetween := cfg.BackoffMin
	jitterFraction := 0.0

	switch {
	case cfg.BackoffMin > 0 && cfg.BackoffMax > cfg.BackoffMin:
		waitBetween = (cfg.BackoffMin + cfg.BackoffMax) / 2
		jitterFraction = float64(cfg.BackoffMax-cfg.BackoffMin) / float64(cfg.BackoffMax+cfg.BackoffMin)
	case cfg.BackoffMin == 0 && cfg.BackoffMax > 0:
		waitBetween = cfg.BackoffMax
	}

	return maxUnaryRetries, waitBetween, jitterFraction
}
