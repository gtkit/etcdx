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
	defaultHealthTimeout       = 3 * time.Second
	defaultDefragmentTimeout   = 2 * time.Minute
)

// Config 是 etcd 客户端的完整配置结构体，包含连接、认证、TLS、重试、监听等所有子配置。
type Config struct {
	// Endpoints 是 etcd 集群的端点地址列表。
	Endpoints []string
	// Username 是用于 etcd 认证的用户名。
	Username string
	// Password 是用于 etcd 认证的密码。
	Password string
	// TLS 是 TLS 安全连接配置，为 nil 时表示不启用 TLS。
	TLS *TLSConfig
	// DialTimeout 是建立连接的超时时间。
	DialTimeout time.Duration
	// RequestTimeout 是单次请求的超时时间。
	RequestTimeout time.Duration
	// AutoSyncInterval 是自动同步集群端点列表的时间间隔。
	AutoSyncInterval time.Duration
	// Namespace 是 etcd 键的命名空间前缀。
	Namespace string
	// Retry 是请求重试策略配置。
	Retry RetryConfig
	// Watch 是 Watch 监听配置。
	Watch WatchConfig
	// Lease 是租约相关配置。
	Lease LeaseConfig
	// Health 是健康检查配置。
	Health HealthConfig
	// Maintenance 是维护操作（如碎片整理）配置。
	Maintenance MaintenanceConfig
	// Logger 是日志记录器接口实例。
	Logger Logger
}

// TLSConfig 是 TLS 安全连接的配置结构体。
type TLSConfig struct {
	// CertFile 是客户端证书文件路径。
	CertFile string
	// KeyFile 是客户端私钥文件路径。
	KeyFile string
	// CAFile 是 CA 根证书文件路径。
	CAFile string
	// ServerName 是用于 TLS 验证的服务器名称。
	ServerName string
	// InsecureSkipVerify 为 true 时跳过 TLS 证书验证（不建议在生产环境中使用）。
	InsecureSkipVerify bool
}

// RetryConfig 是请求重试策略的配置结构体。
type RetryConfig struct {
	// MaxAttempts 是最大重试次数。
	MaxAttempts int
	// BackoffMin 是重试退避的最小等待时间。
	BackoffMin time.Duration
	// BackoffMax 是重试退避的最大等待时间。
	BackoffMax time.Duration
}

// WatchConfig 是 Watch 监听操作的配置结构体。
type WatchConfig struct {
	// BufferSize 是 Watch 事件通道的缓冲区大小。
	BufferSize int
	// ProgressNotify 控制是否启用 Watch 进度通知，为 nil 时默认启用。
	ProgressNotify *bool
}

// LeaseConfig 是租约相关操作的配置结构体。
type LeaseConfig struct {
	// KeepAliveTimeout 是租约续期的超时时间。
	KeepAliveTimeout time.Duration
	// MinimumTTL 是租约的最小生存时间（秒）。
	MinimumTTL int64
}

// HealthConfig 是健康检查的配置结构体。
type HealthConfig struct {
	// Timeout 是健康检查请求的超时时间。
	Timeout time.Duration
}

// MaintenanceConfig 是维护操作的配置结构体。
type MaintenanceConfig struct {
	// DefragmentTimeout 是碎片整理操作的超时时间。
	DefragmentTimeout time.Duration
}

// Logger 是日志记录器接口，定义了不同级别的日志输出方法。
type Logger interface {
	// Debug 输出调试级别的日志信息。
	Debug(msg string, fields ...Field)
	// Info 输出信息级别的日志信息。
	Info(msg string, fields ...Field)
	// Warn 输出警告级别的日志信息。
	Warn(msg string, fields ...Field)
	// Error 输出错误级别的日志信息。
	Error(msg string, fields ...Field)
}

// Field 是日志字段的类型别名，底层为 zap.Field。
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
	if cfg.Maintenance.DefragmentTimeout < 0 {
		return Config{}, fmt.Errorf("%w: defragment timeout must be positive", ErrInvalidConfig)
	}
	if err := validateTLSConfig(cfg.TLS); err != nil {
		return Config{}, err
	}
	if cfg.TLS != nil && cfg.TLS.InsecureSkipVerify {
		if cfg.Logger != nil {
			cfg.Logger.Warn("etcdx: TLS InsecureSkipVerify is enabled, this is insecure and should not be used in production")
		}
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

	if cfg.Watch.BufferSize == 0 {
		cfg.Watch.BufferSize = defaultWatchBufferSize
	}
	if cfg.Watch.ProgressNotify == nil {
		cfg.Watch.ProgressNotify = BoolPtr(true)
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
	if cfg.Maintenance.DefragmentTimeout == 0 {
		cfg.Maintenance.DefragmentTimeout = defaultDefragmentTimeout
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

	return out
}

// BoolPtr 将 bool 值转换为 *bool 指针，常用于可选布尔配置字段的赋值。
func BoolPtr(v bool) *bool { return &v }

func progressNotifyEnabled(cfg WatchConfig) bool {
	return cfg.ProgressNotify == nil || *cfg.ProgressNotify
}

func cloneConfig(cfg Config) Config {
	out := cfg
	out.Endpoints = slices.Clone(cfg.Endpoints)
	if cfg.TLS != nil {
		tlsCfg := *cfg.TLS
		out.TLS = &tlsCfg
	}
	if cfg.Watch.ProgressNotify != nil {
		out.Watch.ProgressNotify = BoolPtr(*cfg.Watch.ProgressNotify)
	}
	return out
}
