package etcdx

import "errors"

var (
	// ErrClosed 表示客户端已关闭，不能再执行操作。
	ErrClosed = errors.New("etcdx: client closed")
	// ErrInvalidConfig 表示配置项校验未通过。
	ErrInvalidConfig = errors.New("etcdx: invalid config")
	// ErrEmptyKey 表示传入的 key 为空字符串。
	ErrEmptyKey = errors.New("etcdx: empty key")
	// ErrEmptyValue 表示传入的 value 为空字符串。
	ErrEmptyValue = errors.New("etcdx: empty value")
	// ErrInvalidLeaseTTL 表示租约 TTL 不满足最小值要求。
	ErrInvalidLeaseTTL = errors.New("etcdx: invalid lease ttl")
	// ErrStopped 表示流（Watch / KeepAlive）被意外终止。
	ErrStopped = errors.New("etcdx: stopped")
	// ErrNoLeader 表示集群当前没有 leader。
	ErrNoLeader = errors.New("etcdx: no leader")
)
