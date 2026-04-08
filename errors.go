package etcdx

import "errors"

var (
	ErrClosed          = errors.New("etcdx: client closed")
	ErrInvalidConfig   = errors.New("etcdx: invalid config")
	ErrEmptyKey        = errors.New("etcdx: empty key")
	ErrEmptyValue      = errors.New("etcdx: empty value")
	ErrInvalidLeaseTTL = errors.New("etcdx: invalid lease ttl")
	ErrStopped         = errors.New("etcdx: stopped")
	ErrNoLeader        = errors.New("etcdx: no leader")
)
