package pool

import "errors"

var (
	// ErrPoolClosed is returned by Acquire and AcquireWithTTL after Close.
	ErrPoolClosed = errors.New("pool: closed")

	// ErrInvalidTTL is returned by AcquireWithTTL when ttl <= 0.
	ErrInvalidTTL = errors.New("pool: TTL must be positive")
)
