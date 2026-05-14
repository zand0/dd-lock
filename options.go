package dlock

import (
	"context"
	"time"
)

// Options holds configuration for distributed lock instances.
type Options struct {
	// TTL is the time-to-live for a lock key in Redis.
	TTL time.Duration

	// KeyPrefix is prepended to all Redis keys.
	KeyPrefix string

	// RetryInterval is the wait time between lock acquisition attempts.
	RetryInterval time.Duration

	// AutoRenew enables automatic watchdog-based TTL extension.
	AutoRenew bool

	// Context provides a parent context for lock operations.
	Context context.Context
}

// DefaultOptions returns the default configuration.
func DefaultOptions() Options {
	return Options{
		TTL:           30 * time.Second,
		KeyPrefix:     "dlock:",
		RetryInterval: 100 * time.Millisecond,
		AutoRenew:     true,
		Context:       context.Background(),
	}
}

// Option is a functional option for configuring a lock.
type Option func(*Options)

// WithTTL sets the lock's time-to-live.
func WithTTL(d time.Duration) Option {
	return func(o *Options) {
		o.TTL = d
	}
}

// WithKeyPrefix sets the prefix for Redis keys.
func WithKeyPrefix(prefix string) Option {
	return func(o *Options) {
		o.KeyPrefix = prefix
	}
}

// WithRetryInterval sets the interval between lock acquisition retries.
func WithRetryInterval(d time.Duration) Option {
	return func(o *Options) {
		o.RetryInterval = d
	}
}

// WithAutoRenew enables or disables the watchdog auto-renewal mechanism.
func WithAutoRenew(enabled bool) Option {
	return func(o *Options) {
		o.AutoRenew = enabled
	}
}

// WithContext sets a parent context for lock operations.
func WithContext(ctx context.Context) Option {
	return func(o *Options) {
		o.Context = ctx
	}
}

// Apply combines the given options with defaults and returns the final configuration.
func Apply(opts ...Option) Options {
	o := DefaultOptions()
	for _, opt := range opts {
		opt(&o)
	}
	return o
}
