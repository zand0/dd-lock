package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	dlock "github.com/example/dd-lock"
)

var _ dlock.Locker = (*Lock)(nil)

// Lock is a Redis-based distributed lock implementation.
type Lock struct {
	client redis.UniversalClient
	key    string
	value  string
	opts   dlock.Options

	mu      sync.Mutex
	cancel  context.CancelFunc
	held    bool
	token   int64
}

// New creates a new Redis distributed lock.
func New(client redis.UniversalClient, key string, opts ...dlock.Option) *Lock {
	return &Lock{
		client: client,
		key:    key,
		value:  generateValue(),
		opts:   dlock.Apply(opts...),
	}
}

// Lock acquires the distributed lock, blocking until acquired or context is done.
func (l *Lock) Lock(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		ok, err := l.tryAcquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return dlock.ErrContextCanceled
			}
			return err
		}
		if ok {
			l.mu.Lock()
			l.held = true
			l.mu.Unlock()

			if l.opts.AutoRenew {
				l.startWatchdog()
			}
			return nil
		}

		select {
		case <-ctx.Done():
			return dlock.ErrContextCanceled
		case <-time.After(l.opts.RetryInterval):
		}
	}
}

// TryLock attempts to acquire the lock without blocking.
// Returns (true, nil) if acquired, (false, nil) if already held by another.
func (l *Lock) TryLock(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	ok, err := l.tryAcquire(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return false, dlock.ErrContextCanceled
		}
		return false, err
	}
	if ok {
		l.mu.Lock()
		l.held = true
		l.mu.Unlock()

		if l.opts.AutoRenew {
			l.startWatchdog()
		}
	}
	return ok, nil
}

// tryAcquire attempts to acquire the lock and generate a fencing token atomically.
func (l *Lock) tryAcquire(ctx context.Context) (bool, error) {
	fullKey := l.opts.KeyPrefix + l.key
	tokenKey := fullKey + ":token"
	ttlMs := l.opts.TTL.Milliseconds()

	result, err := l.client.Eval(ctx, acquireScript, []string{fullKey, tokenKey}, l.value, ttlMs).Result()
	if err != nil {
		return false, err
	}
	token, _ := result.(int64)
	if token > 0 {
		l.token = token
		return true, nil
	}
	return false, nil
}

// GetToken returns the fencing token from the last successful Lock or TryLock.
// Returns 0 if the lock has not been acquired.
// The token is a monotonically increasing integer scoped to the lock key.
func (l *Lock) GetToken() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.token
}

// Unlock releases the distributed lock.
// Returns ErrLockNotHeld if the lock is not held by this instance.
func (l *Lock) Unlock(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	l.mu.Lock()
	if !l.held {
		l.mu.Unlock()
		return dlock.ErrLockNotHeld
	}
	l.mu.Unlock()

	l.stopWatchdog()

	fullKey := l.opts.KeyPrefix + l.key
	result, err := l.client.Eval(ctx, unlockScript, []string{fullKey}, l.value).Result()
	if err != nil {
		return err
	}
	if n, _ := result.(int64); n == 0 {
		return dlock.ErrLockNotHeld
	}

	l.mu.Lock()
	l.held = false
	l.mu.Unlock()
	return nil
}

// Refresh extends the TTL of a held lock by the configured duration.
// Returns ErrLockNotHeld if the lock is not held by this instance.
func (l *Lock) Refresh(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	l.mu.Lock()
	if !l.held {
		l.mu.Unlock()
		return dlock.ErrLockNotHeld
	}
	l.mu.Unlock()

	fullKey := l.opts.KeyPrefix + l.key
	ttlMs := l.opts.TTL.Milliseconds()
	result, err := l.client.Eval(ctx, renewScript, []string{fullKey}, l.value, ttlMs).Result()
	if err != nil {
		if ctx.Err() != nil {
			return dlock.ErrContextCanceled
		}
		return err
	}
	if n, _ := result.(int64); n == 0 {
		return dlock.ErrLockNotHeld
	}
	return nil
}

// startWatchdog starts the auto-renewal goroutine.
func (l *Lock) startWatchdog() {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.cancel != nil {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	l.cancel = cancel

	interval := l.opts.TTL / 3
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				fullKey := l.opts.KeyPrefix + l.key
				ttlMs := l.opts.TTL.Milliseconds()
				l.client.Eval(ctx, renewScript, []string{fullKey}, l.value, ttlMs)
			}
		}
	}()
}

// stopWatchdog stops the auto-renewal goroutine.
func (l *Lock) stopWatchdog() {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.cancel != nil {
		l.cancel()
		l.cancel = nil
	}
}

// Close releases resources associated with the lock.
func (l *Lock) Close() error {
	l.stopWatchdog()

	l.mu.Lock()
	held := l.held
	l.mu.Unlock()

	if held {
		return l.Unlock(context.Background())
	}
	return nil
}

// generateValue creates a random unique value for lock ownership verification.
func generateValue() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
