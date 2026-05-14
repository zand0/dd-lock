// Package dlock provides a distributed lock interface for Redis.
package dlock

import "context"

// Locker is the core distributed lock interface.
// Implementations must be safe for concurrent use.
type Locker interface {
	// Lock acquires the distributed lock, blocking until acquired or context is done.
	Lock(ctx context.Context) error

	// TryLock attempts to acquire the lock without blocking.
	// Returns (true, nil) if acquired, (false, nil) if already held by another.
	TryLock(ctx context.Context) (bool, error)

	// Unlock releases the lock.
	// Returns ErrLockNotHeld if the lock is not held by this instance.
	Unlock(ctx context.Context) error

	// Refresh extends the TTL of a held lock by the configured duration.
	// Returns ErrLockNotHeld if the lock is not held by this instance.
	Refresh(ctx context.Context) error

	// Close releases resources associated with the lock (watchdog goroutines).
	Close() error
}
