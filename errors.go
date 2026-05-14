package dlock

import "errors"

var (
	// ErrLockOccupied is returned when a lock is already held by another instance.
	ErrLockOccupied = errors.New("dlock: lock is occupied by another holder")

	// ErrLockNotHeld is returned when attempting to unlock or refresh a lock not held by this instance.
	ErrLockNotHeld = errors.New("dlock: lock is not held by this instance")

	// ErrContextCanceled is returned when the context is canceled or times out before acquiring the lock.
	ErrContextCanceled = errors.New("dlock: context canceled")

	// ErrClosed is returned when attempting to use a closed lock.
	ErrClosed = errors.New("dlock: lock is closed")
)
