package redis

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	dlock "github.com/example/dd-lock"
)

func setup(t *testing.T) (*miniredis.Miniredis, *Lock) {
	t.Helper()
	mr := miniredis.NewMiniRedis()
	if err := mr.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mr.Close)

	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { client.Close() })

	lock := New(client, "test-resource",
		dlock.WithTTL(1*time.Second),
		dlock.WithRetryInterval(50*time.Millisecond),
		dlock.WithAutoRenew(false),
	)
	return mr, lock
}

func TestLock_Success(t *testing.T) {
	_, lock := setup(t)
	ctx := context.Background()

	err := lock.Lock(ctx)
	if err != nil {
		t.Fatalf("expected Lock to succeed, got %v", err)
	}
	if !lock.held {
		t.Fatal("expected lock.held to be true after Lock")
	}
}

func TestLock_Timeout(t *testing.T) {
	mr, lock1 := setup(t)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	// Acquire the lock with another connection first.
	client2 := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer client2.Close()
	lock2 := New(client2, "test-resource",
		dlock.WithTTL(5*time.Second),
		dlock.WithAutoRenew(false),
	)

	if err := lock2.Lock(context.Background()); err != nil {
		t.Fatalf("lock2 should acquire first: %v", err)
	}

	// Now lock1 should time out waiting.
	err := lock1.Lock(ctx)
	if err != dlock.ErrContextCanceled {
		t.Fatalf("expected ErrContextCanceled, got %v", err)
	}
}

func TestLock_ContextAlreadyCanceled(t *testing.T) {
	_, lock := setup(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := lock.Lock(ctx)
	if err != dlock.ErrContextCanceled {
		t.Fatalf("expected ErrContextCanceled, got %v", err)
	}
}

func TestTryLock_Success(t *testing.T) {
	_, lock := setup(t)

	ok, err := lock.TryLock(context.Background())
	if err != nil {
		t.Fatalf("expected TryLock to succeed, got %v", err)
	}
	if !ok {
		t.Fatal("expected TryLock to return true")
	}
	if !lock.held {
		t.Fatal("expected lock.held to be true")
	}
}

func TestTryLock_Occupied(t *testing.T) {
	mr, lock1 := setup(t)

	client2 := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer client2.Close()
	lock2 := New(client2, "test-resource",
		dlock.WithTTL(5*time.Second),
		dlock.WithAutoRenew(false),
	)

	if err := lock2.Lock(context.Background()); err != nil {
		t.Fatalf("lock2 should acquire first: %v", err)
	}

	ok, err := lock1.TryLock(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Fatal("expected TryLock to return false when lock is occupied")
	}
}

func TestLock_ReentrantBlocked(t *testing.T) {
	_, lock := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	if err := lock.Lock(context.Background()); err != nil {
		t.Fatalf("first Lock should succeed: %v", err)
	}

	// Same lock instance attempting to acquire again should block (no reentrancy).
	err := lock.Lock(ctx)
	if err != dlock.ErrContextCanceled {
		t.Fatalf("expected ErrContextCanceled for reentrant attempt, got %v", err)
	}
}

func TestUnlock_Success(t *testing.T) {
	mr, lock := setup(t)

	if err := lock.Lock(context.Background()); err != nil {
		t.Fatalf("Lock should succeed: %v", err)
	}

	if err := lock.Unlock(context.Background()); err != nil {
		t.Fatalf("Unlock should succeed: %v", err)
	}
	if lock.held {
		t.Fatal("expected lock.held to be false after Unlock")
	}

	// Verify another instance can acquire the lock.
	client2 := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer client2.Close()
	lock2 := New(client2, "test-resource", dlock.WithAutoRenew(false))
	if err := lock2.Lock(context.Background()); err != nil {
		t.Fatalf("another instance should acquire after unlock: %v", err)
	}
}

func TestUnlock_NotHeld(t *testing.T) {
	_, lock := setup(t)

	err := lock.Unlock(context.Background())
	if err != dlock.ErrLockNotHeld {
		t.Fatalf("expected ErrLockNotHeld, got %v", err)
	}
}

func TestUnlock_DoubleUnlock(t *testing.T) {
	_, lock := setup(t)

	if err := lock.Lock(context.Background()); err != nil {
		t.Fatalf("Lock should succeed: %v", err)
	}
	if err := lock.Unlock(context.Background()); err != nil {
		t.Fatalf("first Unlock should succeed: %v", err)
	}

	err := lock.Unlock(context.Background())
	if err != dlock.ErrLockNotHeld {
		t.Fatalf("expected ErrLockNotHeld on double unlock, got %v", err)
	}
}

func TestUnlock_WrongOwner(t *testing.T) {
	mr, lock1 := setup(t)

	if err := lock1.Lock(context.Background()); err != nil {
		t.Fatalf("lock1 Lock should succeed: %v", err)
	}

	// Manually delete the key, then have lock2 acquire it.
	// lock1's Unlock should then fail because its value no longer matches.
	mr.FastForward(2 * time.Second) // let lock1's key expire
	client2 := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer client2.Close()
	lock2 := New(client2, "test-resource", dlock.WithTTL(1*time.Second), dlock.WithAutoRenew(false))
	if err := lock2.Lock(context.Background()); err != nil {
		t.Fatalf("lock2 Lock should succeed: %v", err)
	}

	err := lock1.Unlock(context.Background())
	if err != dlock.ErrLockNotHeld {
		t.Fatalf("expected ErrLockNotHeld for wrong owner unlock, got %v", err)
	}
}

func TestWatchdog_StartsAndStops(t *testing.T) {
	_, lock := setup(t)
	lock.opts.TTL = 300 * time.Millisecond
	lock.opts.AutoRenew = true

	if err := lock.Lock(context.Background()); err != nil {
		t.Fatalf("Lock should succeed: %v", err)
	}

	lock.mu.Lock()
	if lock.cancel == nil {
		lock.mu.Unlock()
		t.Fatal("expected watchdog to start after Lock")
	}
	lock.mu.Unlock()

	lock.Close()

	lock.mu.Lock()
	if lock.cancel != nil {
		lock.mu.Unlock()
		t.Fatal("expected watchdog to stop after Close")
	}
	lock.mu.Unlock()
}

func TestWatchdog_KeepsAlive(t *testing.T) {
	mr, lock := setup(t)
	lock.opts.TTL = 100 * time.Millisecond
	lock.opts.AutoRenew = true

	if err := lock.Lock(context.Background()); err != nil {
		t.Fatalf("Lock should succeed: %v", err)
	}

	// Wait past TTL. Without watchdog, key would expire at ~100ms.
	// Watchdog renews every TTL/3 = ~33ms, so key should stay alive.
	time.Sleep(300 * time.Millisecond)

	fullKey := lock.opts.KeyPrefix + lock.key
	if !mr.Exists(fullKey) {
		t.Fatal("expected key to exist after watchdog renewal")
	}

	lock.Close()
}

func TestClose_ReleasesLock(t *testing.T) {
	mr, lock := setup(t)
	lock.opts.AutoRenew = true

	if err := lock.Lock(context.Background()); err != nil {
		t.Fatalf("Lock should succeed: %v", err)
	}

	if err := lock.Close(); err != nil {
		t.Fatalf("Close should succeed: %v", err)
	}

	if lock.held {
		t.Fatal("expected lock.held to be false after Close")
	}

	// Verify another instance can acquire.
	client2 := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer client2.Close()
	lock2 := New(client2, "test-resource", dlock.WithAutoRenew(false))
	if err := lock2.Lock(context.Background()); err != nil {
		t.Fatalf("another instance should acquire after Close: %v", err)
	}
}

func TestRefresh_Success(t *testing.T) {
	mr, lock := setup(t)
	lock.opts.TTL = 200 * time.Millisecond

	if err := lock.Lock(context.Background()); err != nil {
		t.Fatalf("Lock should succeed: %v", err)
	}

	// Advance near TTL, then refresh.
	mr.FastForward(150 * time.Millisecond)

	if err := lock.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh should succeed: %v", err)
	}

	// After refresh, key TTL is reset. Advance to where original TTL would expire.
	mr.FastForward(100 * time.Millisecond)
	fullKey := lock.opts.KeyPrefix + lock.key
	if !mr.Exists(fullKey) {
		t.Fatal("expected key to exist after manual refresh")
	}
}

func TestRefresh_NotHeld(t *testing.T) {
	_, lock := setup(t)

	err := lock.Refresh(context.Background())
	if err != dlock.ErrLockNotHeld {
		t.Fatalf("expected ErrLockNotHeld, got %v", err)
	}
}

func TestRefresh_AfterExpiry(t *testing.T) {
	mr, lock := setup(t)
	lock.opts.TTL = 50 * time.Millisecond

	if err := lock.Lock(context.Background()); err != nil {
		t.Fatalf("Lock should succeed: %v", err)
	}

	// Let the key expire.
	mr.FastForward(100 * time.Millisecond)

	err := lock.Refresh(context.Background())
	if err != dlock.ErrLockNotHeld {
		t.Fatalf("expected ErrLockNotHeld after expiry, got %v", err)
	}
}

func TestConcurrentLock_MutualExclusion(t *testing.T) {
	mr, _ := setup(t)

	const goroutines = 20
	var counter int32
	var maxConcurrent int32

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()

			client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
			defer client.Close()

			lock := New(client, "concurrent-resource",
				dlock.WithTTL(5*time.Second),
				dlock.WithRetryInterval(10*time.Millisecond),
				dlock.WithAutoRenew(false),
			)

			if err := lock.Lock(context.Background()); err != nil {
				return
			}
			defer func() { _ = lock.Unlock(context.Background()) }()

			cur := atomic.AddInt32(&counter, 1)

			for {
				old := atomic.LoadInt32(&maxConcurrent)
				if cur <= old {
					break
				}
				if atomic.CompareAndSwapInt32(&maxConcurrent, old, cur) {
					break
				}
			}

			time.Sleep(5 * time.Millisecond)

			atomic.AddInt32(&counter, -1)
		}()
	}

	wg.Wait()

	if maxConcurrent != 1 {
		t.Errorf("expected max 1 concurrent holder, got %d", maxConcurrent)
	}
}

func TestConcurrentTryLock_OnlyOneSucceeds(t *testing.T) {
	mr, _ := setup(t)

	const goroutines = 20
	var successCount int32
	start := make(chan struct{})
	var done sync.WaitGroup
	done.Add(goroutines)

	var outer sync.WaitGroup
	outer.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer outer.Done()

			client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
			defer client.Close()

			lock := New(client, "trylock-resource",
				dlock.WithTTL(5*time.Second),
				dlock.WithAutoRenew(false),
			)

			<-start

			ok, err := lock.TryLock(context.Background())
			if err != nil {
				done.Done()
				return
			}
			if ok {
				atomic.AddInt32(&successCount, 1)
			}
			done.Done()

			// Keep lock held until all goroutines have attempted TryLock.
			done.Wait()
			_ = lock.Unlock(context.Background())
		}()
	}

	close(start)
	outer.Wait()

	if successCount != 1 {
		t.Errorf("expected exactly 1 TryLock to succeed, got %d", successCount)
	}
}

func TestFencingToken_Monotonic(t *testing.T) {
	mr, lock1 := setup(t)

	if err := lock1.Lock(context.Background()); err != nil {
		t.Fatalf("lock1 Lock: %v", err)
	}
	tok1 := lock1.GetToken()
	if tok1 == 0 {
		t.Fatal("expected non-zero token after Lock")
	}
	_ = lock1.Unlock(context.Background())

	// Same instance re-acquires — token increments.
	if err := lock1.Lock(context.Background()); err != nil {
		t.Fatalf("lock1 second Lock: %v", err)
	}
	tok2 := lock1.GetToken()
	if tok2 <= tok1 {
		t.Errorf("token should increase: %d -> %d", tok1, tok2)
	}
	lock1.Close()

	// Different instance acquires — token still increments.
	client2 := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer client2.Close()
	lock2 := New(client2, "test-resource",
		dlock.WithTTL(1*time.Second),
		dlock.WithAutoRenew(false),
	)
	if err := lock2.Lock(context.Background()); err != nil {
		t.Fatalf("lock2 Lock: %v", err)
	}
	tok3 := lock2.GetToken()
	if tok3 <= tok2 {
		t.Errorf("token should increase across instances: %d -> %d", tok2, tok3)
	}
	lock2.Close()

	// Token is 0 before any acquire.
	lock3 := New(client2, "another-resource", dlock.WithAutoRenew(false))
	if tok := lock3.GetToken(); tok != 0 {
		t.Errorf("expected 0 token before acquire, got %d", tok)
	}
}
