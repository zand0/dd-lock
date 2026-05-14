package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	dlock "github.com/example/dd-lock"
	dredis "github.com/example/dd-lock/redis"
)

func main() {
	addr := "localhost:6379"
	if v := os.Getenv("REDIS_ADDR"); v != "" {
		addr = v
	}

	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	if err := client.Ping(context.Background()).Err(); err != nil {
		fmt.Fprintf(os.Stderr, "Redis connection failed (%s): %v\n", addr, err)
		os.Exit(1)
	}
	fmt.Printf("Connected to Redis at %s\n\n", addr)

	exampleLock(client)
	exampleTryLock(client)
	exampleWatchdog(client)
}

// exampleLock demonstrates a blocking lock acquire with context timeout.
func exampleLock(client redis.UniversalClient) {
	fmt.Println("=== Lock (blocking) ===")

	lock := dredis.New(client, "resource:order-1",
		dlock.WithTTL(10*time.Second),
		dlock.WithRetryInterval(200*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	fmt.Println("Acquiring lock...")
	if err := lock.Lock(ctx); err != nil {
		fmt.Printf("Failed to acquire lock: %v\n\n", err)
		return
	}
	defer lock.Close()

	fmt.Println("Lock acquired. Doing work...")
	time.Sleep(500 * time.Millisecond)

	if err := lock.Unlock(context.Background()); err != nil {
		fmt.Printf("Unlock failed: %v\n", err)
	} else {
		fmt.Println("Lock released.")
	}
	fmt.Println()
}

// exampleTryLock demonstrates non-blocking lock attempt.
func exampleTryLock(client redis.UniversalClient) {
	fmt.Println("=== TryLock (non-blocking) ===")

	lock1 := dredis.New(client, "resource:order-2", dlock.WithTTL(10*time.Second))
	lock2 := dredis.New(client, "resource:order-2", dlock.WithTTL(10*time.Second))

	ok, err := lock1.TryLock(context.Background())
	if err != nil {
		fmt.Printf("lock1 error: %v\n", err)
		return
	}
	fmt.Printf("lock1 TryLock: %v\n", ok)

	ok, err = lock2.TryLock(context.Background())
	if err != nil {
		fmt.Printf("lock2 error: %v\n", err)
		return
	}
	fmt.Printf("lock2 TryLock: %v (expected: false)\n", ok)

	lock1.Unlock(context.Background())
	fmt.Println()
}

// exampleWatchdog demonstrates automatic TTL renewal.
func exampleWatchdog(client redis.UniversalClient) {
	fmt.Println("=== Watchdog (auto-renewal) ===")

	lock := dredis.New(client, "resource:order-3",
		dlock.WithTTL(2*time.Second),
		dlock.WithAutoRenew(true),
	)

	if err := lock.Lock(context.Background()); err != nil {
		fmt.Printf("Lock failed: %v\n", err)
		return
	}
	defer lock.Close()

	fmt.Println("Lock acquired with 2s TTL. Simulating 5s work...")
	time.Sleep(5 * time.Second)

	fmt.Println("Work done. Lock was automatically renewed by watchdog.")

	if err := lock.Refresh(context.Background()); err != nil {
		fmt.Printf("Manual refresh: %v\n", err)
	} else {
		fmt.Println("Manual refresh also works.")
	}

	lock.Unlock(context.Background())
	fmt.Println()
}
