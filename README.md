# dd-lock

[![Go Reference](https://pkg.go.dev/badge/github.com/example/dd-lock.svg)](https://pkg.go.dev/github.com/example/dd-lock)

Production-ready Redis distributed lock for Go 1.18+.

[中文文档](README_CN.md)

## Install

```bash
go get github.com/example/dd-lock
```

## Quick Start

```go
package main

import (
    "context"

    "github.com/redis/go-redis/v9"
    dlock "github.com/example/dd-lock"
    dredis "github.com/example/dd-lock/redis"
)

func main() {
    client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
    defer client.Close()

    lock := dredis.New(client, "resource:order-1")

    if err := lock.Lock(context.Background()); err != nil {
        panic(err)
    }
    defer lock.Close()

    // ... do work ...

    lock.Unlock(context.Background())
}
```

## Usage Examples

### Blocking Lock with Timeout

```go
lock := dredis.New(client, "payment:txn-123",
    dlock.WithTTL(30*time.Second),
    dlock.WithRetryInterval(100*time.Millisecond),
)

ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

if err := lock.Lock(ctx); err != nil {
    if errors.Is(err, dlock.ErrContextCanceled) {
        log.Println("could not acquire lock within 5s")
    }
    return
}
defer lock.Close()

// Do critical work...
processPayment(txnID)

if err := lock.Unlock(ctx); err != nil {
    log.Printf("unlock failed: %v", err)
}
```

### Non-blocking TryLock

```go
lock := dredis.New(client, "cache:refresh-hosts",
    dlock.WithTTL(10*time.Second),
)

ok, err := lock.TryLock(context.Background())
if err != nil {
    log.Printf("error: %v", err)
    return
}
if !ok {
    log.Println("another instance is already refreshing, skipping")
    return
}
defer lock.Close()

refreshHostCache()
lock.Unlock(context.Background())
```

### Watchdog Auto-renewal

```go
// Watchdog extends TTL by TTL/3 intervals while held.
// Useful for tasks whose duration is unpredictable.
lock := dredis.New(client, "job:data-export",
    dlock.WithTTL(10*time.Second),
    dlock.WithAutoRenew(true), // enabled by default
)

if err := lock.Lock(context.Background()); err != nil {
    return
}
defer lock.Close()

// Long-running work — watchdog keeps the lock alive.
exportData() // may take minutes
lock.Unlock(context.Background())
```

### Manual Refresh

```go
lock := dredis.New(client, "report:weekly",
    dlock.WithTTL(30*time.Second),
    dlock.WithAutoRenew(false), // disable watchdog
)

lock.Lock(context.Background())
defer lock.Close()

for _, item := range items {
    processItem(item)

    // Extend TTL after each batch to indicate progress.
    if err := lock.Refresh(context.Background()); err != nil {
        log.Fatal("lost the lock mid-processing")
    }
}
lock.Unlock(context.Background())
```

### Sentinel Mode (Safe)

```go
// Sentinel provides automatic failover with synchronous replica promotion.
sentinel := redis.NewFailoverClient(&redis.FailoverOptions{
    MasterName:    "mymaster",
    SentinelAddrs: []string{"sentinel1:26379", "sentinel2:26379"},
})

lock := dredis.New(sentinel, "resource:global")
lock.Lock(context.Background())
```

### Cluster Mode (with Fencing Token)

> **Warning**: Redis Cluster uses asynchronous replication between primary and replica shards. If the primary holding your lock key fails, a replica may be promoted without the lock data. For critical workloads, use the fencing token pattern below, or switch to a consensus-based store (etcd, ZooKeeper, Consul).

For Cluster, use **hash tags** to colocate the lock key and token counter on the same slot:

```go
cluster := redis.NewClusterClient(&redis.ClusterOptions{
    Addrs: []string{"node1:6379", "node2:6379", "node3:6379"},
})

lock := dredis.New(cluster, "{order-1}:lock")
```

### Fencing Token

Each successful `Lock` or `TryLock` generates a **monotonically increasing token**. Include this token in downstream writes — the storage layer rejects writes with a stale (lower) token, guaranteeing safety even if the lock is accidentally re-acquired.

```go
lock := dredis.New(client, "resource:user-42")

// Step 1: Acquire lock and get fencing token.
if err := lock.Lock(context.Background()); err != nil {
    return
}
defer lock.Close()
token := lock.GetToken()

// Step 2: Pass token to storage.
updateUser(ctx, userID, change, token)

// --- Storage layer ---
func updateUser(ctx context.Context, id, change string, token int64) {
    // Atomically update only if the incoming token is newer.
    result := db.Exec(`
        UPDATE users SET name = $1, lock_token = $2
        WHERE id = $3 AND (lock_token IS NULL OR lock_token < $2)
    `, change, token, id)
    if result.RowsAffected == 0 {
        log.Println("stale token — another holder modified this record")
    }
}
```

### Custom Key Prefix for Multi-tenancy

```go
tenantA := dredis.New(client, "order:1",
    dlock.WithKeyPrefix("tenant:a:"),
)
tenantB := dredis.New(client, "order:1",
    dlock.WithKeyPrefix("tenant:b:"),
)

// Different prefixes — no conflict between tenants.
tenantA.Lock(context.Background())
tenantB.Lock(context.Background())
```

### Error Handling

```go
lock := dredis.New(client, "resource:example")

if err := lock.Lock(ctx); err != nil {
    switch {
    case errors.Is(err, dlock.ErrContextCanceled):
        log.Println("timeout or canceled")
    default:
        log.Printf("unexpected error: %v", err)
    }
    return
}
defer lock.Close()

// ... work ...

if err := lock.Unlock(ctx); err != nil {
    if errors.Is(err, dlock.ErrLockNotHeld) {
        // Lock expired or was stolen — your work may be unsafe.
        log.Println("WARNING: lock was not held at release time")
    }
}
```

### Middleware Pattern

```go
func WithLock(client redis.UniversalClient, key string, fn func() error) error {
    lock := dredis.New(client, key)
    if err := lock.Lock(context.Background()); err != nil {
        return err
    }
    defer lock.Close()

    return fn()
}

// Usage
err := WithLock(client, "user:42", func() error {
    return updateUserProfile(42)
})
```

## Best Practices

- **Always defer `Close()`** — it stops the watchdog and releases the lock.
- **Set a reasonable TTL** — short enough to recover from crashes, long enough for normal work.
- **Disable watchdog for short tasks** — the overhead is unnecessary if your work always finishes within TTL.
- **Check unlock errors** — `ErrLockNotHeld` on unlock means the lock expired before your work finished.
- **Use context timeouts** — prevent indefinite blocking when the lock holder is stuck.
- **Use fencing tokens in Cluster mode** — pass `GetToken()` to your storage layer and reject writes with stale tokens.
- **Not reentrant** — the same Lock instance cannot acquire the same key twice. This is by design.

## API

### Locker Interface

```go
type Locker interface {
    Lock(ctx context.Context) error
    TryLock(ctx context.Context) (bool, error)
    Unlock(ctx context.Context) error
    Refresh(ctx context.Context) error
    Close() error
}
```

| Method | Description |
|--------|-------------|
| `Lock(ctx)` | Blocking acquire with configurable retry. Returns when acquired or context is done. |
| `TryLock(ctx)` | Non-blocking acquire. Returns `(true, nil)` if acquired, `(false, nil)` if occupied. |
| `Unlock(ctx)` | Release via atomic Lua script. Returns `ErrLockNotHeld` if not the holder. |
| `Refresh(ctx)` | Manually extend TTL via atomic Lua script. |
| `Close()` | Stop watchdog goroutine and release the lock if held. |
| `GetToken() int64` | Return the fencing token from the last successful acquire. 0 if not held. |

### Options

```go
lock := dredis.New(client, key,
    dlock.WithTTL(30 * time.Second),
    dlock.WithKeyPrefix("mylock:"),
    dlock.WithRetryInterval(100*time.Millisecond),
    dlock.WithAutoRenew(true),
    dlock.WithContext(context.Background()),
)
```

| Option | Default | Description |
|--------|---------|-------------|
| `WithTTL(d)` | 30s | Lock TTL in Redis. Key auto-deleted if process crashes. |
| `WithKeyPrefix(s)` | `"dlock:"` | Prefix for all Redis keys. |
| `WithRetryInterval(d)` | 100ms | Wait between `Lock` acquisition attempts. |
| `WithAutoRenew(bool)` | true | Enable watchdog goroutine that extends TTL every TTL/3. |
| `WithContext(ctx)` | `Background()` | Parent context for lock operations. |

### Errors

| Error | Meaning |
|-------|---------|
| `ErrLockOccupied` | Lock is held by another. |
| `ErrLockNotHeld` | Attempted to unlock/refresh a lock not held by this instance. |
| `ErrContextCanceled` | Context canceled or timed out during `Lock`. |
| `ErrClosed` | Operation on a closed lock. |

## Architecture

- **Interface-driven** — `Locker` interface enables future backends (etcd, ZooKeeper).
- **Atomic Lua scripts** — Acquire, unlock, and refresh all use Lua scripts for atomicity.
- **Fencing token** — `GetToken()` returns a monotonically increasing counter for each acquire. Pass it to downstream writes to prevent stale updates (see [Fencing Token](#fencing-token)).
- **Random lock values** — Each Lock instance generates a unique 16-byte random value for ownership verification.
- **UniversalClient** — Accepts `redis.UniversalClient`, covering single-node, Cluster, and Sentinel modes.
- **Not reentrant** — v1 does not support reentrancy. This is intentional for distributed lock semantics.

## Running Tests

```bash
go test ./redis/ -v -cover
```

Tests use [miniredis](https://github.com/alicebob/miniredis) — no external Redis needed.

## License

MIT
