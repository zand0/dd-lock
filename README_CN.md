# dd-lock

[![Go Reference](https://pkg.go.dev/badge/github.com/example/dd-lock.svg)](https://pkg.go.dev/github.com/example/dd-lock)

基于 Redis 的生产级 Go 分布式锁，最低支持 Go 1.18。

[English](README.md)

## 安装

```bash
go get github.com/example/dd-lock
```

## 快速开始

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

    // ... 执行业务逻辑 ...

    lock.Unlock(context.Background())
}
```

## 使用示例

### 带超时的阻塞获取

```go
lock := dredis.New(client, "payment:txn-123",
    dlock.WithTTL(30*time.Second),
    dlock.WithRetryInterval(100*time.Millisecond),
)

ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

if err := lock.Lock(ctx); err != nil {
    if errors.Is(err, dlock.ErrContextCanceled) {
        log.Println("5 秒内未能获取锁")
    }
    return
}
defer lock.Close()

// 执行关键业务...
processPayment(txnID)
lock.Unlock(ctx)
```

### 非阻塞 TryLock

```go
lock := dredis.New(client, "cache:refresh-hosts",
    dlock.WithTTL(10*time.Second),
)

ok, err := lock.TryLock(context.Background())
if err != nil {
    return
}
if !ok {
    log.Println("其他实例正在刷新缓存，跳过")
    return
}
defer lock.Close()

refreshHostCache()
lock.Unlock(context.Background())
```

### Watchdog 自动续期

```go
// Watchdog 在持有锁期间每隔 TTL/3 自动续期。
// 适用于执行时间不确定的长任务。
lock := dredis.New(client, "job:data-export",
    dlock.WithTTL(10*time.Second),
    dlock.WithAutoRenew(true), // 默认开启
)

if err := lock.Lock(context.Background()); err != nil {
    return
}
defer lock.Close()

// 长时间运行的任务——watchdog 自动保持锁不过期。
exportData() // 可能执行数分钟
lock.Unlock(context.Background())
```

### 手动续期

```go
lock := dredis.New(client, "report:weekly",
    dlock.WithTTL(30*time.Second),
    dlock.WithAutoRenew(false), // 关闭 watchdog
)

lock.Lock(context.Background())
defer lock.Close()

for _, item := range items {
    processItem(item)

    // 每处理一批后手动续期，表明确认存活。
    if err := lock.Refresh(context.Background()); err != nil {
        log.Fatal("处理过程中锁丢失")
    }
}
lock.Unlock(context.Background())
```

### Sentinel 哨兵模式（安全）

```go
// Sentinel 通过哨兵自动故障转移，配合同步复制保证数据安全。
sentinel := redis.NewFailoverClient(&redis.FailoverOptions{
    MasterName:    "mymaster",
    SentinelAddrs: []string{"sentinel1:26379", "sentinel2:26379"},
})

lock := dredis.New(sentinel, "resource:global")
lock.Lock(context.Background())
```

### Cluster 集群模式（需配合 Fencing Token）

> **注意**：Redis Cluster 的主从复制是**异步**的。持有锁 key 的主节点宕机时，从节点可能还没有收到锁数据就被提升为主，导致锁丢失。对关键业务请使用下方的 fencing token 方案，或改用基于一致性协议的后端（etcd、ZooKeeper、Consul）。

Cluster 模式下使用 **hash tag** 将锁 key 和 token 计数器路由到同一分片：

```go
cluster := redis.NewClusterClient(&redis.ClusterOptions{
    Addrs: []string{"node1:6379", "node2:6379", "node3:6379"},
})

lock := dredis.New(cluster, "{order-1}:lock")
```

### Fencing Token 防护令牌

每次成功获取锁会生成一个**单调递增的 token**。将此 token 传入下游存储——存储层拒绝带有旧 token 的写入，即使锁被意外重复获取，也能保证数据安全。

```go
lock := dredis.New(client, "resource:user-42")

// 步骤 1：获取锁并拿到令牌。
if err := lock.Lock(context.Background()); err != nil {
    return
}
defer lock.Close()
token := lock.GetToken()

// 步骤 2：将令牌传入存储层。
updateUser(ctx, userID, change, token)

// --- 存储层 ---
func updateUser(ctx context.Context, id, change string, token int64) {
    // 只有传入的 token 比已有 token 更新时才允许写入。
    result := db.Exec(`
        UPDATE users SET name = $1, lock_token = $2
        WHERE id = $3 AND (lock_token IS NULL OR lock_token < $2)
    `, change, token, id)
    if result.RowsAffected == 0 {
        log.Println("令牌已过期——其他持有者已修改此记录")
    }
}
```

### 自定义 Key 前缀（多租户隔离）

```go
tenantA := dredis.New(client, "order:1",
    dlock.WithKeyPrefix("tenant:a:"),
)
tenantB := dredis.New(client, "order:1",
    dlock.WithKeyPrefix("tenant:b:"),
)

// 不同前缀，互不冲突。
tenantA.Lock(context.Background())
tenantB.Lock(context.Background())
```

### 错误处理

```go
lock := dredis.New(client, "resource:example")

if err := lock.Lock(ctx); err != nil {
    switch {
    case errors.Is(err, dlock.ErrContextCanceled):
        log.Println("超时或上下文取消")
    default:
        log.Printf("未知错误: %v", err)
    }
    return
}
defer lock.Close()

// ... 业务逻辑 ...

if err := lock.Unlock(ctx); err != nil {
    if errors.Is(err, dlock.ErrLockNotHeld) {
        // 锁已过期或被其他实例获取——当前业务结果可能不安全。
        log.Println("警告：释放时锁已不属于当前实例")
    }
}
```

### 中间件模式

```go
func WithLock(client redis.UniversalClient, key string, fn func() error) error {
    lock := dredis.New(client, key)
    if err := lock.Lock(context.Background()); err != nil {
        return err
    }
    defer lock.Close()

    return fn()
}

// 使用
err := WithLock(client, "user:42", func() error {
    return updateUserProfile(42)
})
```

## 最佳实践

- **始终使用 `defer Close()`** — 确保 watchdog 停止且锁被释放。
- **设置合理的 TTL** — 足够短以便崩溃后快速恢复，足够长以覆盖正常业务耗时。
- **短任务关闭 watchdog** — 如果业务总能 TTL 内完成，无需续期开销。
- **检查 Unlock 返回值** — 返回 `ErrLockNotHeld` 说明锁在业务完成前已过期。
- **使用 context 超时** — 防止锁持有者卡住时无限等待。
- **Cluster 模式使用 fencing token** — 将 `GetToken()` 传入存储层，拒绝过期 token 的写入。
- **不支持可重入** — 同一 Lock 实例不能重复获取同一 key，此为设计意图。

## API

### Locker 接口

```go
type Locker interface {
    Lock(ctx context.Context) error
    TryLock(ctx context.Context) (bool, error)
    Unlock(ctx context.Context) error
    Refresh(ctx context.Context) error
    Close() error
}
```

| 方法 | 说明 |
|--------|-------------|
| `Lock(ctx)` | 阻塞获取锁，支持重试。获取成功或 context 结束前一直等待。 |
| `TryLock(ctx)` | 非阻塞获取。成功返回 `(true, nil)`，被占用返回 `(false, nil)`。 |
| `Unlock(ctx)` | 通过原子 Lua 脚本释放锁。非持有者释放返回 `ErrLockNotHeld`。 |
| `Refresh(ctx)` | 通过原子 Lua 脚本手动延长 TTL。 |
| `Close()` | 停止 watchdog 协程，若仍持有锁则释放。 |
| `GetToken() int64` | 返回最近一次成功获取锁时生成的 fencing token，未获取时返回 0。 |

### 配置选项

```go
lock := dredis.New(client, key,
    dlock.WithTTL(30 * time.Second),          // 锁过期时间，默认 30s
    dlock.WithKeyPrefix("mylock:"),           // Redis key 前缀，默认 "dlock:"
    dlock.WithRetryInterval(100*time.Millisecond), // 重试间隔，默认 100ms
    dlock.WithAutoRenew(true),                // watchdog 自动续期，默认开启
    dlock.WithContext(context.Background()),  // 父 context
)
```

| 选项 | 默认值 | 说明 |
|--------|---------|-------------|
| `WithTTL(d)` | 30s | Redis 中锁的 TTL。进程崩溃后 key 自动删除。 |
| `WithKeyPrefix(s)` | `"dlock:"` | 所有 Redis key 的前缀。 |
| `WithRetryInterval(d)` | 100ms | `Lock` 获取失败后的重试等待间隔。 |
| `WithAutoRenew(bool)` | true | 开启 watchdog 协程，每 TTL/3 自动续期。 |
| `WithContext(ctx)` | `Background()` | 锁操作的父 context。 |

### 错误类型

| 错误 | 含义 |
|-------|---------|
| `ErrLockOccupied` | 锁已被其他实例持有。 |
| `ErrLockNotHeld` | 尝试释放/续期不属于当前实例的锁。 |
| `ErrContextCanceled` | `Lock` 等待期间 context 被取消或超时。 |
| `ErrClosed` | 对已关闭的锁进行操作。 |

## 架构设计

- **接口驱动** — `Locker` 接口便于未来扩展其他后端（etcd、ZooKeeper）。
- **原子 Lua 脚本** — 获取、解锁和续期全部通过 Lua 脚本保证原子性。
- **Fencing Token** — `GetToken()` 返回每次获取锁时单调递增的计数器。传递给存储层可防止过期写入（详见 [Fencing Token](#fencing-token-防护令牌)）。
- **随机锁值** — 每个 Lock 实例生成唯一的 16 字节随机值用于所有权验证。
- **UniversalClient** — 接受 `redis.UniversalClient` 接口，同时支持单节点、集群和哨兵模式。
- **不实现可重入** — v1 不支持可重入，这是分布式锁场景下的刻意设计。

## 运行测试

```bash
go test ./redis/ -v -cover
```

测试使用 [miniredis](https://github.com/alicebob/miniredis) 模拟 Redis，无需外部依赖。

## 许可

MIT
