# etcdx

`github.com/gtkit/etcdx` 是一个面向生产环境的 Go etcd v3 客户端封装库。

在保留 etcd 官方语义的基础上，etcdx 增加了以下能力：

- 严格的配置校验与合理默认值
- 透明的 Namespace（键前缀）隔离
- 显式的流生命周期管理（Watch / KeepAlive）
- 幂等的 `Close` / `Stop` / `Unlock` / `Resign` / `Deregister`
- Watch 自动重连（compaction 场景）
- 可观测性钩子（Metrics 接口，可桥接 Prometheus / OpenTelemetry）
- 分布式锁（lock 子包）、选举（election 子包）、服务注册发现（registry 子包）
- 直接支持 `github.com/gtkit/logger`
- 内部 JSON 编解码使用 `github.com/gtkit/json`

## 安装

```bash
go get github.com/gtkit/etcdx
```

## 运行演示

```bash
go run ./examples/full_demo
```

演示内容包括：客户端创建、KV 读写、Watch、租约续期、分布式锁、选举、服务注册发现。

## 包结构

| 包 | 说明 |
|---|------|
| `github.com/gtkit/etcdx` | 核心包：配置、生命周期、KV、事务、租约、Watch、健康检查、维护 |
| `github.com/gtkit/etcdx/lock` | 基于 etcd concurrency 的分布式互斥锁 |
| `github.com/gtkit/etcdx/election` | Leader 选举和观察者 API |
| `github.com/gtkit/etcdx/registry` | 服务注册、发现与变更监听 |

## 快速开始

```go
package main

import (
    "context"
    "log"
    "time"

    gtlogger "github.com/gtkit/logger"
    "github.com/gtkit/etcdx"
)

func main() {
    client, err := etcdx.New(
        etcdx.Config{
            Endpoints: []string{"127.0.0.1:2379"},
            Namespace: "/prod/app",
        },
        etcdx.WithLogger(gtlogger.Channel("etcdx")),
    )
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    ctx := context.Background()

    // 写入
    if _, err := client.Put(ctx, "config/db_dsn", "postgres://app:secret@db:5432/app"); err != nil {
        log.Fatal(err)
    }

    // 读取
    resp, err := client.Get(ctx, "config/db_dsn")
    if err != nil {
        log.Fatal(err)
    }
    log.Printf("key=%s value=%s", resp.KVs[0].Key, resp.KVs[0].Value)

    // 删除
    if _, err := client.Delete(ctx, "config/db_dsn"); err != nil {
        log.Fatal(err)
    }
}
```

## 配置

```go
cfg := etcdx.Config{
    // 连接地址（必填）
    Endpoints: []string{"127.0.0.1:2379", "127.0.0.1:22379"},
    // 用户名和密码（可选，启用 etcd 认证时使用）
    Username: "app-user",
    Password: "app-password",
    // 键前缀，所有 KV / Watch / 事务操作自动加前缀
    Namespace: "/prod/app",
    // TLS 配置（可选）
    TLS: &etcdx.TLSConfig{
        CertFile:   "/path/to/client.crt",
        KeyFile:    "/path/to/client.key",
        CAFile:     "/path/to/ca.crt",
        ServerName: "etcd.example.com",
    },
    // 拨号超时，默认 5s
    DialTimeout: 5 * time.Second,
    // 单次请求超时，默认 5s
    RequestTimeout: 5 * time.Second,
    // 端点自动同步间隔，默认 5m
    AutoSyncInterval: 5 * time.Minute,

    // 重试配置
    Retry: etcdx.RetryConfig{
        MaxAttempts: 3,                      // 最大重试次数，默认 3
        BackoffMin:  50 * time.Millisecond,  // 最小退避时间，默认 50ms
        BackoffMax:  1 * time.Second,        // 最大退避时间，默认 1s
    },

    // Watch 配置
    Watch: etcdx.WatchConfig{
        BufferSize: 128, // 事件通道缓冲区大小，默认 128
        // ProgressNotify 默认开启（nil 等价于 true），显式关闭需要：
        // ProgressNotify: etcdx.BoolPtr(false),
    },

    // 租约配置
    Lease: etcdx.LeaseConfig{
        KeepAliveTimeout: 5 * time.Second, // Stop() 等待超时，默认 5s
        MinimumTTL:       1,               // 最小允许 TTL（秒），默认 1
    },

    // 健康检查配置
    Health: etcdx.HealthConfig{
        Timeout: 3 * time.Second, // 单次健康检查超时，默认 3s
    },

    // 维护配置
    Maintenance: etcdx.MaintenanceConfig{
        DefragmentTimeout: 2 * time.Minute, // 碎片整理超时，默认 2m
    },
}
```

### 配置项说明

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `Endpoints` | (必填) | etcd 服务地址列表 |
| `Namespace` | `""` | 键前缀，自动对 KV/Watch/Txn/Lock/Election/Registry 生效 |
| `DialTimeout` | `5s` | gRPC 拨号超时 |
| `RequestTimeout` | `5s` | 单次 KV/Lease 请求超时 |
| `AutoSyncInterval` | `5m` | 端点列表自动同步间隔 |
| `Retry.MaxAttempts` | `3` | 最大重试次数 |
| `Watch.BufferSize` | `128` | Watch 事件通道缓冲区 |
| `Watch.ProgressNotify` | `*true` | 是否开启进度通知（`*bool`，nil 默认 true） |
| `Lease.KeepAliveTimeout` | `5s` | KeepAlive.Stop() 等待超时 |
| `Health.Timeout` | `3s` | 健康检查超时 |
| `Maintenance.DefragmentTimeout` | `2m` | Defragment 超时（大 DB 需要较长时间） |

## Watch

```go
// 基本监听
stream, err := client.WatchPrefix(ctx, "services/",
    etcdx.WithWatchCreatedNotify(),
    etcdx.WithWatchPrevKV(),
)
if err != nil {
    return err
}
defer stream.Stop()

for event := range stream.C() {
    if event.Created || event.ProgressNotify {
        continue
    }
    log.Printf("type=%s key=%s", event.Type, event.KV.Key)
}
```

### Watch 自动重连

当 etcd 历史版本被压缩（compaction）导致 Watch 中断时，可启用自动重连：

```go
stream, err := client.WatchPrefix(ctx, "config/",
    etcdx.WithWatchAutoReconnect(5), // 最多自动重连 5 次，0 表示无限制
)
```

## 事务（Transaction）

```go
result, err := client.Txn(ctx).
    If(etcdx.CompareValue("config/version", "=", "v1")).
    Then(etcdx.OpPut("config/version", "v2")).
    Else(etcdx.OpGet("config/version")).
    Commit()
if err != nil {
    return err
}
if result.Succeeded {
    log.Println("版本更新成功")
} else {
    log.Println("版本冲突，当前值：", result.Response.Responses)
}
```

支持的比较操作：`CompareValue`、`CompareVersion`、`CompareCreateRevision`、`CompareModRevision`、`CompareLease`。

支持的事务操作：`OpPut`、`OpGet`、`OpDelete`。

## 租约（Lease）

```go
// 申请租约
lease, err := client.GrantLease(ctx, 10) // 10 秒 TTL
if err != nil {
    return err
}

// 带租约写入（租约过期后键自动删除）
_, err = client.Put(ctx, "ephemeral/key", "value", etcdx.WithPutLease(lease.ID))

// 自动续期
stream, err := client.KeepAlive(ctx, lease.ID)
if err != nil {
    return err
}
defer stream.Stop()

// 撤销租约（立即删除关联的键）
err = client.RevokeLease(ctx, lease.ID)
```

## 健康检查

```go
// 查询单个端点状态
status, err := client.Status(ctx, "127.0.0.1:2379")
log.Printf("version=%s leader=%d dbSize=%d", status.Version, status.Leader, status.DBSize)

// 并发检查所有端点健康状态
health, err := client.Health(ctx)
log.Printf("集群健康: %v", health.Healthy)
for _, ep := range health.Endpoints {
    log.Printf("  %s healthy=%v", ep.Endpoint, ep.Healthy)
}
```

## 维护（Maintenance）

```go
// 压缩历史版本
err := client.Compact(ctx, revision, etcdx.WithCompactPhysical())

// 碎片整理（使用独立的 DefragmentTimeout，默认 2 分钟）
err = client.Defragment(ctx, "127.0.0.1:2379")
```

## 分布式锁（Lock）

```go
import "github.com/gtkit/etcdx/lock"

locker := lock.New(client, lock.WithDefaultTTL(15))

mutex, err := locker.Acquire(ctx, "jobs/reconcile")
if err != nil {
    return err
}
defer mutex.Unlock(context.Background())

// mutex.Key()     -- 锁的键名
// mutex.LeaseID() -- 租约 ID
// mutex.Done()    -- 会话过期通道
```

## 选举（Election）

```go
import "github.com/gtkit/etcdx/election"

elector := election.New(client, election.WithDefaultTTL(10))

// 参与竞选（阻塞直到当选）
leader, err := elector.Campaign(ctx, "leaders/api", "node-a")
if err != nil {
    return err
}
defer leader.Resign(context.Background())

// 观察领导者变更
observer, err := elector.Observe(ctx, "leaders/api")
if err != nil {
    return err
}
defer observer.Stop()

for event := range observer.C() {
    log.Printf("当前 leader: key=%s value=%s", event.LeaderKey, event.Value)
}
```

## 服务注册与发现（Registry）

```go
import "github.com/gtkit/etcdx/registry"

reg := registry.New(client, registry.WithBasePath("services"))

// 注册服务（自动续期）
registration, err := reg.Register(ctx, registry.Service{
    Name:    "api",
    ID:      "node-a",
    Address: "10.0.0.10:8080",
    Version: "v1.2.3",
    Status:  "passing",
    Tags:    []string{"http", "grpc"},
    Metadata: map[string]string{"region": "us-east-1"},
},
    // 当 keepalive 断开时触发回调（可用于重新注册）
    registry.WithOnKeepAliveLost(func(svc registry.Service, err error) {
        log.Printf("服务 %s/%s keepalive 丢失: %v", svc.Name, svc.ID, err)
    }),
)
if err != nil {
    return err
}
defer registration.Deregister(context.Background())

// 发现服务实例
instances, err := reg.Discover(ctx, "api")
for _, inst := range instances {
    log.Printf("  %s/%s -> %s", inst.Name, inst.ID, inst.Address)
}

// 监听服务变更
stream, err := reg.Watch(ctx, "api")
if err != nil {
    return err
}
defer stream.Stop()

for event := range stream.C() {
    log.Printf("服务变更: type=%s name=%s/%s", event.Type, event.Service.Name, event.Service.ID)
}
```

## 可观测性（Metrics）

etcdx 提供 `Metrics` 接口，可桥接到 Prometheus、OpenTelemetry 或任何自定义指标系统：

```go
// 实现 Metrics 接口
type prometheusMetrics struct {
    opDuration *prometheus.HistogramVec
}

func (m *prometheusMetrics) ObserveOpDuration(op string, duration time.Duration, err error) {
    status := "ok"
    if err != nil {
        status = "error"
    }
    m.opDuration.WithLabelValues(op, status).Observe(duration.Seconds())
}

// 注入到客户端
client, err := etcdx.New(cfg,
    etcdx.WithLogger(logger),
    etcdx.WithMetrics(&prometheusMetrics{
        opDuration: prometheus.NewHistogramVec(
            prometheus.HistogramOpts{
                Name:    "etcdx_op_duration_seconds",
                Help:    "etcd 操作延迟",
                Buckets: prometheus.DefBuckets,
            },
            []string{"op", "status"},
        ),
    }),
)
```

支持的操作名称：`put`、`get`、`delete`、`txn`、`grant_lease`、`revoke_lease`、`compact`、`defragment`、`status`。

## 日志集成

etcdx 接受任何实现以下接口的 Logger：

```go
type Logger interface {
    Debug(msg string, fields ...zap.Field)
    Info(msg string, fields ...zap.Field)
    Warn(msg string, fields ...zap.Field)
    Error(msg string, fields ...zap.Field)
}
```

兼容的 Logger：

- `*zap.Logger`
- `github.com/gtkit/logger.Channel("...")`
- `github.com/gtkit/logger.Zap()`

## 测试验证

```bash
go test ./...              # 运行所有测试
go test -race ./...        # 竞态检测
go vet ./...               # 静态分析
```

本库通过了：单元测试、嵌入式 etcd 集成测试、`-race` 竞态检测、`go vet` 静态分析。
