# etcd 管理与运维指南

## 一、安装与启动

### Docker 方式（推荐开发环境）

```shell
# 单节点启动
docker run -d --name etcd \
  -p 2379:2379 \
  -p 2380:2380 \
  quay.io/coreos/etcd:v3.5.17 \
  /usr/local/bin/etcd \
  --name etcd0 \
  --advertise-client-urls http://localhost:2379 \
  --listen-client-urls http://0.0.0.0:2379
```

> **注意**：`--advertise-client-urls` 不要使用 `0.0.0.0`，应使用实际可访问的地址（如 `localhost`、主机 IP 或域名）。

### 二进制安装

```shell
# macOS
brew install etcd

# Linux
ETCD_VER=v3.5.17
curl -L https://github.com/etcd-io/etcd/releases/download/${ETCD_VER}/etcd-${ETCD_VER}-linux-amd64.tar.gz -o /tmp/etcd.tar.gz
tar xzvf /tmp/etcd.tar.gz -C /usr/local/bin --strip-components=1
```

> **版本兼容性**：本库 etcdx 基于 etcd client v3.6.x 构建，兼容 etcd server v3.5.x 和 v3.6.x。生产环境推荐使用 etcd v3.5 最新稳定版。

## 二、etcdctl 常用命令

### 基础操作

```shell
# 设置 API 版本（v3）
export ETCDCTL_API=3

# 健康检查
etcdctl endpoint health
etcdctl endpoint status --write-out=table

# 集群成员
etcdctl member list --write-out=table

# Key-Value 操作
etcdctl put /services/user/1 '{"addr":"192.168.1.1:8080"}'
etcdctl get /services/user/1
etcdctl get /services --prefix                    # 前缀查询
etcdctl get /services --prefix --keys-only        # 只看 key
etcdctl del /services/user/1                      # 删除
etcdctl del /services --prefix                    # 前缀删除

# 监听变化
etcdctl watch /services --prefix

# 租约操作
etcdctl lease grant 60                            # 创建60秒租约
etcdctl put /services/user/1 "data" --lease=xxx   # 带租约写入
etcdctl lease list                                # 列出租约
etcdctl lease keep-alive xxx                      # 保活
etcdctl lease revoke xxx                          # 撤销
etcdctl lease timetolive xxx                      # 查看TTL
```

### 维护命令

```shell
# 压缩历史版本
etcdctl compact <revision>

# 碎片整理
etcdctl defrag --endpoints=localhost:2379

# 快照备份
etcdctl snapshot save backup.db

# 恢复快照
etcdctl snapshot restore backup.db --data-dir=/var/lib/etcd-restore

# 报警管理
etcdctl alarm list
etcdctl alarm disarm
```

## 三、桌面管理工具

### 1. etcdkeeper（推荐）

- 开源免费，轻量 Web UI
- GitHub: https://github.com/evildecay/etcdkeeper

```shell
# Docker 运行
docker run -d -p 8080:8080 evildecay/etcdkeeper

# 二进制
./etcdkeeper -h 0.0.0.0 -p 8080
# 访问 http://localhost:8080
```

### 2. etcd-manager（跨平台桌面应用）

- Electron 桌面应用，支持 Windows/Mac/Linux
- GitHub: https://github.com/gtamas/etcdmanager
- 功能：可视化 CRUD、租约管理、用户权限

### 3. e3w

- Web 管理界面
- GitHub: https://github.com/soyking/e3w

```shell
docker run -d -p 8088:8080 soyking/e3w
```

### 4. Lens / Kubernetes Dashboard

- 如果 etcd 运行在 K8s 中，可用 Lens 查看

## 四、监控与可观测性

### Prometheus + Grafana

```yaml
# prometheus.yml
scrape_configs:
  - job_name: 'etcd'
    static_configs:
      - targets: ['localhost:2379']
    metrics_path: /metrics
```

### 关键监控指标

| 指标 | 说明 |
|------|------|
| `etcd_server_has_leader` | 是否有 leader |
| `etcd_server_leader_changes_seen_total` | leader 变更次数 |
| `etcd_disk_wal_fsync_duration_seconds` | WAL 同步延迟 |
| `etcd_network_peer_round_trip_time_seconds` | 节点间 RTT |
| `etcd_mvcc_db_total_size_in_bytes` | 数据库大小 |
| `etcd_debugging_mvcc_keys_total` | 当前 key 总数 |
| `etcd_disk_backend_commit_duration_seconds` | 后端提交延迟 |

### 告警规则示例

```yaml
groups:
  - name: etcd
    rules:
      - alert: EtcdNoLeader
        expr: etcd_server_has_leader == 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "etcd 集群没有 leader"

      - alert: EtcdHighFsyncDuration
        expr: histogram_quantile(0.99, rate(etcd_disk_wal_fsync_duration_seconds_bucket[5m])) > 0.5
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "etcd WAL fsync P99 延迟过高"

      - alert: EtcdDbSizeTooLarge
        expr: etcd_mvcc_db_total_size_in_bytes > 6 * 1024 * 1024 * 1024
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "etcd 数据库大小超过 6GB"
```

## 五、生产环境配置建议

### 硬件要求

| 项目 | 建议 |
|------|------|
| CPU | 4 核+ |
| 内存 | 8GB+ |
| 磁盘 | **SSD 必须**（etcd 对 fsync 延迟敏感，HDD 会导致选举超时和性能问题） |
| 网络 | 节点间延迟 < 10ms，推荐同机房/同可用区部署 |

### 集群配置（3 节点）

```yaml
# docker-compose.yml
version: '3'
services:
  etcd1:
    image: quay.io/coreos/etcd:v3.5.17
    command:
      - /usr/local/bin/etcd
      - --name=etcd1
      - --data-dir=/etcd-data
      - --initial-advertise-peer-urls=http://etcd1:2380
      - --listen-peer-urls=http://0.0.0.0:2380
      - --advertise-client-urls=http://etcd1:2379
      - --listen-client-urls=http://0.0.0.0:2379
      - --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380
      - --initial-cluster-state=new
      - --initial-cluster-token=my-etcd-cluster
    volumes:
      - etcd1-data:/etcd-data
    ports:
      - "2379:2379"

  etcd2:
    image: quay.io/coreos/etcd:v3.5.17
    command:
      - /usr/local/bin/etcd
      - --name=etcd2
      - --data-dir=/etcd-data
      - --initial-advertise-peer-urls=http://etcd2:2380
      - --listen-peer-urls=http://0.0.0.0:2380
      - --advertise-client-urls=http://etcd2:2379
      - --listen-client-urls=http://0.0.0.0:2379
      - --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380
      - --initial-cluster-state=new
      - --initial-cluster-token=my-etcd-cluster
    volumes:
      - etcd2-data:/etcd-data

  etcd3:
    image: quay.io/coreos/etcd:v3.5.17
    command:
      - /usr/local/bin/etcd
      - --name=etcd3
      - --data-dir=/etcd-data
      - --initial-advertise-peer-urls=http://etcd3:2380
      - --listen-peer-urls=http://0.0.0.0:2380
      - --advertise-client-urls=http://etcd3:2379
      - --listen-client-urls=http://0.0.0.0:2379
      - --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380
      - --initial-cluster-state=new
      - --initial-cluster-token=my-etcd-cluster
    volumes:
      - etcd3-data:/etcd-data

volumes:
  etcd1-data:
  etcd2-data:
  etcd3-data:
```

### 生产配置参数

```shell
# 推荐配置
--quota-backend-bytes=8589934592        # 8GB 存储配额
--auto-compaction-mode=periodic         # 自动压缩
--auto-compaction-retention=1h          # 保留1小时历史
--max-request-bytes=10485760            # 最大请求 10MB
--heartbeat-interval=100                # 心跳间隔 ms
--election-timeout=1000                 # 选举超时 ms
--initial-cluster-token=my-cluster      # 集群令牌，防止不同集群误加入
```

## 六、安全配置

### TLS 配置

```shell
etcd \
  --cert-file=/path/to/server.crt \
  --key-file=/path/to/server.key \
  --trusted-ca-file=/path/to/ca.crt \
  --client-cert-auth \
  --peer-cert-file=/path/to/peer.crt \
  --peer-key-file=/path/to/peer.key \
  --peer-trusted-ca-file=/path/to/ca.crt \
  --peer-client-cert-auth
```

### 用户认证

```shell
# 启用认证
etcdctl user add root:rootpwd
etcdctl auth enable

# 创建角色和用户
etcdctl role add app-role
etcdctl role grant-permission app-role --prefix=true readwrite /services/
etcdctl user add app-user:apppwd
etcdctl user grant-role app-user app-role
```

## 七、备份与恢复

### 定时备份策略

```shell
#!/bin/bash
# backup-etcd.sh - 建议通过 cron 每小时执行
BACKUP_DIR="/data/etcd-backup"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
BACKUP_FILE="${BACKUP_DIR}/etcd-snapshot-${TIMESTAMP}.db"

mkdir -p "${BACKUP_DIR}"
etcdctl snapshot save "${BACKUP_FILE}" \
  --endpoints=https://etcd1:2379 \
  --cert=/path/to/client.crt \
  --key=/path/to/client.key \
  --cacert=/path/to/ca.crt

# 验证快照完整性
etcdctl snapshot status "${BACKUP_FILE}" --write-out=table

# 清理 7 天前的备份
find "${BACKUP_DIR}" -name "etcd-snapshot-*.db" -mtime +7 -delete
```

### 恢复流程

```shell
# 1. 停止所有 etcd 节点

# 2. 在每个节点上恢复快照
etcdctl snapshot restore backup.db \
  --name=etcd1 \
  --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380 \
  --initial-advertise-peer-urls=http://etcd1:2380 \
  --data-dir=/var/lib/etcd-restore

# 3. 将恢复的数据目录替换原数据目录
# 4. 启动所有 etcd 节点
# 5. 验证集群状态
etcdctl endpoint health
etcdctl member list --write-out=table
```

## 八、与 etcdx 库对接

### TLS 配置映射

```go
client, _ := etcdx.New(etcdx.Config{
    Endpoints: []string{"https://etcd1:2379", "https://etcd2:2379", "https://etcd3:2379"},
    TLS: &etcdx.TLSConfig{
        CertFile:   "/path/to/client.crt",   // 对应 etcd --trusted-ca-file 签发的客户端证书
        KeyFile:    "/path/to/client.key",
        CAFile:     "/path/to/ca.crt",        // 对应 etcd 使用的 CA
        ServerName: "etcd.example.com",       // 证书中的 CN 或 SAN
    },
})
```

### 认证配置映射

```go
client, _ := etcdx.New(etcdx.Config{
    Endpoints: []string{"127.0.0.1:2379"},
    Username:  "app-user",    // 对应 etcdctl user add 创建的用户
    Password:  "apppwd",      // 对应用户密码
    Namespace: "/services",   // 对应 role grant-permission 授权的前缀
})
```
