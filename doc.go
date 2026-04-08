// Package etcdx 提供了一个面向生产环境的 etcd v3 客户端封装。
//
// 在保留 etcd 官方语义的基础上，etcdx 增加了以下能力：
//   - 严格的配置校验与合理默认值
//   - 透明的 Namespace（键前缀）隔离
//   - 显式的流生命周期管理（Watch / KeepAlive）
//   - 幂等的 Close / Stop / Unlock / Resign / Deregister
//   - Watch 自动重连（compaction 场景）
//   - 可观测性钩子（Metrics 接口）
//   - 分布式锁（lock 子包）、选举（election 子包）、服务注册发现（registry 子包）
package etcdx
