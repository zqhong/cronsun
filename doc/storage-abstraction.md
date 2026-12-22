# 存储与协调层抽象

业务代码只依赖 `Repository`（持久化仓储）与 `Coordinator`（分布式协调）两组接口，
不再直接引用 etcd / MongoDB 客户端。

## Repository（持久化 CRUD + 统计 + 乐观锁）

接口定义见 `repository.go`：

| 接口 | 职责 | 当前实现 |
| --- | --- | --- |
| `JobStore` | 任务 CRUD、按分组查询、计数 | `etcdJobStore` |
| `GroupStore` | 节点分组 CRUD、计数 | `etcdGroupStore` |
| `NodeStore` | 节点元信息（IP、主机名、存活状态等） | `mongoNodeStore` |
| `JobLogStore` | 执行日志/最新日志查询、写入、清理、索引 | `mongoJobLogStore` |
| `AccountStore` | 账号 CRUD 与唯一索引 | `mongoAccountStore` |
| `SessionStore` | 会话数据的读写与过期 | `etcdSessionStore` |
| `StatStore` | 任务执行统计 | `mongoStatStore` |

`Job` 与 `Group` 带有 `Version int64` 字段：

- `Get` / `List` 返回的 `Version` 为当前版本号（etcd 实现对应 key 的 `ModRevision`）。
- `Update(ctx, obj, version)` 为 CAS 更新，版本不一致返回 `ErrValueMayChanged`，
  对应原 `PutWithModRev` 语义；`version == 0` 退化为无条件写入。
- `Put(ctx, obj)` 为无条件 upsert，并在写入后回填新版本号。

`JobLogFilter` / `LogListOptions` 等查询对象替代了直接拼装 `bson.M`，方便 SQL 后端翻译为查询条件。

## Coordinator（Watch、通知、锁、租约、在线状态）

接口定义见 `coordinator.go`：

- Watch：`WatchJobs`、`WatchGroups`、`WatchOnce`、`WatchCsctl`、`WatchProcs`、
  `WatchNode`，均返回带上下文取消语义的类型化事件 channel。
- 通知：`Notify` 发布通知，`WatchNotices` 订阅通知（原 noticer 路径）。
- 命令：`PutOnce`、`PutCsctl`。
- 分布式锁：`Locker.Acquire(ctx, key, ttl)` 返回 `Lock`，支持 `KeepAlive` 与 `Unlock`。
- 租约心跳：`LeaseManager.GrantLease(ctx, ttl)` 返回 `Lease`，供节点注册、执行中任务
  与会话过期等场景复用。
- 在线状态：`PutNodePresence` / `GetNodePresence` / `DeleteNodePresence` /
  `ListConnectedNodes`（由租约驱动，对应原 etcd 临时 key）。
- 执行中任务：`GetProc` / `ListProcs` / `PutProc` / `DeleteProc` / `CountRunning`。

## 接入新存储后端

在 `common.go` 的 `Init` 中组装实现并注入即可：

```go
SetRepository(&cronsun.Repository{
    Jobs:     newSQLJobStore(...),
    Groups:   newSQLGroupStore(...),
    Nodes:    newSQLNodeStore(...),
    JobLogs:  newSQLJobLogStore(...),
    Accounts: newSQLAccountStore(...),
    Sessions: newSQLSessionStore(...),
    Stats:    newSQLStatStore(...),
})
SetCoordinator(newSQLCoordinator(...))
```

业务层（`node/`、`web/`、`bin/csctl`）以及测试可以通过 `DefaultRepository()` /
`DefaultCoordinator()` 或 `NewNodeWithServices` 使用注入的实现。
