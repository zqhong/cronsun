# 存储与协调层

业务代码只依赖 `Repository`（持久化仓储）与 `Coordinator`（分布式协调）两组接口，
底层由基于 [ent](https://entgo.io/) 的 SQL 实现支撑，支持 `sqlite3` / `mysql` / `postgres`。

## 配置

`conf/files/sql.json`（示例见 `conf/files/sql.json.sample`）：

```json
{
  "Driver": "sqlite3",
  "DSN": "cronsun.db"
}
```

- `Driver` 支持 `sqlite3`、`mysql`、`postgres`（兼容 `sqlite` / `pg` / `postgresql` 别名）。
- `DSN` 优先于 `Host/Port/User/Password/Database` 分项配置。
- **SQLite3 仅支持单机部署**：SQLite 是本地文件锁，无法跨机器共享，Node 与 Web 需要共用同一数据库文件；
  并发写入受单写者限制。多节点集群必须使用 MySQL 或 PostgreSQL。
  配置中 `Cluster=true` 时启动会直接拒绝 `sqlite3`。
- 首次启动会自动执行 ent schema 迁移，无需手工建表。

## Repository（持久化 CRUD + 统计 + 乐观锁）

接口定义见 `repository.go`，SQL 实现位于 `storage_sql_stores.go`：

| 接口 | 表 | 说明 |
| --- | --- | --- |
| `JobStore` | `jobs` | 任务 CRUD、按分组查询、计数；`rules`/`to` 以 JSON 文本保存 |
| `GroupStore` | `node_groups` | 节点分组 CRUD；`node_ids` 以 JSON 文本保存 |
| `NodeStore` | `nodes` | 节点元信息（IP、主机名、存活状态等） |
| `JobLogStore` | `job_logs` / `job_latest_logs` | 执行日志、最新日志、模糊搜索、清理 |
| `AccountStore` | `accounts` | 账号 CRUD，`email` 唯一索引 |
| `SessionStore` | `sessions` | 会话数据与 `expire_at` 过期时间 |
| `StatStore` | `stats` | 任务执行统计，原子 upsert 累加 |

`Job` 与 `Group` 带有 `Version int64` 字段：

- `Get` / `List` 返回的 `Version` 为当前版本号。
- `Update(ctx, obj, version)` 为 CAS 更新，版本不一致返回 `ErrValueMayChanged`；
  `version == 0` 退化为无条件写入。
- `Put(ctx, obj)` 为无条件 upsert，写入后回填新版本号。

## Coordinator（Watch、通知、锁、租约、在线状态）

接口定义见 `coordinator.go`，SQL 实现位于 `storage_sql_coordinator.go`。

### 1. Watch 实时通知

三库没有统一的推送机制，使用 `changes` 表作为增量变更日志（自增 `id` 即全局 revision）：

- 所有写操作在同一事务内写入对应业务表与 `changes` 记录（含 create/modify/delete 事件与墓碑信息）。
- `WatchJobs` / `WatchGroups` / `WatchOnce` / `WatchCsctl` / `WatchProcs` / `WatchNode` /
  `WatchNotices` 从当前 revision 开始按 `topic` 增量轮询，删除事件通过 change 记录完整保留。
- 事件为广播语义：多个消费者可各自收到同一事件（例如多个 Web 实例的 `WatchNode`、所有 Node 的 `WatchOnce`）。
- `Once` / `Csctl` / `Notices` 以轻量队列事件形式写入 `changes`，消费逻辑与历史一致。

### 2. Lease / TTL 租约

租约使用显式 `expire_at` 字段 + 后台巡检：

- 节点在线状态（`node_presences`）、执行中进程（`procs`）、会话（`sessions`）都带过期时间。
- `Lease.KeepAlive` 续期时同步延长关联的节点在线记录与执行中进程记录；
  `Lease.Revoke` 主动清理关联记录并写入删除事件。
- 后台巡检定期清理过期记录；过期节点在线记录被删除后写入 `node` delete 事件，
  由 `monitorNodes` 触发掉线告警。
- 多 Web 实例部署时通过 `node_alerts` 唯一索引原子认领告警，避免同一节点重复告警；
  节点重新注册时清除认领记录。
- 读路径也会过滤过期数据，即使巡检尚未执行也不会返回已过期状态。

### 3. 分布式锁

`job_locks(lock_key, owner, expire_at)`：

- `Acquire` 先清理同 key 的过期锁，再插入新锁；唯一索引冲突表示锁被占用。
- `KindAlone` 通过 `KeepAlive` 在有效期内续期；`KindInterval` 依赖短 TTL 自然过期。
- `Unlock` 仅在 `owner` 匹配时删除锁；锁过期或被抢占后 `KeepAlive` 返回错误。

### 4. 执行中任务

`procs` 表按 `(node_id, job_group, job_id, proc_id)` 唯一，支持按节点/任务过滤、
统计运行数量、强杀标记（`killed`）与租约过期自动清理。

## 接入与测试

`common.go` 的 `Init` 通过 `OpenSQL(conf.Config.Sql)` 打开数据库并组装
`Repository` 与 `Coordinator`。测试可直接使用 SQLite：

```go
store, err := cronsun.OpenSQL(&conf.SQLConfig{Driver: "sqlite3", DSN: ":memory:"})
repo := store.Repository()
coord := store.Coordinator()
```

`go test -tags=integration ./web/...`（`make test-integration`）同样使用临时 SQLite 文件运行接口级集成测试。

`bin/csctl` 的 `backup` / `restore` / `upgrade` / `import` / `ls` 均通过 `Repository` 访问数据，
不再依赖 etcd/mongo 客户端或 KV 结构，可直接用于 SQL 后端；备份 zip 格式保持兼容。
