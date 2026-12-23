package cronsun

import (
	"context"
	"sync"
	"time"
)

// Repository 聚合持久化仓储接口。
// 业务层只依赖这里的接口，当前默认实现为基于 ent 的 SQL 存储（sqlite3/mysql/postgres）。
type Repository struct {
	Jobs     JobStore
	Groups   GroupStore
	Nodes    NodeStore
	JobLogs  JobLogStore
	Accounts AccountStore
	Sessions SessionStore
	Stats    StatStore
	Revision RevisionStore
	// Snapshot 可选：控制面按节点推送裁剪后的配置快照。
	Snapshot SnapshotFetcher
	// Events 可选：控制面长连接事件推送，用于替代高频轮询。
	Events EventWatcher
}

// JobStore 负责任务的持久化 CRUD 与乐观锁。
// Get/List 返回的 Job.Version 为当前版本号，Update 时传入期望版本号。
type JobStore interface {
	Get(ctx context.Context, group, id string) (*Job, error)
	// List 返回指定 group 的任务；group 为空时返回所有任务，按 key 排序。
	List(ctx context.Context, group string) ([]*Job, error)
	// Put 无条件创建或覆盖任务，并回填新的 Version。
	Put(ctx context.Context, job *Job) error
	// Update 以乐观锁更新任务：version 必须与当前版本一致，否则返回 ErrValueMayChanged。
	// version 为 0 时退化为无条件写入，保持与历史 PutWithModRev 语义一致。
	Update(ctx context.Context, job *Job, version int64) error
	Delete(ctx context.Context, group, id string) error
	// Move 在单个事务内把任务从 oldGroup 迁移到 job.Group，避免中途失败丢失原任务。
	// version 大于 0 时校验乐观锁，不匹配返回 ErrValueMayChanged。
	Move(ctx context.Context, job *Job, oldGroup string, version int64) error
	Count(ctx context.Context) (int64, error)
	// ListGroups 返回所有出现过任务的 job group 名称，升序去重。
	ListGroups(ctx context.Context) ([]string, error)
}

// GroupStore 负责节点分组的持久化 CRUD 与乐观锁。
type GroupStore interface {
	Get(ctx context.Context, id string) (*Group, error)
	// List 返回所有分组，按 ID 排序。
	List(ctx context.Context) ([]*Group, error)
	Put(ctx context.Context, group *Group) error
	Update(ctx context.Context, group *Group, version int64) error
	Delete(ctx context.Context, id string) error
	Count(ctx context.Context) (int64, error)
}

// NodeStore 负责节点生命周期信息（存活状态、IP、主机名、心跳过期时间等）的持久化。
type NodeStore interface {
	Get(ctx context.Context, id string) (*Node, error)
	List(ctx context.Context) ([]*Node, error)
	Delete(ctx context.Context, id string) error
	IsAlive(ctx context.Context, id string) (bool, error)
	// Upsert 写入节点元信息。在线节点的过期时间仅由 Touch 维护，
	// 离线（Alived=false）时清空过期时间。
	Upsert(ctx context.Context, node *Node) error
	// Touch 按 ttl 为节点续期并标记在线，过期时间由存储层统一使用数据库时间计算；
	// 节点记录不存在时返回 false。
	Touch(ctx context.Context, id string, ttl time.Duration) (bool, error)
	// MarkOffline 仅当节点仍为在线且心跳已过期时将其标记为离线并返回 true，
	// 用于多 Web 实例下节点掉线告警去重。
	MarkOffline(ctx context.Context, id string) (bool, error)
	// ListExpired 返回仍标记在线但心跳已过期的节点，用于掉线告警扫描。
	ListExpired(ctx context.Context) ([]*Node, error)
}

// JobLogFilter 描述日志查询条件，避免业务层直接拼装底层数据库查询语句。
type JobLogFilter struct {
	// Hostnames/Names 为不区分大小写的模糊包含匹配，多个条件之间为 OR。
	Hostnames    []string
	Names        []string
	IPs          []string
	JobIDs       []string
	Begin        time.Time // BeginTime >= Begin
	EndExclusive time.Time // EndTime < EndExclusive
	FailedOnly   bool
}

// SortOrder 描述日志列表按 BeginTime 的排序方向。
type SortOrder int

const (
	SortAsc SortOrder = iota
	SortDesc
)

// LogListOptions 描述日志列表分页与排序。
type LogListOptions struct {
	Page     int
	PageSize int
	Order    SortOrder
}

// LogNodeRefUpdate 用于升级历史日志中的节点引用信息；空字段表示不修改。
type LogNodeRefUpdate struct {
	OldNodeID string
	NewNodeID string
	Hostname  string
	IP        string
}

// JobRef 唯一标识一个任务：同一 job.ID 允许存在于不同 job.Group 中。
type JobRef struct {
	Group string
	ID    string
}

// Key 返回任务的组合运行期/映射 key。
func (r JobRef) Key() string {
	return r.Group + "/" + r.ID
}

// JobLogStore 负责任务执行日志、最新日志及清理。
type JobLogStore interface {
	Get(ctx context.Context, id string) (*JobLog, error)
	// List 查询历史日志（不返回 command/output 大字段），返回列表与总数。
	List(ctx context.Context, filter JobLogFilter, opts LogListOptions) (list []*JobLog, total int, err error)
	// ListLatest 查询每个节点上每个任务的最新日志。
	ListLatest(ctx context.Context, filter JobLogFilter, opts LogListOptions) (list []*JobLatestLog, total int, err error)
	// LatestByJobs 返回指定任务的最新日志，以 JobRef.Key()（group + "/" + id）为 key，
	// 避免不同分组下相同 job.ID 互相覆盖。
	LatestByJobs(ctx context.Context, jobs []JobRef) (map[string]*JobLatestLog, error)
	// Create 保存执行日志并更新对应任务的最新日志；日志 ID 为空时由实现生成。
	Create(ctx context.Context, log *JobLog) error
	// Cleanup 清理已过期日志。
	Cleanup(ctx context.Context, now time.Time, expiration time.Duration) error
	// UpdateNodeRefs 批量更新历史日志中的节点信息。
	UpdateNodeRefs(ctx context.Context, update LogNodeRefUpdate) error
	// EnsureIndex 初始化存储层索引（SQL 后端可实现为迁移或空操作）。
	EnsureIndex(ctx context.Context) error
}

// AccountQuery 描述账号查询条件，零值表示不过滤。
type AccountQuery struct {
	Role   Role
	Status UserStatus
}

// AccountUpdate 描述账号部分更新；nil 字段表示不修改。
type AccountUpdate struct {
	Email    *string
	Role     *Role
	Status   *UserStatus
	Password *string
	Salt     *string
	Session  *string
}

// Empty 返回是否没有任何待更新字段。
func (u AccountUpdate) Empty() bool {
	return u.Email == nil && u.Role == nil && u.Status == nil &&
		u.Password == nil && u.Salt == nil && u.Session == nil
}

// AccountStore 负责账号的持久化 CRUD。
type AccountStore interface {
	List(ctx context.Context, query AccountQuery) ([]*Account, error)
	GetByEmail(ctx context.Context, email string) (*Account, error)
	// Create 创建账号；ID 为空时由实现生成新 ID。
	Create(ctx context.Context, account *Account) error
	Update(ctx context.Context, email string, update AccountUpdate) error
	Ban(ctx context.Context, email string) error
	EnsureIndex(ctx context.Context) error
}

// SessionStore 负责会话数据的持久化与过期。
type SessionStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, data []byte, ttl time.Duration) error
	// Touch 仅在会话存在且未过期时延长其过期时间，不能重新创建已删除的会话。
	Touch(ctx context.Context, key string, ttl time.Duration) (bool, error)
	Delete(ctx context.Context, key string) error
}

// RevisionStore 暴露任务/分组配置的全局单调版本号，供节点对账短路全量拉取。
type RevisionStore interface {
	// Revision 返回当前配置版本号；版本行未初始化时返回 ErrNotFound。
	Revision(ctx context.Context) (int64, error)
}

// NodeSnapshot 是按节点裁剪后的配置快照。
type NodeSnapshot struct {
	// Revision 为快照对应的全局配置版本号；0 表示版本未知，节点不应据此跳过后续拉取。
	Revision int64
	// NotModified 为 true 时表示 revision 未变化，Groups/Jobs 为空。
	NotModified bool
	Groups      []*Group
	Jobs        []*Job
}

// SnapshotFetcher 按节点拉取配置快照；控制面可通过 RPC 实现以减少节点全量查库。
type SnapshotFetcher interface {
	FetchSnapshot(ctx context.Context, nodeID string, revision int64, revisionKnown bool) (*NodeSnapshot, error)
}

// JobLogReporter 可选地合并日志写入与统计累计为一次上报（如节点通过控制面 API 上报）。
type JobLogReporter interface {
	Report(ctx context.Context, log *JobLog, date string, success bool) error
}

// StatStore 负责任务执行统计。
type StatStore interface {
	JobStat(ctx context.Context) (*StatExecuted, error)
	JobDailyStats(ctx context.Context, begin, end time.Time) ([]*StatExecuted, error)
	// IncrJobStat 为指定日期累计一次任务执行结果。
	IncrJobStat(ctx context.Context, date string, success bool) error
}

var (
	serviceMu    sync.RWMutex
	defaultRepo  *Repository
	defaultCoord Coordinator
)

// SetRepository 设置默认仓储实现，供 Init 及测试注入使用。
func SetRepository(repo *Repository) {
	serviceMu.Lock()
	defaultRepo = repo
	serviceMu.Unlock()
}

// DefaultRepository 返回当前默认仓储实现。
func DefaultRepository() *Repository {
	serviceMu.RLock()
	repo := defaultRepo
	serviceMu.RUnlock()
	return repo
}

// SetCoordinator 设置默认协调器实现，供 Init 及测试注入使用。
func SetCoordinator(coord Coordinator) {
	serviceMu.Lock()
	defaultCoord = coord
	serviceMu.Unlock()
}

// DefaultCoordinator 返回当前默认协调器实现。
func DefaultCoordinator() Coordinator {
	serviceMu.RLock()
	coord := defaultCoord
	serviceMu.RUnlock()
	return coord
}
