package cronsun

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	entsql "entgo.io/ent/dialect/sql"

	_ "github.com/go-sql-driver/mysql" // 注册 mysql 数据库驱动。
	_ "github.com/lib/pq"              // 注册 postgres 数据库驱动。
	_ "github.com/mattn/go-sqlite3"    // 注册 sqlite3 数据库驱动。

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/ent"
	"github.com/shunfei/cronsun/ent/change"
	"github.com/shunfei/cronsun/ent/joblock"
	"github.com/shunfei/cronsun/log"
)

const (
	dialectSQLite3  = "sqlite3"
	dialectMySQL    = "mysql"
	dialectPostgres = "postgres"

	// 内部串行化锁：MySQL/PostgreSQL 的自增 ID 在事务提交前分配，
	// 所有写 changes 的事务必须先更新对应行以串行化提交顺序，避免 watcher 跳过未提交事件。
	sqlSerializeChanges = "__cronsun_internal_changes"

	// legacyJobLatestLogLock 是旧版本用于串行化最新日志写入的内部锁，升级后清理。
	legacyJobLatestLogLock = "__cronsun_internal_job_latest_log"

	// sweeperInterval 与 changes 清理周期，仅由 web 进程启动。
	sweeperInterval       = 2 * time.Second
	changeCleanupInterval = 10 * time.Minute
	changeRetention       = 24 * time.Hour

	sqlTopicJobs    = "jobs"
	sqlTopicGroups  = "groups"
	sqlTopicOnce    = "once"
	sqlTopicCsctl   = "csctl"
	sqlTopicProcs   = "procs"
	sqlTopicNode    = "node"
	sqlTopicNotices = "notices"
)

// SQLStorage 聚合 SQL 后端的所有仓储与协调器实现。
type SQLStorage struct {
	backend *sqlBackend
	repo    *Repository
	coord   *sqlCoordinator
	db      *sql.DB
	client  *ent.Client

	stopCh      chan struct{}
	closeOnce   sync.Once
	sweeperOnce sync.Once
	wg          sync.WaitGroup
}

type sqlBackend struct {
	client  *ent.Client
	db      *sql.DB
	dialect string
	done    chan struct{}
	ctx     context.Context //nolint:containedctx // 共享变更轮询的生命周期上下文
	cancel  context.CancelFunc
}

// OpenSQL 打开 SQL 数据库、执行 ent 迁移并返回 SQL 存储实现。
func OpenSQL(cfg *conf.SQLConfig) (*SQLStorage, error) {
	driver, dsn, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	dsn = normalizeSQLiteDSN(driver, dsn)

	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}

	maxOpen := cfg.MaxOpenConns
	if driver == dialectSQLite3 && isSQLiteMemoryDSN(dsn) {
		maxOpen = 1
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(time.Duration(cfg.ConnMaxLifetime) * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}

	if err := dedupeJobLatestLogs(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}

	drv := entsql.OpenDB(driver, db)
	client := ent.NewClient(ent.Driver(drv))
	if err := client.Schema.Create(ctx); err != nil {
		_ = client.Close()
		_ = db.Close()
		return nil, err
	}

	feedCtx, feedCancel := context.WithCancel(context.Background())
	backend := &sqlBackend{
		client:  client,
		db:      db,
		dialect: driver,
		done:    make(chan struct{}),
		ctx:     feedCtx,
		cancel:  feedCancel,
	}
	coord := newSQLCoordinator(backend)
	s := &SQLStorage{
		backend: backend,
		db:      db,
		client:  client,
		coord:   coord,
		stopCh:  make(chan struct{}),
	}
	if err := s.ensureSerializationLocks(ctx); err != nil {
		_ = client.Close()
		_ = db.Close()
		return nil, err
	}
	s.repo = &Repository{
		Jobs:     &sqlJobStore{backend: backend},
		Groups:   &sqlGroupStore{backend: backend},
		Nodes:    &sqlNodeStore{backend: backend},
		JobLogs:  &sqlJobLogStore{backend: backend},
		Accounts: &sqlAccountStore{backend: backend},
		Sessions: &sqlSessionStore{backend: backend},
		Stats:    &sqlStatStore{backend: backend},
	}
	return s, nil
}

// dedupeJobLatestLogs 在建唯一索引前清理历史重复的最新日志，每个 (node_id, job_group, job_id) 仅保留最新一条。
func dedupeJobLatestLogs(ctx context.Context, db *sql.DB) error {
	query := "DELETE FROM job_latest_logs WHERE id NOT IN (" +
		"SELECT keep_id FROM (" +
		"SELECT MAX(id) AS keep_id FROM job_latest_logs GROUP BY node_id, job_group, job_id" +
		") AS keep_rows)"
	_, err := db.ExecContext(ctx, query)
	if err != nil && isMissingTableErr(err) {
		return nil
	}
	return err
}

func isMissingTableErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no such table") ||
		strings.Contains(msg, "doesn't exist") ||
		strings.Contains(msg, "does not exist")
}

func normalizeSQLiteDSN(driver, dsn string) string {
	if driver != dialectSQLite3 {
		return dsn
	}
	// 支持 sqlite3 的常见连接参数，避免并发写入直接返回 SQLITE_BUSY。
	lower := strings.ToLower(dsn)
	params := make([]string, 0, 3)
	if !strings.Contains(lower, "_busy_timeout=") && !strings.Contains(lower, "_timeout=") {
		params = append(params, "_busy_timeout=5000")
	}
	if !strings.Contains(lower, "_foreign_keys=") && !strings.Contains(lower, "_fk=") {
		params = append(params, "_foreign_keys=on")
	}
	if !isSQLiteMemoryDSN(dsn) && !strings.Contains(lower, "_journal_mode=") && !strings.Contains(lower, "_journal=") {
		params = append(params, "_journal_mode=WAL")
	}
	if len(params) == 0 {
		return dsn
	}
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	return dsn + sep + strings.Join(params, "&")
}

func isSQLiteMemoryDSN(dsn string) bool {
	if dsn == ":memory:" || strings.HasPrefix(dsn, ":memory:?") {
		return true
	}
	if strings.HasPrefix(dsn, "file::memory:") {
		return true
	}
	if strings.HasPrefix(dsn, "file:") {
		u, err := url.Parse(dsn)
		if err != nil {
			return false
		}
		if u.Opaque == ":memory:" {
			return true
		}
		return u.Query().Get("mode") == "memory"
	}
	return false
}

// Repository 返回由当前 SQL 后端构建的仓储集合。
func (s *SQLStorage) Repository() *Repository {
	return s.repo
}

// Coordinator 返回由当前 SQL 后端构建的协调器。
func (s *SQLStorage) Coordinator() Coordinator {
	return s.coord
}

// Client 返回底层 ent 客户端。
func (s *SQLStorage) Client() *ent.Client {
	return s.client
}

// DB 返回底层 database/sql 连接池。
func (s *SQLStorage) DB() *sql.DB {
	return s.db
}

// Reset 清空所有业务数据与变更日志，主要供测试与初始化场景使用。
func (s *SQLStorage) Reset(ctx context.Context) error {
	var errs []error
	for _, fn := range []func() error{
		func() error { _, err := s.client.Change.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.Job.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.NodeGroup.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.Node.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.JobLog.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.JobLatestLog.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.Account.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.Stat.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.Session.Delete().Exec(ctx); return err },
		func() error {
			_, err := s.client.JobLock.Delete().
				Where(joblock.LockKeyNotIn(sqlSerializeChanges)).
				Exec(ctx)
			return err
		},
		func() error { _, err := s.client.NodePresence.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.Proc.Delete().Exec(ctx); return err },
		func() error { _, err := s.client.NodeAlert.Delete().Exec(ctx); return err },
	} {
		if err := fn(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := s.ensureSerializationLocks(ctx); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// Close 停止后台巡检并关闭数据库连接。
func (s *SQLStorage) Close() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.stopCh)
		close(s.backend.done)
		s.backend.cancel()
		s.wg.Wait()
		err = errors.Join(s.client.Close(), s.db.Close())
	})
	return err
}

// CleanupChanges 删除早于 before 的变更事件记录，避免 changes 表无限增长。
func (s *SQLStorage) CleanupChanges(ctx context.Context, before time.Time) error {
	_, err := s.client.Change.Delete().Where(change.CreatedAtLT(before)).Exec(ctx)
	return err
}

// StartSweeper 启动后台过期清理任务（节点在线记录、执行中进程、会话、过期锁与变更记录）。
// 该任务幂等且应仅由 web 进程调用，避免每个 node 进程重复执行。
func (s *SQLStorage) StartSweeper() {
	s.sweeperOnce.Do(func() {
		s.wg.Go(func() {
			ticker := time.NewTicker(sweeperInterval)
			defer ticker.Stop()
			cleanupTicker := time.NewTicker(changeCleanupInterval)
			defer cleanupTicker.Stop()
			for {
				select {
				case <-s.stopCh:
					return
				case <-ticker.C:
					s.coord.expireAll(context.Background())
				case <-cleanupTicker.C:
					if err := s.CleanupChanges(context.Background(), time.Now().Add(-changeRetention)); err != nil {
						log.Warnf("cleanup changes err: %s", err.Error())
					}
				}
			}
		})
	})
}

func newRecordID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return hex.EncodeToString(b[:])
}

func marshalChangePayload(payload any) (string, error) {
	var p string
	switch v := payload.(type) {
	case nil:
	case string:
		p = v
	case []byte:
		p = string(v)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return "", err
		}
		p = string(b)
	}
	return p, nil
}

func (s *SQLStorage) ensureSerializationLocks(ctx context.Context) error {
	if _, err := s.client.JobLock.Delete().
		Where(joblock.LockKeyEQ(legacyJobLatestLogLock)).
		Exec(ctx); err != nil {
		return err
	}
	for _, key := range []string{sqlSerializeChanges} {
		_, err := s.client.JobLock.Query().Where(joblock.LockKeyEQ(key)).Only(ctx)
		if err == nil {
			continue
		}
		if !ent.IsNotFound(err) {
			return err
		}
		_, err = s.client.JobLock.Create().
			SetLockKey(key).
			SetOwner("cronsun-internal").
			SetExpireAt(time.Now()).
			Save(ctx)
		if err != nil && !isUniqueViolation(err) {
			return err
		}
	}
	return nil
}

// serializeWrites 在同一事务内更新内部锁行，串行化关键写事务的提交顺序。
// SQLite 只有单个写者，写锁本身保证提交顺序与自增 ID 顺序一致。
func (b *sqlBackend) serializeWrites(ctx context.Context, tx *ent.Tx, key string) error {
	if b.dialect == dialectSQLite3 {
		return nil
	}
	n, err := tx.JobLock.Update().
		Where(joblock.LockKeyEQ(key)).
		SetOwner("serialize-" + newRecordID()).
		SetExpireAt(time.Now()).
		Save(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("internal serialization lock %q is missing", key)
	}
	return nil
}

func (b *sqlBackend) appendChange(ctx context.Context, tx *ent.Tx, topic, key string, typ EventType, payload any) error {
	if err := b.serializeWrites(ctx, tx, sqlSerializeChanges); err != nil {
		return err
	}
	p, err := marshalChangePayload(payload)
	if err != nil {
		return err
	}
	_, err = tx.Change.Create().
		SetTopic(topic).
		SetEntityKey(key).
		SetEventType(int(typ)).
		SetPayload(p).
		Save(ctx)
	return err
}

// retryUniqueWrite 在并发创建引发唯一约束冲突时重试，重试通常会走到更新分支。
func retryUniqueWrite(fn func() error) error {
	var err error
	for range 3 {
		err = fn()
		if !isUniqueViolation(err) {
			return err
		}
	}
	return err
}

func rebind(dialect, query string) string {
	if dialect != dialectPostgres {
		return query
	}
	var b strings.Builder
	n := 0
	for i := range len(query) {
		if query[i] == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteByte(query[i])
	}
	return b.String()
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	if ent.IsConstraintError(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicate entry") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "unique failed")
}

func emitEvent[T any](ctx context.Context, ch chan<- T, ev T) bool {
	select {
	case ch <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

func jobRulesJSON(job *Job) (rules, to string, err error) {
	rb, err := json.Marshal(job.Rules)
	if err != nil {
		return "", "", err
	}
	tb, err := json.Marshal(job.To)
	if err != nil {
		return "", "", err
	}
	return string(rb), string(tb), nil
}

func entJobToJob(e *ent.Job) (*Job, error) {
	job := &Job{
		ID:            e.JobID,
		Name:          e.Name,
		Group:         e.JobGroup,
		Command:       e.Command,
		User:          e.RunUser,
		Pause:         e.Pause,
		Timeout:       e.Timeout,
		Parallels:     e.Parallels,
		Retry:         e.Retry,
		Interval:      e.RetryInterval,
		Kind:          e.Kind,
		AvgTime:       e.AvgTime,
		FailNotify:    e.FailNotify,
		LogExpiration: e.LogExpiration,
		Version:       e.Version,
	}
	if strings.TrimSpace(e.Rules) != "" {
		if err := json.Unmarshal([]byte(e.Rules), &job.Rules); err != nil {
			return nil, fmt.Errorf("job[%s/%s] umarshal rules err: %w", e.JobGroup, e.JobID, err)
		}
	}
	if strings.TrimSpace(e.To) != "" {
		if err := json.Unmarshal([]byte(e.To), &job.To); err != nil {
			return nil, fmt.Errorf("job[%s/%s] umarshal to err: %w", e.JobGroup, e.JobID, err)
		}
	}
	job.splitCmd()
	return job, nil
}

func groupNodeIDsJSON(g *Group) (string, error) {
	b, err := json.Marshal(g.NodeIDs)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func entGroupToGroup(e *ent.NodeGroup) (*Group, error) {
	g := &Group{
		ID:      e.GroupID,
		Name:    e.Name,
		Version: e.Version,
	}
	if strings.TrimSpace(e.NodeIds) != "" {
		if err := json.Unmarshal([]byte(e.NodeIds), &g.NodeIDs); err != nil {
			return nil, fmt.Errorf("group[%s] umarshal err: %w", e.GroupID, err)
		}
	}
	return g, nil
}

func jobLogFromEnt(e *ent.JobLog) *JobLog {
	l := &JobLog{
		ID:        e.LogID,
		JobID:     e.JobID,
		JobGroup:  e.JobGroup,
		User:      e.RunUser,
		Name:      e.Name,
		Node:      e.NodeID,
		Hostname:  e.Hostname,
		IP:        e.IP,
		Command:   e.Command,
		Output:    e.Output,
		Success:   e.Success,
		BeginTime: e.BeginTime,
		EndTime:   e.EndTime,
	}
	if e.Cleanup != nil {
		l.Cleanup = *e.Cleanup
	}
	return l
}

func jobLogListFromEnt(e *ent.JobLog) *JobLog {
	l := jobLogFromEnt(e)
	l.Command = ""
	l.Output = ""
	return l
}

func jobLatestLogFromEnt(e *ent.JobLatestLog) *JobLatestLog {
	logID := e.RefLogID
	if logID == "" {
		logID = e.LogID
	}
	latest := &JobLatestLog{RefLogID: logID}
	latest.ID = logID
	latest.JobID = e.JobID
	latest.JobGroup = e.JobGroup
	latest.User = e.RunUser
	latest.Name = e.Name
	latest.Node = e.NodeID
	latest.Hostname = e.Hostname
	latest.IP = e.IP
	latest.Command = ""
	latest.Output = ""
	latest.Success = e.Success
	latest.BeginTime = e.BeginTime
	latest.EndTime = e.EndTime
	if e.Cleanup != nil {
		latest.Cleanup = *e.Cleanup
	}
	return latest
}

func accountFromEnt(e *ent.Account) *Account {
	return &Account{
		ID:           e.AccountID,
		Role:         Role(e.Role),
		Email:        e.Email,
		Password:     e.Password,
		Salt:         e.Salt,
		Status:       UserStatus(e.Status),
		Session:      e.Session,
		Unchangeable: e.Unchangeable,
		CreateTime:   e.CreateTime,
	}
}

func statFromEnt(e *ent.Stat) *StatExecuted {
	return &StatExecuted{
		Total:     e.Total,
		Successed: e.Successed,
		Failed:    e.Failed,
		Date:      e.Date,
	}
}

func nodeFromEnt(e *ent.Node) *Node {
	n := &Node{
		ID:       e.NodeID,
		PID:      e.Pid,
		IP:       e.IP,
		Hostname: e.Hostname,
		Version:  e.NodeVersion,
		Alived:   e.Alived,
	}
	if e.UpTime != nil {
		n.UpTime = *e.UpTime
	}
	if e.DownTime != nil {
		n.DownTime = *e.DownTime
	}
	return n
}

func timePtrIfNotZero(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func procFromEnt(e *ent.Proc) *Process {
	return &Process{
		ID:     e.ProcID,
		JobID:  e.JobID,
		Group:  e.JobGroup,
		NodeID: e.NodeID,
		ProcessVal: ProcessVal{ //nolint:modernize // 显式写出嵌入字段类型以保持结构清晰
			Time:   e.StartTime,
			Killed: e.Killed,
		},
	}
}

func isExpired(t *time.Time, now time.Time) bool {
	return t != nil && !t.After(now)
}
