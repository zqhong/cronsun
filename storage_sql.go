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

	mysql "github.com/go-sql-driver/mysql" // 注册 mysql 数据库驱动并识别其错误码。
	"github.com/lib/pq"                    // 注册 postgres 数据库驱动并识别其错误码。
	_ "github.com/mattn/go-sqlite3"        // 注册 sqlite3 数据库驱动。

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/ent"
	"github.com/shunfei/cronsun/ent/instruction"
	"github.com/shunfei/cronsun/ent/joblock"
	"github.com/shunfei/cronsun/log"
)

const (
	dialectSQLite3  = "sqlite3"
	dialectMySQL    = "mysql"
	dialectPostgres = "postgres"

	// 内部串行化锁：MySQL/PostgreSQL 的自增 ID 在事务提交前分配，
	// 写 instructions 的事务必须先更新对应行以串行化提交顺序，避免轮询游标跳过未提交指令。
	sqlSerializeInstructions = "__cronsun_internal_instructions"

	// sweeperInterval 与指令清理周期，仅由 web 进程启动。
	sweeperInterval            = 2 * time.Second
	instructionCleanupInterval = 10 * time.Minute
	instructionRetention       = 24 * time.Hour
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

	drv := entsql.OpenDB(driver, db)
	client := ent.NewClient(ent.Driver(drv))
	if err := client.Schema.Create(ctx); err != nil {
		_ = client.Close()
		_ = db.Close()
		return nil, err
	}

	backend := &sqlBackend{
		client:  client,
		db:      db,
		dialect: driver,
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
		func() error { _, err := s.client.Instruction.Delete().Exec(ctx); return err },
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
				Where(joblock.LockKeyNotIn(sqlSerializeInstructions)).
				Exec(ctx)
			return err
		},
		func() error { _, err := s.client.Proc.Delete().Exec(ctx); return err },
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
		s.wg.Wait()
		err = errors.Join(s.client.Close(), s.db.Close())
	})
	return err
}

// CleanupInstructions 分批删除早于 before 的指令/通知记录，避免 instructions 表无限增长，
// 也避免单条大 DELETE 长时间锁表。
func (s *SQLStorage) CleanupInstructions(ctx context.Context, before time.Time) error {
	size := cleanupBatchSize
	if size <= 0 {
		size = 1
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ids, err := s.client.Instruction.Query().
			Where(instruction.CreatedAtLT(before)).
			Order(instruction.ByID()).
			Limit(size).
			IDs(ctx)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		if _, err := s.client.Instruction.Delete().Where(instruction.IDIn(ids...)).Exec(ctx); err != nil {
			return err
		}
		if len(ids) < size {
			return nil
		}
	}
}

// StartSweeper 启动后台过期清理任务（执行中进程、会话、过期锁与历史指令）。
// 该任务幂等且应仅由 web 进程调用，避免每个 node 进程重复执行。
func (s *SQLStorage) StartSweeper() {
	s.sweeperOnce.Do(func() {
		s.wg.Go(func() {
			ticker := time.NewTicker(sweeperInterval)
			defer ticker.Stop()
			cleanupTicker := time.NewTicker(instructionCleanupInterval)
			defer cleanupTicker.Stop()
			for {
				select {
				case <-s.stopCh:
					return
				case <-ticker.C:
					s.coord.expireAll(context.Background())
				case <-cleanupTicker.C:
					if err := s.CleanupInstructions(context.Background(), time.Now().UTC().Add(-instructionRetention)); err != nil {
						log.Warnf("cleanup instructions err: %s", err.Error())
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

func marshalPayload(payload any) (string, error) {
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
	for _, key := range []string{sqlSerializeInstructions} {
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
			SetExpireAt(time.Now().UTC()).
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
		SetExpireAt(time.Now().UTC()).
		Save(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("internal serialization lock %q is missing", key)
	}
	return nil
}

// cleanupBatchSize 为历史日志/指令分批清理的单批行数。
var cleanupBatchSize = 500

// retryUniqueWrite 在并发写入触发唯一约束冲突或数据库瞬态锁冲突时带退避重试。
func retryUniqueWrite(fn func() error) error {
	const maxAttempts = 5
	var err error
	for attempt := range maxAttempts {
		err = fn()
		if !isRetryableWrite(err) {
			return err
		}
		if attempt == maxAttempts-1 {
			break
		}
		time.Sleep(time.Duration(attempt+1) * 10 * time.Millisecond)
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
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
		return true
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code == "23505" {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicate entry") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "unique failed")
}

// IsUniqueViolation 供上层把唯一约束冲突映射为 HTTP 409 等语义。
func IsUniqueViolation(err error) bool {
	return isUniqueViolation(err)
}

// isRetryableWrite 判断写失败是否属于可重试的唯一冲突或瞬态锁冲突。
func isRetryableWrite(err error) bool {
	if err == nil {
		return false
	}
	if isUniqueViolation(err) {
		return true
	}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && (mysqlErr.Number == 1205 || mysqlErr.Number == 1213) {
		return true
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && (pqErr.Code == "40001" || pqErr.Code == "40P01") {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "database table is locked") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "deadlock") ||
		strings.Contains(msg, "lock wait timeout") ||
		strings.Contains(msg, "could not serialize access")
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
	if e.ExpireAt != nil {
		n.ExpireAt = *e.ExpireAt
	}
	return n
}

func utcTime(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.UTC()
}

func timePtrIfNotZero(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	t = t.UTC()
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
