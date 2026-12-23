package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/shunfei/cronsun"

	entsql "entgo.io/ent/dialect/sql"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/ent"
	"github.com/shunfei/cronsun/ent/instruction"
	"github.com/shunfei/cronsun/ent/notice"
	"github.com/shunfei/cronsun/log"
)

// sqlCoordinator 是基于 SQL 的协调器实现：分布式锁、低频指令/通知表与执行中任务状态。
type sqlCoordinator struct {
	backend *sqlBackend
}

func newSQLCoordinator(b *sqlBackend) *sqlCoordinator {
	return &sqlCoordinator{backend: b}
}

type sqlLock struct {
	coord *sqlCoordinator
	key   string
	owner string
	ttl   time.Duration

	mu       sync.Mutex
	released bool
}

func (l *sqlLock) KeepAlive(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return errors.New("lock has been released")
	}
	var (
		query string
		args  []any
	)
	switch l.coord.backend.dialect {
	case dialectMySQL:
		q := newSQLTimeBuilder(dialectMySQL)
		exp := q.nowPlus(l.ttl)
		keyArg := q.bind(l.key)
		ownerArg := q.bind(l.owner)
		nowExpr := q.now()
		query = "UPDATE job_locks SET expire_at = " + exp + " WHERE lock_key = " + keyArg +
			" AND owner = " + ownerArg + " AND expire_at > " + nowExpr
		query, args = q.finish(query)
	case dialectPostgres:
		q := newSQLTimeBuilder(dialectPostgres)
		exp := q.nowPlus(l.ttl)
		keyArg := q.bind(l.key)
		ownerArg := q.bind(l.owner)
		query = `UPDATE "job_locks" SET "expire_at" = ` + exp + ` WHERE "lock_key" = ` + keyArg +
			` AND "owner" = ` + ownerArg + ` AND "expire_at" > ` + q.now()
		query, args = q.finish(query)
	default:
		now := time.Now().UTC()
		newExpire := now.Add(l.ttl)
		query = `UPDATE job_locks SET expire_at = ? WHERE lock_key = ? AND owner = ? AND expire_at > ?`
		args = []any{newExpire, l.key, l.owner, now}
	}
	res, err := l.coord.backend.db.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: lock has expired or been lost", cronsun.ErrLockLost)
	}
	return nil
}

func (l *sqlLock) Unlock(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	l.released = true
	query := rebind(l.coord.backend.dialect,
		"DELETE FROM job_locks WHERE lock_key = ? AND owner = ?")
	_, err := l.coord.backend.db.ExecContext(ctx, query, l.key, l.owner)
	return err
}

func (c *sqlCoordinator) acquireWithOwner(ctx context.Context, key, owner string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, errors.New("lock ttl must be positive")
	}
	fullKey := conf.Get().Lock + key

	var (
		query string
		args  []any
	)
	switch c.backend.dialect {
	case dialectMySQL:
		// MySQL 的 ON DUPLICATE KEY UPDATE 按赋值顺序求值：owner 的 IF 条件必须读取旧的
		// expire_at，因此 owner 赋值要放在 expire_at 之前，后续重构不要调整顺序。
		q := newSQLTimeBuilder(dialectMySQL)
		fullArg := q.bind(fullKey)
		ownerArg := q.bind(owner)
		expExpr := q.nowPlus(ttl)
		nowExpr := q.now()
		query = "INSERT INTO `job_locks` (`lock_key`, `owner`, `expire_at`) VALUES (" + fullArg + ", " + ownerArg + ", " + expExpr + ") " +
			"ON DUPLICATE KEY UPDATE `owner` = IF(`expire_at` <= " + nowExpr + ", VALUES(`owner`), `owner`), " +
			"`expire_at` = IF(`expire_at` <= " + nowExpr + ", VALUES(`expire_at`), `expire_at`)"
		query, args = q.finish(query)
	case dialectPostgres:
		q := newSQLTimeBuilder(dialectPostgres)
		fullArg := q.bind(fullKey)
		ownerArg := q.bind(owner)
		expExpr := q.nowPlus(ttl)
		nowExpr := q.now()
		query = `INSERT INTO "job_locks" ("lock_key", "owner", "expire_at") VALUES (` + fullArg + `, ` + ownerArg + `, ` + expExpr + `) ` +
			`ON CONFLICT ("lock_key") DO UPDATE SET "owner" = excluded."owner", "expire_at" = excluded."expire_at" ` +
			`WHERE "job_locks"."expire_at" <= ` + nowExpr
		query, args = q.finish(query)
	default:
		now := time.Now().UTC()
		expireAt := now.Add(ttl)
		query = `INSERT INTO "job_locks" ("lock_key", "owner", "expire_at") VALUES (?, ?, ?) ` +
			`ON CONFLICT ("lock_key") DO UPDATE SET "owner" = excluded."owner", "expire_at" = excluded."expire_at" ` +
			`WHERE "job_locks"."expire_at" <= ?`
		args = []any{fullKey, owner, expireAt, now}
	}

	res, err := c.backend.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	if c.backend.dialect == dialectMySQL {
		// MySQL 在开启 clientFoundRows 时 affected rows 语义不可靠，直接回查 owner。
		var currentOwner string
		if err := c.backend.db.QueryRowContext(ctx,
			"SELECT owner FROM job_locks WHERE lock_key = ?", fullKey).Scan(&currentOwner); err != nil {
			return false, err
		}
		return currentOwner == owner, nil
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (c *sqlCoordinator) Acquire(ctx context.Context, key string, ttl time.Duration) (cronsun.Lock, bool, error) {
	owner := newRecordID()
	ok, err := c.acquireWithOwner(ctx, key, owner, ttl)
	if err != nil || !ok {
		return nil, false, err
	}
	return &sqlLock{
		coord: c,
		key:   conf.Get().Lock + key,
		owner: owner,
		ttl:   ttl,
	}, true, nil
}

// AcquireToken 实现 LockTokenLocker：返回持有者 token 供无状态代理续期/解锁。
func (c *sqlCoordinator) AcquireToken(ctx context.Context, key string, ttl time.Duration) (token string, ok bool, err error) {
	owner := newRecordID()
	ok, err = c.acquireWithOwner(ctx, key, owner, ttl)
	if err != nil || !ok {
		return "", ok, err
	}
	return owner, true, nil
}

// KeepAliveToken 实现 LockTokenLocker。
func (c *sqlCoordinator) KeepAliveToken(ctx context.Context, key, token string, ttl time.Duration) error {
	lock := &sqlLock{
		coord: c,
		key:   conf.Get().Lock + key,
		owner: token,
		ttl:   ttl,
	}
	return lock.KeepAlive(ctx)
}

// UnlockToken 实现 LockTokenLocker。
func (c *sqlCoordinator) UnlockToken(ctx context.Context, key, token string) error {
	lock := &sqlLock{
		coord: c,
		key:   conf.Get().Lock + key,
		owner: token,
	}
	return lock.Unlock(ctx)
}

// appendInstruction 将低频控制指令（once/csctl）写入 instructions 表。
// MySQL/PostgreSQL 下通过内部锁行串行化提交顺序，保证自增 ID 与可见顺序一致。
func (c *sqlCoordinator) appendInstruction(ctx context.Context, kind string, payload any) error {
	p, err := marshalPayload(payload)
	if err != nil {
		return err
	}
	tx, err := c.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := c.backend.serializeWrites(ctx, tx, sqlSerializeInstructions); err != nil {
		return err
	}
	if _, err := tx.Instruction.Create().
		SetKind(kind).
		SetPayload(p).
		Save(ctx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	cronsun.NotifyInstructionsAvailable()
	return nil
}

// appendNotice 将通知消息写入 notices 表，使用独立串行锁行，避免与手动指令互相阻塞。
func (c *sqlCoordinator) appendNotice(ctx context.Context, payload any) error {
	p, err := marshalPayload(payload)
	if err != nil {
		return err
	}
	tx, err := c.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := c.backend.serializeWrites(ctx, tx, sqlSerializeNotices); err != nil {
		return err
	}
	if _, err := tx.Notice.Create().
		SetPayload(p).
		Save(ctx); err != nil {
		return err
	}
	return tx.Commit()
}

func (c *sqlCoordinator) PutOnce(ctx context.Context, group, jobID, nodeID string) error {
	evt := cronsun.OnceEvent{Group: group, JobID: jobID, NodeID: nodeID}
	return c.appendInstruction(ctx, cronsun.InstructionOnce, evt)
}

func (c *sqlCoordinator) PutCsctl(ctx context.Context, cmd *cronsun.CsctlCmd) error {
	if cmd == nil || cronsun.NodeCmdMax <= cmd.Cmd || cmd.Cmd <= cronsun.NodeCmdUnknown {
		return cronsun.ErrInvalidNodeCmd
	}
	return c.appendInstruction(ctx, cronsun.InstructionCsctl, cmd)
}

func (c *sqlCoordinator) Notify(ctx context.Context, nodeID string, msg *cronsun.Message) error {
	return c.appendNotice(ctx, msg)
}

func (c *sqlCoordinator) LatestInstructionID(ctx context.Context) (int64, error) {
	id, err := c.backend.client.Instruction.Query().
		Order(instruction.ByID(entsql.OrderDesc())).
		FirstID(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return 0, nil
		}
		return 0, err
	}
	return int64(id), nil
}

func (c *sqlCoordinator) PollInstructions(ctx context.Context, afterID int64, limit int) ([]cronsun.Instruction, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := c.backend.client.Instruction.Query().
		Where(instruction.IDGT(int(afterID))).
		Order(instruction.ByID(entsql.OrderAsc())).
		Limit(limit).
		All(ctx)
	if err != nil {
		return nil, err
	}
	list := make([]cronsun.Instruction, len(rows))
	for i, e := range rows {
		list[i] = cronsun.Instruction{
			ID:        int64(e.ID),
			Kind:      e.Kind,
			Payload:   e.Payload,
			CreatedAt: e.CreatedAt,
		}
	}
	return list, nil
}

func (c *sqlCoordinator) LatestNoticeID(ctx context.Context) (int64, error) {
	id, err := c.backend.client.Notice.Query().
		Order(notice.ByID(entsql.OrderDesc())).
		FirstID(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return 0, nil
		}
		return 0, err
	}
	return int64(id), nil
}

func (c *sqlCoordinator) PollNotices(ctx context.Context, afterID int64, limit int) ([]cronsun.Notice, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := c.backend.client.Notice.Query().
		Where(notice.IDGT(int(afterID))).
		Order(notice.ByID(entsql.OrderAsc())).
		Limit(limit).
		All(ctx)
	if err != nil {
		return nil, err
	}
	list := make([]cronsun.Notice, len(rows))
	for i, e := range rows {
		list[i] = cronsun.Notice{
			ID:        int64(e.ID),
			Payload:   e.Payload,
			CreatedAt: e.CreatedAt,
		}
	}
	return list, nil
}

type procQueryScanner interface {
	Scan(dest ...any) error
}

func scanProcess(sc procQueryScanner) (*cronsun.Process, error) {
	var (
		nodeID, group, jobID, procID string
		start                        time.Time
		killed                       bool
		expire                       sql.NullTime
	)
	if err := sc.Scan(&nodeID, &group, &jobID, &procID, &start, &killed, &expire); err != nil {
		return nil, err
	}
	p := &cronsun.Process{
		ID:     procID,
		JobID:  jobID,
		Group:  group,
		NodeID: nodeID,
	}
	p.Time = start.UTC()
	p.Killed = killed
	return p, nil
}

const procSelectColumns = "node_id, job_group, job_id, proc_id, start_time, killed, expire_at"

func (c *sqlCoordinator) GetProc(ctx context.Context, p *cronsun.Process) (*cronsun.Process, error) {
	if p == nil {
		return nil, errors.New("nil process")
	}
	q := newSQLTimeBuilder(c.backend.dialect)
	query := "SELECT " + procSelectColumns + " FROM procs WHERE node_id = " + q.bind(p.NodeID) +
		" AND job_group = " + q.bind(p.Group) +
		" AND job_id = " + q.bind(p.JobID) +
		" AND proc_id = " + q.bind(p.ID) +
		" AND (expire_at IS NULL OR expire_at > " + q.now() + ")"
	query, args := q.finish(query)
	proc, err := scanProcess(c.backend.db.QueryRowContext(ctx, query, args...))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// 清理已过期的同 key 记录，保持与（原 ent 实现）一致的惰性删除语义。
			dq := newSQLTimeBuilder(c.backend.dialect)
			del := "DELETE FROM procs WHERE node_id = " + dq.bind(p.NodeID) + //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
				" AND job_group = " + dq.bind(p.Group) +
				" AND job_id = " + dq.bind(p.JobID) +
				" AND proc_id = " + dq.bind(p.ID) +
				" AND expire_at IS NOT NULL AND expire_at <= " + dq.now()
			del, delArgs := dq.finish(del)
			_, _ = c.backend.db.ExecContext(ctx, del, delArgs...)
			return nil, cronsun.ErrNotFound
		}
		return nil, err
	}
	return proc, nil
}

func (c *sqlCoordinator) ListProcs(ctx context.Context, nodeID string) ([]*cronsun.Process, error) {
	q := newSQLTimeBuilder(c.backend.dialect)
	query := "SELECT " + procSelectColumns + " FROM procs WHERE (expire_at IS NULL OR expire_at > " + q.now() + ")" //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
	if nodeID != "" {
		query += " AND node_id = " + q.bind(nodeID)
	}
	query += " ORDER BY node_id ASC, job_group ASC, job_id ASC, proc_id ASC"
	query, args := q.finish(query)
	rows, err := c.backend.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	procs := make([]*cronsun.Process, 0, 4)
	for rows.Next() {
		p, err := scanProcess(rows)
		if err != nil {
			return nil, err
		}
		procs = append(procs, p)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return procs, nil
}

func (c *sqlCoordinator) PutProc(ctx context.Context, p *cronsun.Process) error {
	if p == nil {
		return errors.New("nil process")
	}
	ttl := conf.Get().ProcTTL
	return retryUniqueWrite(func() error {
		q := newSQLTimeBuilder(c.backend.dialect)
		nodeArg := q.bind(p.NodeID)
		groupArg := q.bind(p.Group)
		jobArg := q.bind(p.JobID)
		procArg := q.bind(p.ID)
		startArg := q.bind(utcTime(p.Time))
		killedArg := q.bind(p.Killed)
		expireExpr := "NULL"
		if ttl > 0 {
			expireExpr = q.nowPlus(time.Duration(ttl+2) * time.Second)
		}
		var query string
		switch c.backend.dialect {
		case dialectMySQL:
			query = "INSERT INTO `procs` (`node_id`, `job_group`, `job_id`, `proc_id`, `start_time`, `killed`, `expire_at`) " +
				"VALUES (" + nodeArg + ", " + groupArg + ", " + jobArg + ", " + procArg + ", " + startArg + ", " + killedArg + ", " + expireExpr + ") " +
				"ON DUPLICATE KEY UPDATE `start_time` = VALUES(`start_time`), `killed` = VALUES(`killed`), `expire_at` = VALUES(`expire_at`)"
		default:
			query = "INSERT INTO procs (node_id, job_group, job_id, proc_id, start_time, killed, expire_at) " +
				"VALUES (" + nodeArg + ", " + groupArg + ", " + jobArg + ", " + procArg + ", " + startArg + ", " + killedArg + ", " + expireExpr + ") " +
				"ON CONFLICT (node_id, job_group, job_id, proc_id) DO UPDATE SET " +
				"start_time = excluded.start_time, killed = excluded.killed, expire_at = excluded.expire_at"
		}
		query, args := q.finish(query)
		_, err := c.backend.db.ExecContext(ctx, query, args...)
		return err
	})
}

func (c *sqlCoordinator) MarkProcKilled(ctx context.Context, p *cronsun.Process) error {
	if p == nil {
		return errors.New("nil process")
	}
	q := newSQLTimeBuilder(c.backend.dialect)
	query := "UPDATE procs SET killed = " + q.bind(true) + //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
		" WHERE node_id = " + q.bind(p.NodeID) +
		" AND job_group = " + q.bind(p.Group) +
		" AND job_id = " + q.bind(p.JobID) +
		" AND proc_id = " + q.bind(p.ID) +
		" AND (expire_at IS NULL OR expire_at > " + q.now() + ")"
	query, args := q.finish(query)
	res, err := c.backend.db.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return cronsun.ErrNotFound
	}
	cronsun.NotifyProcKilled(p.NodeID)
	return nil
}

func (c *sqlCoordinator) DeleteProc(ctx context.Context, p *cronsun.Process) error {
	if p == nil {
		return nil
	}
	query := rebind(c.backend.dialect,
		"DELETE FROM procs WHERE node_id = ? AND job_group = ? AND job_id = ? AND proc_id = ?")
	_, err := c.backend.db.ExecContext(ctx, query, p.NodeID, p.Group, p.JobID, p.ID)
	return err
}

func (c *sqlCoordinator) CountRunning(ctx context.Context, nodeID, group, jobID string) (int64, error) {
	q := newSQLTimeBuilder(c.backend.dialect)
	query := "SELECT COUNT(*) FROM procs WHERE node_id = " + q.bind(nodeID) +
		" AND job_group = " + q.bind(group) +
		" AND job_id = " + q.bind(jobID) +
		" AND (expire_at IS NULL OR expire_at > " + q.now() + ")"
	query, args := q.finish(query)
	var n int64
	if err := c.backend.db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// RefreshProcs 刷新节点下执行中任务的过期时间；ProcTTL<=0 时清除过期时间。
func (c *sqlCoordinator) RefreshProcs(ctx context.Context, nodeID string) error {
	if nodeID == "" {
		return nil
	}
	ttl := conf.Get().ProcTTL
	if ttl <= 0 {
		query := rebind(c.backend.dialect, "UPDATE procs SET expire_at = NULL WHERE node_id = ?")
		_, err := c.backend.db.ExecContext(ctx, query, nodeID)
		return err
	}
	q := newSQLTimeBuilder(c.backend.dialect)
	query := "UPDATE procs SET expire_at = " + q.nowPlus(time.Duration(ttl+2)*time.Second) + //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
		" WHERE node_id = " + q.bind(nodeID)
	query, args := q.finish(query)
	_, err := c.backend.db.ExecContext(ctx, query, args...)
	return err
}

func (c *sqlCoordinator) expireAll(ctx context.Context) {
	q := newSQLTimeBuilder(c.backend.dialect)
	query := "DELETE FROM procs WHERE expire_at IS NOT NULL AND expire_at <= " + q.now() //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
	query, args := q.finish(query)
	if _, err := c.backend.db.ExecContext(ctx, query, args...); err != nil && ctx.Err() == nil {
		log.Warnf("expire procs err: %s", err.Error())
	}

	q = newSQLTimeBuilder(c.backend.dialect)
	query = "DELETE FROM sessions WHERE expire_at <= " + q.now()
	query, args = q.finish(query)
	if _, err := c.backend.db.ExecContext(ctx, query, args...); err != nil && ctx.Err() == nil {
		log.Warnf("expire sessions err: %s", err.Error())
	}

	q = newSQLTimeBuilder(c.backend.dialect)
	query = "DELETE FROM job_locks WHERE expire_at <= " + q.now() +
		" AND lock_key NOT IN (" + q.bind(sqlSerializeInstructions) + ", " + q.bind(sqlSerializeNotices) + ")"
	query, args = q.finish(query)
	if _, err := c.backend.db.ExecContext(ctx, query, args...); err != nil && ctx.Err() == nil {
		log.Warnf("expire job locks err: %s", err.Error())
	}
}
