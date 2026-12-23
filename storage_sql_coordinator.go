package cronsun

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	entsql "entgo.io/ent/dialect/sql"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/ent"
	"github.com/shunfei/cronsun/ent/instruction"
	"github.com/shunfei/cronsun/ent/predicate"
	"github.com/shunfei/cronsun/ent/proc"
	"github.com/shunfei/cronsun/ent/session"
	"github.com/shunfei/cronsun/log"
)

// sqlCoordinator 是基于 SQL 的协调器实现：分布式锁、低频指令表与执行中任务状态。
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
	now := time.Now().UTC()
	newExpire := now.Add(l.ttl)
	query := rebind(l.coord.backend.dialect,
		"UPDATE job_locks SET expire_at = ? WHERE lock_key = ? AND owner = ? AND expire_at > ?")
	res, err := l.coord.backend.db.ExecContext(ctx, query, newExpire, l.key, l.owner, now)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: lock has expired or been lost", ErrLockLost)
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

func (c *sqlCoordinator) Acquire(ctx context.Context, key string, ttl time.Duration) (Lock, bool, error) {
	if ttl <= 0 {
		return nil, false, errors.New("lock ttl must be positive")
	}
	fullKey := conf.Get().Lock + key
	now := time.Now().UTC()
	expireAt := now.Add(ttl)
	owner := newRecordID()

	var query string
	var args []any
	switch c.backend.dialect {
	case dialectMySQL:
		// MySQL 的 ON DUPLICATE KEY UPDATE 按赋值顺序求值：owner 的 IF 条件必须读取旧的
		// expire_at，因此 owner 赋值要放在 expire_at 之前，后续重构不要调整顺序。
		query = "INSERT INTO `job_locks` (`lock_key`, `owner`, `expire_at`) VALUES (?, ?, ?) " +
			"ON DUPLICATE KEY UPDATE `owner` = IF(`expire_at` <= ?, VALUES(`owner`), `owner`), " +
			"`expire_at` = IF(`expire_at` <= ?, VALUES(`expire_at`), `expire_at`)"
		args = []any{fullKey, owner, expireAt, now, now}
	case dialectPostgres:
		query = `INSERT INTO "job_locks" ("lock_key", "owner", "expire_at") VALUES ($1, $2, $3) ` +
			`ON CONFLICT ("lock_key") DO UPDATE SET "owner" = excluded."owner", "expire_at" = excluded."expire_at" ` +
			`WHERE "job_locks"."expire_at" <= $4`
		args = []any{fullKey, owner, expireAt, now}
	default:
		query = `INSERT INTO "job_locks" ("lock_key", "owner", "expire_at") VALUES (?, ?, ?) ` +
			`ON CONFLICT ("lock_key") DO UPDATE SET "owner" = excluded."owner", "expire_at" = excluded."expire_at" ` +
			`WHERE "job_locks"."expire_at" <= ?`
		args = []any{fullKey, owner, expireAt, now}
	}

	res, err := c.backend.db.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	if c.backend.dialect == dialectMySQL {
		// MySQL 在开启 clientFoundRows 时 affected rows 语义不可靠，直接回查 owner。
		var currentOwner string
		if err := c.backend.db.QueryRowContext(ctx,
			"SELECT owner FROM job_locks WHERE lock_key = ?", fullKey).Scan(&currentOwner); err != nil {
			return nil, false, err
		}
		if currentOwner != owner {
			return nil, false, nil
		}
		return &sqlLock{
			coord: c,
			key:   fullKey,
			owner: owner,
			ttl:   ttl,
		}, true, nil
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, false, err
	}
	if n == 0 {
		return nil, false, nil
	}
	return &sqlLock{
		coord: c,
		key:   fullKey,
		owner: owner,
		ttl:   ttl,
	}, true, nil
}

// appendInstruction 将低频指令/通知写入 instructions 表。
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
	return tx.Commit()
}

func (c *sqlCoordinator) PutOnce(ctx context.Context, group, jobID, nodeID string) error {
	evt := OnceEvent{Group: group, JobID: jobID, NodeID: nodeID}
	return c.appendInstruction(ctx, InstructionOnce, evt)
}

func (c *sqlCoordinator) PutCsctl(ctx context.Context, cmd *CsctlCmd) error {
	if cmd == nil || NodeCmdMax <= cmd.Cmd || cmd.Cmd <= NodeCmdUnknown {
		return ErrInvalidNodeCmd
	}
	return c.appendInstruction(ctx, InstructionCsctl, cmd)
}

func (c *sqlCoordinator) Notify(ctx context.Context, nodeID string, msg *Message) error {
	return c.appendInstruction(ctx, InstructionNotice, msg)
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

func (c *sqlCoordinator) PollInstructions(ctx context.Context, afterID int64, limit int) ([]Instruction, error) {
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
	list := make([]Instruction, len(rows))
	for i, e := range rows {
		list[i] = Instruction{
			ID:        int64(e.ID),
			Kind:      e.Kind,
			Payload:   e.Payload,
			CreatedAt: e.CreatedAt,
		}
	}
	return list, nil
}

type procKey struct {
	nodeID string
	group  string
	jobID  string
	procID string
}

func (k procKey) entPredicates() []predicate.Proc {
	return []predicate.Proc{
		proc.NodeIDEQ(k.nodeID),
		proc.JobGroupEQ(k.group),
		proc.JobIDEQ(k.jobID),
		proc.ProcIDEQ(k.procID),
	}
}

func procKeyFromProcess(p *Process) procKey {
	return procKey{nodeID: p.NodeID, group: p.Group, jobID: p.JobID, procID: p.ID}
}

// procExpireAt 根据 ProcTTL 计算执行中任务记录的过期时间；ProcTTL<=0 表示不过期。
func procExpireAt(now time.Time) *time.Time {
	ttl := conf.Get().ProcTTL
	if ttl <= 0 {
		return nil
	}
	t := now.Add(time.Duration(ttl+2) * time.Second)
	return &t
}

func (c *sqlCoordinator) GetProc(ctx context.Context, p *Process) (*Process, error) {
	if p == nil {
		return nil, errors.New("nil process")
	}
	k := procKeyFromProcess(p)
	e, err := c.backend.client.Proc.Query().Where(k.entPredicates()...).Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if isExpired(e.ExpireAt, time.Now().UTC()) {
		_ = c.expireProc(ctx, e, time.Now().UTC())
		return nil, ErrNotFound
	}
	return procFromEnt(e), nil
}

func (c *sqlCoordinator) ListProcs(ctx context.Context, nodeID string) ([]*Process, error) {
	now := time.Now().UTC()
	q := c.backend.client.Proc.Query().
		Where(proc.Or(proc.ExpireAtIsNil(), proc.ExpireAtGT(now)))
	if nodeID != "" {
		q = q.Where(proc.NodeIDEQ(nodeID))
	}
	rows, err := q.Order(
		proc.ByNodeID(entsql.OrderAsc()),
		proc.ByJobGroup(entsql.OrderAsc()),
		proc.ByJobID(entsql.OrderAsc()),
		proc.ByProcID(entsql.OrderAsc()),
	).All(ctx)
	if err != nil {
		return nil, err
	}
	procs := make([]*Process, len(rows))
	for i, e := range rows {
		procs[i] = procFromEnt(e)
	}
	return procs, nil
}

func (c *sqlCoordinator) PutProc(ctx context.Context, p *Process) error {
	if p == nil {
		return errors.New("nil process")
	}
	expireAt := procExpireAt(time.Now().UTC())
	k := procKeyFromProcess(p)
	return retryUniqueWrite(func() error {
		tx, err := c.backend.client.Tx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		existing, err := tx.Proc.Query().Where(k.entPredicates()...).Only(ctx)
		switch {
		case ent.IsNotFound(err):
			_, err = tx.Proc.Create().
				SetNodeID(p.NodeID).
				SetJobGroup(p.Group).
				SetJobID(p.JobID).
				SetProcID(p.ID).
				SetStartTime(utcTime(p.Time)).
				SetKilled(p.Killed).
				SetNillableExpireAt(expireAt).
				Save(ctx)
		case err != nil:
			return err
		default:
			update := tx.Proc.UpdateOneID(existing.ID).
				SetStartTime(utcTime(p.Time)).
				SetKilled(p.Killed)
			if expireAt != nil {
				update.SetExpireAt(*expireAt)
			} else {
				update.ClearExpireAt()
			}
			_, err = update.Save(ctx)
		}
		if err != nil {
			return err
		}
		return tx.Commit()
	})
}

func (c *sqlCoordinator) MarkProcKilled(ctx context.Context, p *Process) error {
	if p == nil {
		return errors.New("nil process")
	}
	k := procKeyFromProcess(p)
	now := time.Now().UTC()
	preds := append(k.entPredicates(),
		proc.Or(proc.ExpireAtIsNil(), proc.ExpireAtGT(now)),
	)
	n, err := c.backend.client.Proc.Update().
		Where(preds...).
		SetKilled(true).
		Save(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (c *sqlCoordinator) DeleteProc(ctx context.Context, p *Process) error {
	if p == nil {
		return nil
	}
	k := procKeyFromProcess(p)
	_, err := c.backend.client.Proc.Delete().Where(k.entPredicates()...).Exec(ctx)
	return err
}

func (c *sqlCoordinator) expireProc(ctx context.Context, e *ent.Proc, now time.Time) error {
	_, err := c.backend.client.Proc.Delete().
		Where(proc.IDEQ(e.ID), proc.ExpireAtNotNil(), proc.ExpireAtLTE(now)).
		Exec(ctx)
	return err
}

func (c *sqlCoordinator) CountRunning(ctx context.Context, nodeID, group, jobID string) (int64, error) {
	now := time.Now().UTC()
	n, err := c.backend.client.Proc.Query().
		Where(
			proc.NodeIDEQ(nodeID),
			proc.JobGroupEQ(group),
			proc.JobIDEQ(jobID),
			proc.Or(proc.ExpireAtIsNil(), proc.ExpireAtGT(now)),
		).
		Count(ctx)
	return int64(n), err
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
	expireAt := time.Now().UTC().Add(time.Duration(ttl+2) * time.Second)
	query := rebind(c.backend.dialect, "UPDATE procs SET expire_at = ? WHERE node_id = ?")
	_, err := c.backend.db.ExecContext(ctx, query, expireAt, nodeID)
	return err
}

func (c *sqlCoordinator) expireAll(ctx context.Context) {
	now := time.Now().UTC()

	procs, err := c.backend.client.Proc.Query().
		Where(proc.ExpireAtNotNil(), proc.ExpireAtLTE(now)).
		All(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Warnf("expire procs err: %s", err.Error())
		}
	} else {
		for _, e := range procs {
			if err := c.expireProc(ctx, e, now); err != nil && ctx.Err() == nil {
				log.Warnf("expire proc[%s] err: %s", e.ID, err.Error())
			}
		}
	}

	if _, err := c.backend.client.Session.Delete().Where(session.ExpireAtLTE(now)).Exec(ctx); err != nil && ctx.Err() == nil {
		log.Warnf("expire sessions err: %s", err.Error())
	}

	query := rebind(c.backend.dialect, "DELETE FROM job_locks WHERE expire_at <= ? AND lock_key NOT IN (?)")
	if _, err := c.backend.db.ExecContext(ctx, query, now, sqlSerializeInstructions); err != nil && ctx.Err() == nil {
		log.Warnf("expire job locks err: %s", err.Error())
	}
}
