package cronsun

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	entsql "entgo.io/ent/dialect/sql"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/ent"
	"github.com/shunfei/cronsun/ent/change"
	"github.com/shunfei/cronsun/ent/nodealert"
	"github.com/shunfei/cronsun/ent/nodepresence"
	"github.com/shunfei/cronsun/ent/predicate"
	"github.com/shunfei/cronsun/ent/proc"
	"github.com/shunfei/cronsun/ent/session"
	"github.com/shunfei/cronsun/log"
)

type sqlCoordinator struct {
	backend      *sqlBackend
	pollInterval time.Duration
}

func newSQLCoordinator(b *sqlBackend) *sqlCoordinator {
	return &sqlCoordinator{backend: b, pollInterval: 100 * time.Millisecond}
}

type sqlLease struct {
	coord *sqlCoordinator
	id    string
	ttl   time.Duration

	mu        sync.Mutex
	expireAt  time.Time
	revoked   bool
	presences map[string]struct{}
	procs     map[procKey]struct{}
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

func (l *sqlLease) checkActiveLocked(now time.Time) (time.Time, error) {
	if l.revoked {
		return time.Time{}, errors.New("lease has been revoked")
	}
	if !l.expireAt.After(now) {
		return time.Time{}, errors.New("lease has expired")
	}
	return l.expireAt, nil
}

func (l *sqlLease) KeepAlive(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	if _, err := l.checkActiveLocked(now); err != nil {
		return err
	}
	newExpire := now.Add(l.ttl)
	l.expireAt = newExpire

	client := l.coord.backend.client
	for nodeID := range l.presences {
		if _, err := client.NodePresence.Update().
			Where(nodepresence.NodeIDEQ(nodeID)).
			SetExpireAt(newExpire).
			Save(ctx); err != nil {
			return err
		}
	}
	for k := range l.procs {
		if _, err := client.Proc.Update().
			Where(k.entPredicates()...).
			SetExpireAt(newExpire).
			Save(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (l *sqlLease) Revoke(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.revoked {
		return nil
	}
	l.revoked = true

	var errs []error
	for nodeID := range l.presences {
		if err := l.coord.deleteNodePresence(ctx, nodeID); err != nil {
			errs = append(errs, err)
		}
	}
	for k := range l.procs {
		if err := l.coord.deleteProcByKey(ctx, k); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *sqlCoordinator) GrantLease(ctx context.Context, ttl time.Duration) (Lease, error) {
	if ttl <= 0 {
		return nil, errors.New("lease ttl must be positive")
	}
	return &sqlLease{
		coord:     c,
		id:        newRecordID(),
		ttl:       ttl,
		expireAt:  time.Now().Add(ttl),
		presences: make(map[string]struct{}),
		procs:     make(map[procKey]struct{}),
	}, nil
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
	now := time.Now()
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
		return errors.New("lock has expired or been lost")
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
	fullKey := conf.Config.Lock + key
	now := time.Now()
	expireAt := now.Add(ttl)
	owner := newRecordID()

	deleteExpired := rebind(c.backend.dialect,
		"DELETE FROM job_locks WHERE lock_key = ? AND expire_at <= ?")
	insertLock := rebind(c.backend.dialect,
		"INSERT INTO job_locks (lock_key, owner, expire_at) VALUES (?, ?, ?)")

	if _, err := c.backend.db.ExecContext(ctx, deleteExpired, fullKey, now); err != nil {
		return nil, false, err
	}
	if _, err := c.backend.db.ExecContext(ctx, insertLock, fullKey, owner, expireAt); err != nil {
		if isUniqueViolation(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return &sqlLock{
		coord: c,
		key:   fullKey,
		owner: owner,
		ttl:   ttl,
	}, true, nil
}

func (c *sqlCoordinator) PutNodePresence(ctx context.Context, nodeID, pid string, lease Lease) error {
	var sl *sqlLease
	var expireAt *time.Time
	if lease != nil {
		var ok bool
		sl, ok = lease.(*sqlLease)
		if !ok {
			return errors.New("lease is not managed by sql coordinator")
		}
		sl.mu.Lock()
		defer sl.mu.Unlock()
		t, err := sl.checkActiveLocked(time.Now())
		if err != nil {
			return err
		}
		expireAt = &t
	}

	tx, err := c.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	existing, err := tx.NodePresence.Query().Where(nodepresence.NodeIDEQ(nodeID)).Only(ctx)
	typ := EventCreate
	switch {
	case ent.IsNotFound(err):
		create := tx.NodePresence.Create().
			SetNodeID(nodeID).
			SetPid(pid).
			SetNillableExpireAt(expireAt)
		_, err = create.Save(ctx)
	case err != nil:
		return err
	default:
		typ = EventModify
		update := tx.NodePresence.UpdateOneID(existing.ID).SetPid(pid)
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
	if err := appendChange(ctx, tx.Client(), sqlTopicNode, nodeID, typ, pid); err != nil {
		return err
	}
	if _, err := tx.NodeAlert.Delete().Where(nodealert.NodeIDEQ(nodeID)).Exec(ctx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if sl != nil {
		sl.presences[nodeID] = struct{}{}
	}
	return nil
}

func (c *sqlCoordinator) GetNodePresence(ctx context.Context, nodeID string) (pid string, exists bool, err error) {
	e, err := c.backend.client.NodePresence.Query().Where(nodepresence.NodeIDEQ(nodeID)).Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return "", false, nil
		}
		return "", false, err
	}
	if isExpired(e.ExpireAt, time.Now()) {
		_ = c.expireNodePresence(ctx, nodeID, time.Now())
		return "", false, nil
	}
	return e.Pid, true, nil
}

func (c *sqlCoordinator) DeleteNodePresence(ctx context.Context, nodeID string) error {
	return c.deleteNodePresence(ctx, nodeID)
}

func (c *sqlCoordinator) deleteNodePresence(ctx context.Context, nodeID string) error {
	tx, err := c.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	n, err := tx.NodePresence.Delete().Where(nodepresence.NodeIDEQ(nodeID)).Exec(ctx)
	if err != nil {
		return err
	}
	if n > 0 {
		if err := appendChange(ctx, tx.Client(), sqlTopicNode, nodeID, EventDelete, nil); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (c *sqlCoordinator) expireNodePresence(ctx context.Context, nodeID string, now time.Time) error {
	tx, err := c.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	n, err := tx.NodePresence.Delete().
		Where(nodepresence.NodeIDEQ(nodeID), nodepresence.ExpireAtNotNil(), nodepresence.ExpireAtLTE(now)).
		Exec(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	if err := appendChange(ctx, tx.Client(), sqlTopicNode, nodeID, EventDelete, nil); err != nil {
		return err
	}
	return tx.Commit()
}

func (c *sqlCoordinator) ListConnectedNodes(ctx context.Context) ([]string, error) {
	now := time.Now()
	rows, err := c.backend.client.NodePresence.Query().
		Where(nodepresence.Or(
			nodepresence.ExpireAtIsNil(),
			nodepresence.ExpireAtGT(now),
		)).
		Order(nodepresence.ByNodeID(entsql.OrderAsc())).
		All(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(rows))
	for _, e := range rows {
		ids = append(ids, e.NodeID)
	}
	return ids, nil
}

func (c *sqlCoordinator) GetProc(ctx context.Context, p *Process) (*Process, error) {
	if p == nil {
		return nil, errors.New("nil process")
	}
	k := procKey{nodeID: p.NodeID, group: p.Group, jobID: p.JobID, procID: p.ID}
	e, err := c.backend.client.Proc.Query().Where(k.entPredicates()...).Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if isExpired(e.ExpireAt, time.Now()) {
		_ = c.expireProc(ctx, e, time.Now())
		return nil, ErrNotFound
	}
	return procFromEnt(e), nil
}

func (c *sqlCoordinator) ListProcs(ctx context.Context, nodeID string) ([]*Process, error) {
	now := time.Now()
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

func (c *sqlCoordinator) PutProc(ctx context.Context, p *Process, lease Lease) error {
	if p == nil {
		return errors.New("nil process")
	}
	var sl *sqlLease
	var expireAt *time.Time
	if lease != nil {
		var ok bool
		sl, ok = lease.(*sqlLease)
		if !ok {
			return errors.New("lease is not managed by sql coordinator")
		}
		sl.mu.Lock()
		defer sl.mu.Unlock()
		t, err := sl.checkActiveLocked(time.Now())
		if err != nil {
			return err
		}
		expireAt = &t
	}

	k := procKey{nodeID: p.NodeID, group: p.Group, jobID: p.JobID, procID: p.ID}
	tx, err := c.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	existing, err := tx.Proc.Query().Where(k.entPredicates()...).Only(ctx)
	typ := EventCreate
	var saved *ent.Proc
	switch {
	case ent.IsNotFound(err):
		create := tx.Proc.Create().
			SetNodeID(p.NodeID).
			SetJobGroup(p.Group).
			SetJobID(p.JobID).
			SetProcID(p.ID).
			SetStartTime(p.Time).
			SetKilled(p.Killed).
			SetNillableExpireAt(expireAt)
		saved, err = create.Save(ctx)
	case err != nil:
		return err
	default:
		typ = EventModify
		update := tx.Proc.UpdateOneID(existing.ID).
			SetStartTime(p.Time).
			SetKilled(p.Killed)
		if expireAt != nil {
			update.SetExpireAt(*expireAt)
		}
		saved, err = update.Save(ctx)
	}
	if err != nil {
		return err
	}
	if err := appendChange(ctx, tx.Client(), sqlTopicProcs, k.entityKey(), typ, procFromEnt(saved)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if sl != nil {
		sl.procs[k] = struct{}{}
	}
	return nil
}

func (k procKey) entityKey() string {
	return k.nodeID + "/" + k.group + "/" + k.jobID + "/" + k.procID
}

func (c *sqlCoordinator) DeleteProc(ctx context.Context, p *Process) error {
	if p == nil {
		return nil
	}
	k := procKey{nodeID: p.NodeID, group: p.Group, jobID: p.JobID, procID: p.ID}
	return c.deleteProcByKey(ctx, k)
}

func (c *sqlCoordinator) deleteProcByKey(ctx context.Context, k procKey) error {
	tx, err := c.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	existing, err := tx.Proc.Query().Where(k.entPredicates()...).Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return tx.Commit()
		}
		return err
	}
	if _, err := tx.Proc.Delete().Where(proc.IDEQ(existing.ID)).Exec(ctx); err != nil {
		return err
	}
	if err := appendChange(ctx, tx.Client(), sqlTopicProcs, k.entityKey(), EventDelete, procFromEnt(existing)); err != nil {
		return err
	}
	return tx.Commit()
}

func (c *sqlCoordinator) expireProc(ctx context.Context, e *ent.Proc, now time.Time) error {
	tx, err := c.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	n, err := tx.Proc.Delete().
		Where(proc.IDEQ(e.ID), proc.ExpireAtNotNil(), proc.ExpireAtLTE(now)).
		Exec(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	k := procKey{nodeID: e.NodeID, group: e.JobGroup, jobID: e.JobID, procID: e.ProcID}
	if err := appendChange(ctx, tx.Client(), sqlTopicProcs, k.entityKey(), EventDelete, procFromEnt(e)); err != nil {
		return err
	}
	return tx.Commit()
}

func (c *sqlCoordinator) CountRunning(ctx context.Context, nodeID, group, jobID string) (int64, error) {
	now := time.Now()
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

func (c *sqlCoordinator) PutOnce(ctx context.Context, group, jobID, nodeID string) error {
	evt := OnceEvent{Group: group, JobID: jobID, NodeID: nodeID}
	return appendChange(ctx, c.backend.client, sqlTopicOnce, group+"/"+jobID, EventCreate, evt)
}

func (c *sqlCoordinator) PutCsctl(ctx context.Context, cmd *CsctlCmd) error {
	if cmd == nil || NodeCmdMax <= cmd.Cmd || cmd.Cmd <= NodeCmdUnknown {
		return ErrInvalidNodeCmd
	}
	return appendChange(ctx, c.backend.client, sqlTopicCsctl, NodeCmds[cmd.Cmd], EventCreate, cmd)
}

func (c *sqlCoordinator) Notify(ctx context.Context, nodeID string, msg *Message) error {
	return appendChange(ctx, c.backend.client, sqlTopicNotices, nodeID, EventCreate, msg)
}

func (c *sqlCoordinator) currentRevision(ctx context.Context) (int, error) {
	id, err := c.backend.client.Change.Query().
		Order(change.ByID(entsql.OrderDesc())).
		FirstID(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return 0, nil
		}
		return 0, err
	}
	return id, nil
}

func watchTopic[T any](ctx context.Context, c *sqlCoordinator, topic string, conv func(*ent.Change) (T, bool)) (<-chan T, error) {
	rev, err := c.currentRevision(ctx)
	if err != nil {
		return nil, err
	}
	out := make(chan T, 16)
	go func() {
		defer close(out)
		last := rev
		ticker := time.NewTicker(c.pollInterval)
		defer ticker.Stop()
		for {
			for {
				select {
				case <-c.backend.done:
					return
				default:
				}
				rows, err := c.backend.client.Change.Query().
					Where(change.TopicEQ(topic), change.IDGT(last)).
					Order(change.ByID(entsql.OrderAsc())).
					Limit(200).
					All(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					select {
					case <-c.backend.done:
						return
					default:
					}
					log.Warnf("watch %s err: %s", topic, err.Error())
					break
				}
				if len(rows) == 0 {
					break
				}
				for _, row := range rows {
					last = row.ID
					ev, ok := conv(row)
					if !ok {
						continue
					}
					if !emitEvent(ctx, out, ev) {
						return
					}
				}
				if len(rows) < 200 {
					break
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-c.backend.done:
				return
			case <-ticker.C:
			}
		}
	}()
	return out, nil
}

func (c *sqlCoordinator) WatchJobs(ctx context.Context) (<-chan JobEvent, error) {
	return watchTopic(ctx, c, sqlTopicJobs, func(row *ent.Change) (JobEvent, bool) {
		typ := EventType(row.EventType)
		if typ == EventDelete {
			return JobEvent{Type: EventDelete, ID: row.EntityKey}, true
		}
		jb := new(Job)
		if err := json.Unmarshal([]byte(row.Payload), jb); err != nil {
			log.Warnf("err: %s, change: %d", err.Error(), row.ID)
			return JobEvent{}, false
		}
		if err := jb.Valid(); err != nil {
			log.Warnf("err: %s, change: %d", err.Error(), row.ID)
			return JobEvent{}, false
		}
		jb.alone()
		return JobEvent{Type: typ, Job: jb}, true
	})
}

func (c *sqlCoordinator) WatchGroups(ctx context.Context) (<-chan GroupEvent, error) {
	return watchTopic(ctx, c, sqlTopicGroups, func(row *ent.Change) (GroupEvent, bool) {
		typ := EventType(row.EventType)
		if typ == EventDelete {
			return GroupEvent{Type: EventDelete, ID: row.EntityKey}, true
		}
		g := new(Group)
		if err := json.Unmarshal([]byte(row.Payload), g); err != nil {
			log.Warnf("err: %s, change: %d", err.Error(), row.ID)
			return GroupEvent{}, false
		}
		return GroupEvent{Type: typ, Group: g}, true
	})
}

func (c *sqlCoordinator) WatchOnce(ctx context.Context) (<-chan OnceEvent, error) {
	return watchTopic(ctx, c, sqlTopicOnce, func(row *ent.Change) (OnceEvent, bool) {
		var evt OnceEvent
		if err := json.Unmarshal([]byte(row.Payload), &evt); err != nil {
			log.Warnf("invalid once event[%d]: %s", row.ID, err.Error())
			return OnceEvent{}, false
		}
		return evt, true
	})
}

func (c *sqlCoordinator) WatchCsctl(ctx context.Context) (<-chan CsctlEvent, error) {
	return watchTopic(ctx, c, sqlTopicCsctl, func(row *ent.Change) (CsctlEvent, bool) {
		cmd := &CsctlCmd{}
		if err := json.Unmarshal([]byte(row.Payload), cmd); err != nil {
			log.Warnf("invalid csctl command[%s], err: %s", row.EntityKey, err.Error())
			return CsctlEvent{}, false
		}
		return CsctlEvent{Cmd: cmd}, true
	})
}

func (c *sqlCoordinator) WatchProcs(ctx context.Context, nodeID string) (<-chan ProcEvent, error) {
	return watchTopic(ctx, c, sqlTopicProcs, func(row *ent.Change) (ProcEvent, bool) {
		p := new(Process)
		if err := json.Unmarshal([]byte(row.Payload), p); err != nil {
			log.Warnf("proc[%s] unmarshal err: %s", row.EntityKey, err.Error())
			return ProcEvent{}, false
		}
		if nodeID != "" && p.NodeID != nodeID {
			return ProcEvent{}, false
		}
		return ProcEvent{Type: EventType(row.EventType), Process: p}, true
	})
}

func (c *sqlCoordinator) WatchNode(ctx context.Context) (<-chan NodeEvent, error) {
	return watchTopic(ctx, c, sqlTopicNode, func(row *ent.Change) (NodeEvent, bool) {
		typ := EventType(row.EventType)
		ev := NodeEvent{Type: typ, ID: row.EntityKey}
		if typ != EventDelete {
			ev.PID = row.Payload
		}
		return ev, true
	})
}

func (c *sqlCoordinator) WatchNotices(ctx context.Context) (<-chan *Message, error) {
	return watchTopic(ctx, c, sqlTopicNotices, func(row *ent.Change) (*Message, bool) {
		msg := new(Message)
		if err := json.Unmarshal([]byte(row.Payload), msg); err != nil {
			log.Warnf("msg[%s] umarshal err: %s", row.Payload, err.Error())
			return nil, false
		}
		return msg, true
	})
}

// ClaimNodeOffline 通过唯一索引保证多 Web 实例下同一节点掉线告警只发送一次。
func (c *sqlCoordinator) ClaimNodeOffline(ctx context.Context, nodeID string) (bool, error) {
	_, err := c.backend.client.NodeAlert.Create().SetNodeID(nodeID).Save(ctx)
	if err != nil {
		if isUniqueViolation(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (c *sqlCoordinator) expireAll(ctx context.Context) {
	now := time.Now()

	presences, err := c.backend.client.NodePresence.Query().
		Where(nodepresence.ExpireAtNotNil(), nodepresence.ExpireAtLTE(now)).
		All(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Warnf("expire node presences err: %s", err.Error())
		}
	} else {
		for _, e := range presences {
			if err := c.expireNodePresence(ctx, e.NodeID, now); err != nil && ctx.Err() == nil {
				log.Warnf("expire node presence[%s] err: %s", e.NodeID, err.Error())
			}
		}
	}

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

	query := rebind(c.backend.dialect, "DELETE FROM job_locks WHERE expire_at <= ?")
	if _, err := c.backend.db.ExecContext(ctx, query, now); err != nil && ctx.Err() == nil {
		log.Warnf("expire job locks err: %s", err.Error())
	}
}
