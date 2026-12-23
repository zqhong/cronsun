package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/shunfei/cronsun"

	entsql "entgo.io/ent/dialect/sql"

	"github.com/shunfei/cronsun/ent"
	"github.com/shunfei/cronsun/ent/account"
	"github.com/shunfei/cronsun/ent/job"
	"github.com/shunfei/cronsun/ent/joblatestlog"
	"github.com/shunfei/cronsun/ent/joblog"
	"github.com/shunfei/cronsun/ent/node"
	"github.com/shunfei/cronsun/ent/nodegroup"
	"github.com/shunfei/cronsun/ent/predicate"
	"github.com/shunfei/cronsun/ent/stat"
)

// sqlJobStore 是 JobStore 的 SQL 实现。
type sqlJobStore struct {
	backend *sqlBackend
}

func (s *sqlJobStore) Get(ctx context.Context, group, id string) (*cronsun.Job, error) {
	e, err := s.backend.client.Job.Query().
		Where(job.JobGroupEQ(group), job.JobIDEQ(id)).
		Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return nil, cronsun.ErrNotFound
		}
		return nil, err
	}
	return entJobToJob(e)
}

func (s *sqlJobStore) List(ctx context.Context, group string) ([]*cronsun.Job, error) {
	q := s.backend.client.Job.Query()
	if group != "" {
		q = q.Where(job.JobGroupEQ(group))
	}
	rows, err := q.Order(job.ByJobGroup(entsql.OrderAsc()), job.ByJobID(entsql.OrderAsc())).All(ctx)
	if err != nil {
		return nil, err
	}
	jobs := make([]*cronsun.Job, 0, len(rows))
	for _, e := range rows {
		j, err := entJobToJob(e)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, nil
}

func (s *sqlJobStore) Put(ctx context.Context, jb *cronsun.Job) error {
	rules, to, err := jobRulesJSON(jb)
	if err != nil {
		return err
	}
	return retryUniqueWrite(func() error {
		tx, err := s.backend.client.Tx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		existing, err := tx.Job.Query().Where(job.JobGroupEQ(jb.Group), job.JobIDEQ(jb.ID)).Only(ctx)
		var saved *ent.Job
		switch {
		case ent.IsNotFound(err):
			saved, err = tx.Job.Create().
				SetJobGroup(jb.Group).
				SetJobID(jb.ID).
				SetName(jb.Name).
				SetCommand(jb.Command).
				SetRunUser(jb.User).
				SetRules(rules).
				SetPause(jb.Pause).
				SetTimeout(jb.Timeout).
				SetParallels(jb.Parallels).
				SetRetry(jb.Retry).
				SetRetryInterval(jb.Interval).
				SetKind(jb.Kind).
				SetAvgTime(jb.AvgTime).
				SetFailNotify(jb.FailNotify).
				SetTo(to).
				SetLogExpiration(jb.LogExpiration).
				SetVersion(1).
				Save(ctx)
		case err != nil:
			return err
		default:
			saved, err = tx.Job.UpdateOneID(existing.ID).
				SetName(jb.Name).
				SetCommand(jb.Command).
				SetRunUser(jb.User).
				SetRules(rules).
				SetPause(jb.Pause).
				SetTimeout(jb.Timeout).
				SetParallels(jb.Parallels).
				SetRetry(jb.Retry).
				SetRetryInterval(jb.Interval).
				SetKind(jb.Kind).
				SetAvgTime(jb.AvgTime).
				SetFailNotify(jb.FailNotify).
				SetTo(to).
				SetLogExpiration(jb.LogExpiration).
				SetVersion(existing.Version + 1).
				Save(ctx)
		}
		if err != nil {
			return err
		}
		if err := bumpConfigRevision(ctx, tx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		jb.Version = saved.Version
		cronsun.NotifyConfigChanged()
		return nil
	})
}

func (s *sqlJobStore) Move(ctx context.Context, jb *cronsun.Job, oldGroup string, version int64) error {
	if oldGroup == jb.Group {
		if version > 0 {
			return s.Update(ctx, jb, version)
		}
		return s.Put(ctx, jb)
	}
	rules, to, err := jobRulesJSON(jb)
	if err != nil {
		return err
	}
	tx, err := s.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	existing, err := tx.Job.Query().Where(job.JobGroupEQ(oldGroup), job.JobIDEQ(jb.ID)).Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return cronsun.ErrNotFound
		}
		return err
	}
	if version > 0 && existing.Version != version {
		return cronsun.ErrValueMayChanged
	}
	if _, err := tx.Job.Delete().Where(job.IDEQ(existing.ID)).Exec(ctx); err != nil {
		return err
	}
	if _, err := tx.JobLatestLog.Delete().
		Where(joblatestlog.JobGroupEQ(oldGroup), joblatestlog.JobIDEQ(jb.ID)).
		Exec(ctx); err != nil {
		return err
	}
	saved, err := tx.Job.Create().
		SetJobGroup(jb.Group).
		SetJobID(jb.ID).
		SetName(jb.Name).
		SetCommand(jb.Command).
		SetRunUser(jb.User).
		SetRules(rules).
		SetPause(jb.Pause).
		SetTimeout(jb.Timeout).
		SetParallels(jb.Parallels).
		SetRetry(jb.Retry).
		SetRetryInterval(jb.Interval).
		SetKind(jb.Kind).
		SetAvgTime(jb.AvgTime).
		SetFailNotify(jb.FailNotify).
		SetTo(to).
		SetLogExpiration(jb.LogExpiration).
		// 迁移也必须递增版本，否则节点按 Version 对账会认为配置未变化而继续执行旧任务。
		SetVersion(existing.Version + 1).
		Save(ctx)
	if err != nil {
		return err
	}
	if err := bumpConfigRevision(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	jb.Version = saved.Version
	cronsun.NotifyConfigChanged()
	return nil
}

func (s *sqlJobStore) Update(ctx context.Context, jb *cronsun.Job, version int64) error {
	if version == 0 {
		return s.Put(ctx, jb)
	}
	rules, to, err := jobRulesJSON(jb)
	if err != nil {
		return err
	}
	tx, err := s.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	n, err := tx.Job.Update().
		Where(job.JobGroupEQ(jb.Group), job.JobIDEQ(jb.ID), job.VersionEQ(version)).
		SetName(jb.Name).
		SetCommand(jb.Command).
		SetRunUser(jb.User).
		SetRules(rules).
		SetPause(jb.Pause).
		SetTimeout(jb.Timeout).
		SetParallels(jb.Parallels).
		SetRetry(jb.Retry).
		SetRetryInterval(jb.Interval).
		SetKind(jb.Kind).
		SetAvgTime(jb.AvgTime).
		SetFailNotify(jb.FailNotify).
		SetTo(to).
		SetLogExpiration(jb.LogExpiration).
		SetVersion(version + 1).
		Save(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		return cronsun.ErrValueMayChanged
	}
	if err := bumpConfigRevision(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	jb.Version = version + 1
	cronsun.NotifyConfigChanged()
	return nil
}

func (s *sqlJobStore) Delete(ctx context.Context, group, id string) error {
	tx, err := s.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	n, err := tx.Job.Delete().Where(job.JobGroupEQ(group), job.JobIDEQ(id)).Exec(ctx)
	if err != nil {
		return err
	}
	if n > 0 {
		if _, err := tx.JobLatestLog.Delete().
			Where(joblatestlog.JobGroupEQ(group), joblatestlog.JobIDEQ(id)).
			Exec(ctx); err != nil {
			return err
		}
	}
	if err := bumpConfigRevision(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	cronsun.NotifyConfigChanged()
	return nil
}

func (s *sqlJobStore) Count(ctx context.Context) (int64, error) {
	n, err := s.backend.client.Job.Query().Count(ctx)
	return int64(n), err
}

func (s *sqlJobStore) ListGroups(ctx context.Context) ([]string, error) {
	rows, err := s.backend.db.QueryContext(ctx, "SELECT DISTINCT job_group FROM jobs ORDER BY job_group ASC")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	groups := make([]string, 0, 8)
	for rows.Next() {
		var group string
		if err := rows.Scan(&group); err != nil {
			return nil, err
		}
		groups = append(groups, group)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return groups, nil
}

// sqlGroupStore 是 GroupStore 的 SQL 实现。
type sqlGroupStore struct {
	backend *sqlBackend
}

func (s *sqlGroupStore) Get(ctx context.Context, id string) (*cronsun.Group, error) {
	e, err := s.backend.client.NodeGroup.Query().Where(nodegroup.GroupIDEQ(id)).Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return nil, cronsun.ErrNotFound
		}
		return nil, err
	}
	return entGroupToGroup(e)
}

func (s *sqlGroupStore) List(ctx context.Context) ([]*cronsun.Group, error) {
	rows, err := s.backend.client.NodeGroup.Query().Order(nodegroup.ByGroupID(entsql.OrderAsc())).All(ctx)
	if err != nil {
		return nil, err
	}
	groups := make([]*cronsun.Group, 0, len(rows))
	for _, e := range rows {
		g, err := entGroupToGroup(e)
		if err != nil {
			return nil, err
		}
		groups = append(groups, g)
	}
	return groups, nil
}

func (s *sqlGroupStore) Put(ctx context.Context, g *cronsun.Group) error {
	nodeIDs, err := groupNodeIDsJSON(g)
	if err != nil {
		return err
	}
	return retryUniqueWrite(func() error {
		tx, err := s.backend.client.Tx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		existing, err := tx.NodeGroup.Query().Where(nodegroup.GroupIDEQ(g.ID)).Only(ctx)
		var saved *ent.NodeGroup
		switch {
		case ent.IsNotFound(err):
			saved, err = tx.NodeGroup.Create().
				SetGroupID(g.ID).
				SetName(g.Name).
				SetNodeIds(nodeIDs).
				SetVersion(1).
				Save(ctx)
		case err != nil:
			return err
		default:
			saved, err = tx.NodeGroup.UpdateOneID(existing.ID).
				SetName(g.Name).
				SetNodeIds(nodeIDs).
				SetVersion(existing.Version + 1).
				Save(ctx)
		}
		if err != nil {
			return err
		}
		if err := bumpConfigRevision(ctx, tx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		g.Version = saved.Version
		cronsun.NotifyConfigChanged()
		return nil
	})
}

func (s *sqlGroupStore) Update(ctx context.Context, g *cronsun.Group, version int64) error {
	if version == 0 {
		return s.Put(ctx, g)
	}
	nodeIDs, err := groupNodeIDsJSON(g)
	if err != nil {
		return err
	}
	tx, err := s.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	n, err := tx.NodeGroup.Update().
		Where(nodegroup.GroupIDEQ(g.ID), nodegroup.VersionEQ(version)).
		SetName(g.Name).
		SetNodeIds(nodeIDs).
		SetVersion(version + 1).
		Save(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		return cronsun.ErrValueMayChanged
	}
	if err := bumpConfigRevision(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	g.Version = version + 1
	cronsun.NotifyConfigChanged()
	return nil
}

func (s *sqlGroupStore) Delete(ctx context.Context, id string) error {
	tx, err := s.backend.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.NodeGroup.Delete().Where(nodegroup.GroupIDEQ(id)).Exec(ctx); err != nil {
		return err
	}
	if err := bumpConfigRevision(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	cronsun.NotifyConfigChanged()
	return nil
}

func (s *sqlGroupStore) Count(ctx context.Context) (int64, error) {
	n, err := s.backend.client.NodeGroup.Query().Count(ctx)
	return int64(n), err
}

// sqlNodeStore 是 NodeStore 的 SQL 实现。
type sqlNodeStore struct {
	backend *sqlBackend
}

func (s *sqlNodeStore) Get(ctx context.Context, id string) (*cronsun.Node, error) {
	e, err := s.backend.client.Node.Query().Where(node.NodeIDEQ(id)).Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return nil, cronsun.ErrNotFound
		}
		return nil, err
	}
	return nodeFromEnt(e), nil
}

func (s *sqlNodeStore) List(ctx context.Context) ([]*cronsun.Node, error) {
	q := newSQLTimeBuilder(s.backend.dialect)
	alivedArg := q.bind(true)
	nowExpr := q.now()
	query := "SELECT node_id, pid, ip, hostname, node_version, up_time, down_time, alived, expire_at, " + //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
		"CASE WHEN alived = " + alivedArg + " AND (expire_at IS NULL OR expire_at > " + nowExpr + ") THEN 1 ELSE 0 END AS connected " +
		"FROM nodes ORDER BY node_id ASC"
	query, args := q.finish(query)
	rows, err := s.backend.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	nodes := make([]*cronsun.Node, 0, 4)
	for rows.Next() {
		n := &cronsun.Node{}
		var up, down, expire sql.NullTime
		var connected any
		if err := rows.Scan(&n.ID, &n.PID, &n.IP, &n.Hostname, &n.Version, &up, &down, &n.Alived, &expire, &connected); err != nil {
			return nil, err
		}
		if up.Valid {
			n.UpTime = up.Time.UTC()
		}
		if down.Valid {
			n.DownTime = down.Time.UTC()
		}
		if expire.Valid {
			n.ExpireAt = expire.Time.UTC()
		}
		n.Connected = sqlBool(connected)
		nodes = append(nodes, n)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return nodes, nil
}

// sqlBool 兼容不同数据库驱动对布尔/整数结果的返回类型。
func sqlBool(v any) bool {
	switch b := v.(type) {
	case bool:
		return b
	case int64:
		return b != 0
	case int:
		return b != 0
	case []byte:
		return string(b) == "1" || strings.EqualFold(string(b), "true")
	case string:
		return b == "1" || strings.EqualFold(b, "true")
	default:
		return false
	}
}

func (s *sqlNodeStore) Upsert(ctx context.Context, n *cronsun.Node) error {
	return retryUniqueWrite(func() error {
		tx, err := s.backend.client.Tx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		existing, err := tx.Node.Query().Where(node.NodeIDEQ(n.ID)).Only(ctx)
		switch {
		case ent.IsNotFound(err):
			_, err = tx.Node.Create().
				SetNodeID(n.ID).
				SetPid(n.PID).
				SetIP(n.IP).
				SetHostname(n.Hostname).
				SetNodeVersion(n.Version).
				SetNillableUpTime(timePtrIfNotZero(n.UpTime)).
				SetNillableDownTime(timePtrIfNotZero(n.DownTime)).
				SetAlived(n.Alived).
				Save(ctx)
		case err != nil:
			return err
		default:
			update := tx.Node.UpdateOneID(existing.ID).
				SetPid(n.PID).
				SetIP(n.IP).
				SetHostname(n.Hostname).
				SetNodeVersion(n.Version).
				SetAlived(n.Alived)
			if up := timePtrIfNotZero(n.UpTime); up != nil {
				update.SetUpTime(*up)
			} else {
				update.ClearUpTime()
			}
			if down := timePtrIfNotZero(n.DownTime); down != nil {
				update.SetDownTime(*down)
			} else {
				update.ClearDownTime()
			}
			// 在线节点的过期时间只由 Touch 按数据库时间维护；离线时清空。
			if !n.Alived {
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

func (s *sqlNodeStore) Delete(ctx context.Context, id string) error {
	n, err := s.backend.client.Node.Delete().Where(node.NodeIDEQ(id)).Exec(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		return cronsun.ErrNotFound
	}
	return nil
}

func (s *sqlNodeStore) IsAlive(ctx context.Context, id string) (bool, error) {
	q := newSQLTimeBuilder(s.backend.dialect)
	query := "SELECT COUNT(*) FROM nodes WHERE node_id = " + q.bind(id) +
		" AND alived = " + q.bind(true) +
		" AND (expire_at IS NULL OR expire_at > " + q.now() + ")"
	query, args := q.finish(query)
	var n int64
	if err := s.backend.db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *sqlNodeStore) Touch(ctx context.Context, id string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		ttl = time.Second
	}
	q := newSQLTimeBuilder(s.backend.dialect)
	query := "UPDATE nodes SET expire_at = " + q.nowPlus(ttl) + //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
		", alived = " + q.bind(true) +
		" WHERE node_id = " + q.bind(id)
	query, args := q.finish(query)
	res, err := s.backend.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *sqlNodeStore) MarkOffline(ctx context.Context, id string) (bool, error) {
	q := newSQLTimeBuilder(s.backend.dialect)
	query := "UPDATE nodes SET alived = " + q.bind(false) + ", expire_at = NULL" + //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
		" WHERE node_id = " + q.bind(id) +
		" AND alived = " + q.bind(true) +
		" AND expire_at IS NOT NULL AND expire_at <= " + q.now()
	query, args := q.finish(query)
	res, err := s.backend.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *sqlNodeStore) ListExpired(ctx context.Context) ([]*cronsun.Node, error) {
	q := newSQLTimeBuilder(s.backend.dialect)
	query := "SELECT node_id, pid, ip, hostname, node_version, up_time, down_time, alived, expire_at " + //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
		"FROM nodes WHERE alived = " + q.bind(true) +
		" AND expire_at IS NOT NULL AND expire_at <= " + q.now() +
		" ORDER BY node_id ASC"
	query, args := q.finish(query)
	rows, err := s.backend.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	nodes := make([]*cronsun.Node, 0, 4)
	for rows.Next() {
		n := &cronsun.Node{}
		var up, down, expire sql.NullTime
		if err := rows.Scan(&n.ID, &n.PID, &n.IP, &n.Hostname, &n.Version, &up, &down, &n.Alived, &expire); err != nil {
			return nil, err
		}
		if up.Valid {
			n.UpTime = up.Time.UTC()
		}
		if down.Valid {
			n.DownTime = down.Time.UTC()
		}
		if expire.Valid {
			n.ExpireAt = expire.Time.UTC()
		}
		nodes = append(nodes, n)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return nodes, nil
}

// sqlJobLogStore 是 JobLogStore 的 SQL 实现。
type sqlJobLogStore struct {
	backend *sqlBackend
}

func jobLogListSkipLimit(opts cronsun.LogListOptions) (skip, limit int) {
	page := max(opts.Page, 1)
	limit = opts.PageSize
	if limit < 1 {
		limit = 50
	}
	return (page - 1) * limit, limit
}

func buildJobLogPredicates(filter cronsun.JobLogFilter) []predicate.JobLog {
	preds := make([]predicate.JobLog, 0, 8)
	textSearch := make([]predicate.JobLog, 0, len(filter.Hostnames)+len(filter.Names))

	for _, k := range filter.Hostnames {
		if k = strings.TrimSpace(k); k != "" {
			textSearch = append(textSearch, joblog.HostnameContainsFold(k))
		}
	}
	for _, k := range filter.Names {
		if k = strings.TrimSpace(k); k != "" {
			textSearch = append(textSearch, joblog.NameContainsFold(k))
		}
	}
	if len(textSearch) > 0 {
		preds = append(preds, joblog.Or(textSearch...))
	}
	if len(filter.IPs) > 0 {
		preds = append(preds, joblog.IPIn(filter.IPs...))
	}
	if len(filter.JobIDs) > 0 {
		preds = append(preds, joblog.JobIDIn(filter.JobIDs...))
	}
	if !filter.Begin.IsZero() {
		preds = append(preds, joblog.BeginTimeGTE(utcTime(filter.Begin)))
	}
	if !filter.EndExclusive.IsZero() {
		preds = append(preds, joblog.EndTimeLT(utcTime(filter.EndExclusive)))
	}
	if filter.FailedOnly {
		preds = append(preds, joblog.SuccessEQ(false))
	}
	return preds
}

func buildJobLatestLogPredicates(filter cronsun.JobLogFilter) []predicate.JobLatestLog {
	preds := make([]predicate.JobLatestLog, 0, 8)
	textSearch := make([]predicate.JobLatestLog, 0, len(filter.Hostnames)+len(filter.Names))

	for _, k := range filter.Hostnames {
		if k = strings.TrimSpace(k); k != "" {
			textSearch = append(textSearch, joblatestlog.HostnameContainsFold(k))
		}
	}
	for _, k := range filter.Names {
		if k = strings.TrimSpace(k); k != "" {
			textSearch = append(textSearch, joblatestlog.NameContainsFold(k))
		}
	}
	if len(textSearch) > 0 {
		preds = append(preds, joblatestlog.Or(textSearch...))
	}
	if len(filter.IPs) > 0 {
		preds = append(preds, joblatestlog.IPIn(filter.IPs...))
	}
	if len(filter.JobIDs) > 0 {
		preds = append(preds, joblatestlog.JobIDIn(filter.JobIDs...))
	}
	if !filter.Begin.IsZero() {
		preds = append(preds, joblatestlog.BeginTimeGTE(utcTime(filter.Begin)))
	}
	if !filter.EndExclusive.IsZero() {
		preds = append(preds, joblatestlog.EndTimeLT(utcTime(filter.EndExclusive)))
	}
	if filter.FailedOnly {
		preds = append(preds, joblatestlog.SuccessEQ(false))
	}
	return preds
}

var jobLogListColumns = []string{
	joblog.FieldID,
	joblog.FieldLogID,
	joblog.FieldJobID,
	joblog.FieldJobGroup,
	joblog.FieldRunUser,
	joblog.FieldName,
	joblog.FieldNodeID,
	joblog.FieldHostname,
	joblog.FieldIP,
	joblog.FieldSuccess,
	joblog.FieldBeginTime,
	joblog.FieldEndTime,
	joblog.FieldCleanup,
}

var jobLatestLogListColumns = []string{
	joblatestlog.FieldID,
	joblatestlog.FieldLogID,
	joblatestlog.FieldRefLogID,
	joblatestlog.FieldJobID,
	joblatestlog.FieldJobGroup,
	joblatestlog.FieldRunUser,
	joblatestlog.FieldName,
	joblatestlog.FieldNodeID,
	joblatestlog.FieldHostname,
	joblatestlog.FieldIP,
	joblatestlog.FieldSuccess,
	joblatestlog.FieldBeginTime,
	joblatestlog.FieldEndTime,
	joblatestlog.FieldCleanup,
}

func (s *sqlJobLogStore) Get(ctx context.Context, id string) (*cronsun.JobLog, error) {
	if id == "" {
		return nil, cronsun.ErrInvalidID
	}
	e, err := s.backend.client.JobLog.Query().Where(joblog.LogIDEQ(id)).Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return nil, cronsun.ErrNotFound
		}
		return nil, err
	}
	return jobLogFromEnt(e), nil
}

func (s *sqlJobLogStore) List(ctx context.Context, filter cronsun.JobLogFilter, opts cronsun.LogListOptions) (list []*cronsun.JobLog, total int, err error) {
	preds := buildJobLogPredicates(filter)
	total, err = s.backend.client.JobLog.Query().Where(preds...).Count(ctx)
	if err != nil {
		return nil, 0, err
	}
	skip, limit := jobLogListSkipLimit(opts)
	orderOpt := entsql.OrderAsc()
	if opts.Order == cronsun.SortDesc {
		orderOpt = entsql.OrderDesc()
	}
	rows, err := s.backend.client.JobLog.Query().
		Select(jobLogListColumns...).
		Where(preds...).
		Order(joblog.ByBeginTime(orderOpt), joblog.ByID(orderOpt)).
		Offset(skip).
		Limit(limit).
		All(ctx)
	if err != nil {
		return nil, 0, err
	}
	list = make([]*cronsun.JobLog, len(rows))
	for i, e := range rows {
		list[i] = jobLogListFromEnt(e)
	}
	return list, total, nil
}

func (s *sqlJobLogStore) ListLatest(ctx context.Context, filter cronsun.JobLogFilter, opts cronsun.LogListOptions) (list []*cronsun.JobLatestLog, total int, err error) {
	preds := buildJobLatestLogPredicates(filter)
	total, err = s.backend.client.JobLatestLog.Query().Where(preds...).Count(ctx)
	if err != nil {
		return nil, 0, err
	}
	skip, limit := jobLogListSkipLimit(opts)
	orderOpt := entsql.OrderAsc()
	if opts.Order == cronsun.SortDesc {
		orderOpt = entsql.OrderDesc()
	}
	rows, err := s.backend.client.JobLatestLog.Query().
		Select(jobLatestLogListColumns...).
		Where(preds...).
		Order(joblatestlog.ByBeginTime(orderOpt), joblatestlog.ByID(orderOpt)).
		Offset(skip).
		Limit(limit).
		All(ctx)
	if err != nil {
		return nil, 0, err
	}
	list = make([]*cronsun.JobLatestLog, len(rows))
	for i, e := range rows {
		list[i] = jobLatestLogFromEnt(e)
	}
	return list, total, nil
}

var latestByJobsBatchSize = 500

func (s *sqlJobLogStore) LatestByJobs(ctx context.Context, jobs []cronsun.JobRef) (map[string]*cronsun.JobLatestLog, error) {
	m := make(map[string]*cronsun.JobLatestLog, len(jobs))
	if len(jobs) == 0 {
		return m, nil
	}
	wanted := make(map[string]struct{}, len(jobs))
	seenIDs := make(map[string]struct{}, len(jobs))
	ids := make([]string, 0, len(jobs))
	for _, ref := range jobs {
		key := ref.Key()
		if _, dup := wanted[key]; dup {
			continue
		}
		wanted[key] = struct{}{}
		if _, seen := seenIDs[ref.ID]; !seen {
			seenIDs[ref.ID] = struct{}{}
			ids = append(ids, ref.ID)
		}
	}
	size := latestByJobsBatchSize
	if size <= 0 {
		size = 500
	}
	for start := 0; start < len(ids); start += size {
		end := min(start+size, len(ids))
		rows, err := s.backend.client.JobLatestLog.Query().
			Select(jobLatestLogListColumns...).
			Where(joblatestlog.JobIDIn(ids[start:end]...)).
			Order(
				joblatestlog.ByBeginTime(entsql.OrderAsc()),
				joblatestlog.ByID(entsql.OrderAsc()),
			).
			All(ctx)
		if err != nil {
			return nil, err
		}
		for _, e := range rows {
			latest := jobLatestLogFromEnt(e)
			key := cronsun.JobRef{Group: latest.JobGroup, ID: latest.JobID}.Key()
			if _, ok := wanted[key]; !ok {
				continue
			}
			m[key] = latest
		}
	}
	return m, nil
}

func (s *sqlJobLogStore) Create(ctx context.Context, l *cronsun.JobLog) error {
	if l.ID == "" {
		l.ID = newRecordID()
	}
	return retryUniqueWrite(func() error {
		tx, err := s.backend.client.Tx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		create := tx.JobLog.Create().
			SetLogID(l.ID).
			SetJobID(l.JobID).
			SetJobGroup(l.JobGroup).
			SetRunUser(l.User).
			SetName(l.Name).
			SetNodeID(l.Node).
			SetHostname(l.Hostname).
			SetIP(l.IP).
			SetCommand(l.Command).
			SetOutput(l.Output).
			SetSuccess(l.Success).
			SetBeginTime(utcTime(l.BeginTime)).
			SetEndTime(utcTime(l.EndTime))
		if !l.Cleanup.IsZero() {
			create.SetCleanup(utcTime(l.Cleanup))
		}
		if _, err := create.Save(ctx); err != nil {
			return err
		}

		latest, err := tx.JobLatestLog.Query().
			Where(
				joblatestlog.NodeIDEQ(l.Node),
				joblatestlog.JobIDEQ(l.JobID),
				joblatestlog.JobGroupEQ(l.JobGroup),
			).
			First(ctx)
		switch {
		case ent.IsNotFound(err):
			c := tx.JobLatestLog.Create().
				SetLogID(newRecordID()).
				SetRefLogID(l.ID).
				SetJobID(l.JobID).
				SetJobGroup(l.JobGroup).
				SetRunUser(l.User).
				SetName(l.Name).
				SetNodeID(l.Node).
				SetHostname(l.Hostname).
				SetIP(l.IP).
				SetSuccess(l.Success).
				SetBeginTime(utcTime(l.BeginTime)).
				SetEndTime(utcTime(l.EndTime))
			if !l.Cleanup.IsZero() {
				c.SetCleanup(utcTime(l.Cleanup))
			}
			if _, err := c.Save(ctx); err != nil {
				return err
			}
		case err != nil:
			return err
		default:
			u := tx.JobLatestLog.UpdateOneID(latest.ID).
				SetRefLogID(l.ID).
				SetRunUser(l.User).
				SetName(l.Name).
				SetHostname(l.Hostname).
				SetIP(l.IP).
				SetSuccess(l.Success).
				SetBeginTime(utcTime(l.BeginTime)).
				SetEndTime(utcTime(l.EndTime))
			if l.Cleanup.IsZero() {
				u.ClearCleanup()
			} else {
				u.SetCleanup(utcTime(l.Cleanup))
			}
			if _, err := u.Save(ctx); err != nil {
				return err
			}
		}
		return tx.Commit()
	})
}

// deleteBatched 按批查询主键并删除，避免大表单条 DELETE 长时间锁表。
func deleteBatched(ctx context.Context, queryIDs func(limit int) ([]int, error), deleteIDs func(ids []int) error) error {
	size := cleanupBatchSize
	if size <= 0 {
		size = 1
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ids, err := queryIDs(size)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		if err := deleteIDs(ids); err != nil {
			return err
		}
		if len(ids) < size {
			return nil
		}
	}
}

func (s *sqlJobLogStore) Cleanup(ctx context.Context, now time.Time, expiration time.Duration) error {
	now = utcTime(now)
	cutoff := now.Add(-expiration)
	errLog := deleteBatched(ctx, func(limit int) ([]int, error) {
		return s.backend.client.JobLog.Query().
			Where(joblog.Or(
				joblog.And(joblog.CleanupNotNil(), joblog.CleanupLTE(now)),
				joblog.And(joblog.CleanupIsNil(), joblog.EndTimeLTE(cutoff)),
			)).
			Order(joblog.ByID()).
			Limit(limit).
			IDs(ctx)
	}, func(ids []int) error {
		_, err := s.backend.client.JobLog.Delete().Where(joblog.IDIn(ids...)).Exec(ctx)
		return err
	})

	errLatest := deleteBatched(ctx, func(limit int) ([]int, error) {
		return s.backend.client.JobLatestLog.Query().
			Where(joblatestlog.Or(
				joblatestlog.And(joblatestlog.CleanupNotNil(), joblatestlog.CleanupLTE(now)),
				joblatestlog.And(joblatestlog.CleanupIsNil(), joblatestlog.EndTimeLTE(cutoff)),
			)).
			Order(joblatestlog.ByID()).
			Limit(limit).
			IDs(ctx)
	}, func(ids []int) error {
		_, err := s.backend.client.JobLatestLog.Delete().Where(joblatestlog.IDIn(ids...)).Exec(ctx)
		return err
	})

	// 清理任务已被删除（或迁移分组）后遗留的最新日志，同样分批执行。
	orphanQuery := rebind(s.backend.dialect,
		"SELECT l.id FROM job_latest_logs l WHERE NOT EXISTS ("+
			"SELECT 1 FROM jobs WHERE jobs.job_group = l.job_group AND jobs.job_id = l.job_id) "+
			"ORDER BY l.id LIMIT ?")
	errOrphan := deleteBatched(ctx, func(limit int) ([]int, error) {
		rows, err := s.backend.db.QueryContext(ctx, orphanQuery, limit)
		if err != nil {
			return nil, err
		}
		defer func() { _ = rows.Close() }()
		ids := make([]int, 0, limit)
		for rows.Next() {
			var id int
			if err := rows.Scan(&id); err != nil {
				return nil, err
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return ids, nil
	}, func(ids []int) error {
		_, err := s.backend.client.JobLatestLog.Delete().Where(joblatestlog.IDIn(ids...)).Exec(ctx)
		return err
	})
	return errors.Join(errLog, errLatest, errOrphan)
}

func (s *sqlJobLogStore) UpdateNodeRefs(ctx context.Context, update cronsun.LogNodeRefUpdate) error {
	if update.NewNodeID == "" && update.Hostname == "" && update.IP == "" {
		return nil
	}
	buildLogUpdate := func() *ent.JobLogUpdate {
		u := s.backend.client.JobLog.Update().Where(joblog.NodeIDEQ(update.OldNodeID))
		if update.NewNodeID != "" {
			u.SetNodeID(update.NewNodeID)
		}
		if update.Hostname != "" {
			u.SetHostname(update.Hostname)
		}
		if update.IP != "" {
			u.SetIP(update.IP)
		}
		return u
	}
	buildLatestUpdate := func() *ent.JobLatestLogUpdate {
		u := s.backend.client.JobLatestLog.Update().Where(joblatestlog.NodeIDEQ(update.OldNodeID))
		if update.NewNodeID != "" {
			u.SetNodeID(update.NewNodeID)
		}
		if update.Hostname != "" {
			u.SetHostname(update.Hostname)
		}
		if update.IP != "" {
			u.SetIP(update.IP)
		}
		return u
	}
	_, err1 := buildLogUpdate().Save(ctx)
	_, err2 := buildLatestUpdate().Save(ctx)
	return errors.Join(err1, err2)
}

func (s *sqlJobLogStore) EnsureIndex(ctx context.Context) error {
	return nil
}

// sqlAccountStore 是 AccountStore 的 SQL 实现。
type sqlAccountStore struct {
	backend *sqlBackend
}

func (s *sqlAccountStore) List(ctx context.Context, query cronsun.AccountQuery) ([]*cronsun.Account, error) {
	q := s.backend.client.Account.Query()
	if query.Role != 0 {
		q = q.Where(account.RoleEQ(int(query.Role)))
	}
	if query.Status != 0 {
		q = q.Where(account.StatusEQ(int(query.Status)))
	}
	rows, err := q.Order(account.ByAccountID(entsql.OrderAsc())).All(ctx)
	if err != nil {
		return nil, err
	}
	list := make([]*cronsun.Account, len(rows))
	for i, e := range rows {
		list[i] = accountFromEnt(e)
	}
	return list, nil
}

func (s *sqlAccountStore) GetByEmail(ctx context.Context, email string) (*cronsun.Account, error) {
	e, err := s.backend.client.Account.Query().Where(account.EmailEQ(email)).Only(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return nil, cronsun.ErrNotFound
		}
		return nil, err
	}
	return accountFromEnt(e), nil
}

func (s *sqlAccountStore) Create(ctx context.Context, a *cronsun.Account) error {
	if a.ID == "" {
		a.ID = newRecordID()
	}
	if a.CreateTime.IsZero() {
		a.CreateTime = time.Now().UTC()
	}
	_, err := s.backend.client.Account.Create().
		SetAccountID(a.ID).
		SetRole(int(a.Role)).
		SetEmail(a.Email).
		SetPassword(a.Password).
		SetSalt(a.Salt).
		SetStatus(int(a.Status)).
		SetSession(a.Session).
		SetUnchangeable(a.Unchangeable).
		SetCreateTime(a.CreateTime).
		Save(ctx)
	return err
}

func (s *sqlAccountStore) Update(ctx context.Context, email string, update cronsun.AccountUpdate) error {
	if update.Empty() {
		return nil
	}
	u := s.backend.client.Account.Update().Where(account.EmailEQ(email))
	if update.Email != nil {
		u.SetEmail(*update.Email)
	}
	if update.Role != nil {
		u.SetRole(int(*update.Role))
	}
	if update.Status != nil {
		u.SetStatus(int(*update.Status))
	}
	if update.Password != nil {
		u.SetPassword(*update.Password)
	}
	if update.Salt != nil {
		u.SetSalt(*update.Salt)
	}
	if update.Session != nil {
		u.SetSession(*update.Session)
	}
	n, err := u.Save(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		return cronsun.ErrNotFound
	}
	return nil
}

func (s *sqlAccountStore) Ban(ctx context.Context, email string) error {
	status := cronsun.UserBanned
	return s.Update(ctx, email, cronsun.AccountUpdate{Status: &status})
}

func (s *sqlAccountStore) EnsureIndex(ctx context.Context) error {
	return nil
}

// sqlSessionStore 是 SessionStore 的 SQL 实现。
type sqlSessionStore struct {
	backend *sqlBackend
}

func (s *sqlSessionStore) Get(ctx context.Context, key string) ([]byte, error) {
	q := newSQLTimeBuilder(s.backend.dialect)
	query := "SELECT data FROM sessions WHERE session_key = " + q.bind(key) +
		" AND expire_at > " + q.now()
	query, args := q.finish(query)
	var data []byte
	if err := s.backend.db.QueryRowContext(ctx, query, args...).Scan(&data); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, cronsun.ErrNotFound
		}
		return nil, err
	}
	out := make([]byte, len(data))
	copy(out, data)
	return out, nil
}

func (s *sqlSessionStore) Put(ctx context.Context, key string, data []byte, ttl time.Duration) error {
	if ttl <= 0 {
		ttl = time.Second
	}
	return retryUniqueWrite(func() error {
		q := newSQLTimeBuilder(s.backend.dialect)
		keyArg := q.bind(key)
		dataArg := q.bind(data)
		expArg := q.nowPlus(ttl)
		var query string
		switch s.backend.dialect {
		case dialectMySQL:
			query = "INSERT INTO `sessions` (`session_key`, `data`, `expire_at`) VALUES (" + keyArg + ", " + dataArg + ", " + expArg + ") " +
				"ON DUPLICATE KEY UPDATE `data` = VALUES(`data`), `expire_at` = VALUES(`expire_at`)"
		default:
			query = "INSERT INTO \"sessions\" (\"session_key\", \"data\", \"expire_at\") VALUES (" + keyArg + ", " + dataArg + ", " + expArg + ") " +
				"ON CONFLICT (\"session_key\") DO UPDATE SET \"data\" = excluded.\"data\", \"expire_at\" = excluded.\"expire_at\""
		}
		query, args := q.finish(query)
		_, err := s.backend.db.ExecContext(ctx, query, args...)
		return err
	})
}

func (s *sqlSessionStore) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		ttl = time.Second
	}
	q := newSQLTimeBuilder(s.backend.dialect)
	query := "UPDATE sessions SET expire_at = " + q.nowPlus(ttl) + //nolint:gosec // SQL 由静态片段拼接，值均通过占位符绑定
		" WHERE session_key = " + q.bind(key) +
		" AND expire_at > " + q.now()
	query, args := q.finish(query)
	res, err := s.backend.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *sqlSessionStore) Delete(ctx context.Context, key string) error {
	_, err := s.backend.db.ExecContext(ctx,
		rebind(s.backend.dialect, "DELETE FROM sessions WHERE session_key = ?"), key)
	return err
}

// sqlStatStore 是 StatStore 的 SQL 实现。
type sqlStatStore struct {
	backend *sqlBackend
}

func (s *sqlStatStore) JobStat(ctx context.Context) (*cronsun.StatExecuted, error) {
	// 总计由按日统计汇总得到，避免每次任务结束都对 ("job","") 单行加锁累加。
	query := rebind(s.backend.dialect,
		"SELECT COUNT(*), COALESCE(SUM(total), 0), COALESCE(SUM(successed), 0), COALESCE(SUM(failed), 0) "+
			"FROM stats WHERE name = ?")
	var count, total, successed, failed int64
	if err := s.backend.db.QueryRowContext(ctx, query, "job-day").
		Scan(&count, &total, &successed, &failed); err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, cronsun.ErrNotFound
	}
	return &cronsun.StatExecuted{Total: total, Successed: successed, Failed: failed}, nil
}

func (s *sqlStatStore) JobDailyStats(ctx context.Context, begin, end time.Time) ([]*cronsun.StatExecuted, error) {
	dateList := make([]string, 0, 8)
	cur := begin
	for {
		dateList = append(dateList, cur.Format("2006-01-02"))
		cur = cur.AddDate(0, 0, 1)
		if cur.After(end) {
			break
		}
	}
	rows, err := s.backend.client.Stat.Query().
		Where(stat.NameEQ("job-day"), stat.DateIn(dateList...)).
		Order(stat.ByDate(entsql.OrderAsc())).
		All(ctx)
	if err != nil {
		return nil, err
	}
	list := make([]*cronsun.StatExecuted, len(rows))
	for i, e := range rows {
		list[i] = statFromEnt(e)
	}
	return list, nil
}

func (s *sqlStatStore) IncrJobStat(ctx context.Context, date string, success bool) error {
	var succ, fail int64
	if success {
		succ = 1
	} else {
		fail = 1
	}
	if err := s.incrStat(ctx, "job-day", date, succ, fail); err != nil {
		return fmt.Errorf("increase stat.job %w", err)
	}
	return nil
}

func (s *sqlStatStore) incrStat(ctx context.Context, name, date string, success, failed int64) error {
	var query string
	switch s.backend.dialect {
	case dialectMySQL:
		query = "INSERT INTO `stats` (`name`, `date`, `total`, `successed`, `failed`) VALUES (?, ?, 1, ?, ?) " +
			"ON DUPLICATE KEY UPDATE `total` = `total` + 1, `successed` = `successed` + VALUES(`successed`), `failed` = `failed` + VALUES(`failed`)"
	case dialectPostgres:
		query = `INSERT INTO "stats" ("name", "date", "total", "successed", "failed") VALUES ($1, $2, 1, $3, $4) ` +
			`ON CONFLICT ("name", "date") DO UPDATE SET "total" = "stats"."total" + 1, "successed" = "stats"."successed" + EXCLUDED."successed", "failed" = "stats"."failed" + EXCLUDED."failed"`
	default:
		query = `INSERT INTO "stats" ("name", "date", "total", "successed", "failed") VALUES (?, ?, 1, ?, ?) ` +
			`ON CONFLICT ("name", "date") DO UPDATE SET "total" = "total" + 1, "successed" = "successed" + excluded."successed", "failed" = "failed" + excluded."failed"`
	}
	_, err := s.backend.db.ExecContext(ctx, query, name, date, success, failed)
	return err
}
