package sqlstore

import (
	"context"
	"time"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/ent"
)

// sqlTimeBuilder 在 SQL 中构造基于数据库时间的表达式，避免各客户端进程时钟偏移影响租约判断。
// SQLite 仅支持单机部署（cronnode 与 cronweb 共享同一主机时钟），因此回退为绑定客户端时间参数，
// 以保持与 SQLite 文本时间格式的兼容。
type sqlTimeBuilder struct {
	dialect string
	args    []any
}

func newSQLTimeBuilder(dialect string) *sqlTimeBuilder {
	return &sqlTimeBuilder{dialect: dialect}
}

func (q *sqlTimeBuilder) bind(v any) string {
	q.args = append(q.args, v)
	return "?"
}

// now 返回当前 UTC 时间的 SQL 表达式。
func (q *sqlTimeBuilder) now() string {
	switch q.dialect {
	case dialectMySQL:
		return "UTC_TIMESTAMP(3)"
	case dialectPostgres:
		return "now()"
	default:
		return q.bind(time.Now().UTC())
	}
}

// nowPlus 返回当前 UTC 时间加上 d 之后的 SQL 表达式。
func (q *sqlTimeBuilder) nowPlus(d time.Duration) string {
	switch q.dialect {
	case dialectMySQL:
		return "DATE_ADD(UTC_TIMESTAMP(3), INTERVAL " + q.bind(d.Microseconds()) + " MICROSECOND)"
	case dialectPostgres:
		return "(now() + (" + q.bind(d.Microseconds()) + " * interval '1 microsecond'))"
	default:
		return q.bind(time.Now().UTC().Add(d))
	}
}

// finish 对 PostgreSQL 方言重编号占位符并返回最终 SQL 与参数。
func (q *sqlTimeBuilder) finish(query string) (rebound string, args []any) {
	return rebind(q.dialect, query), q.args
}

// sqlRevisionStore 是 ConfigRevision 的 SQL 实现。
type sqlRevisionStore struct {
	backend *sqlBackend
}

// Revision 返回当前配置全局版本号；版本行尚未初始化时返回 ErrNotFound。
func (s *sqlRevisionStore) Revision(ctx context.Context) (int64, error) {
	e, err := s.backend.client.ConfigRevision.Query().First(ctx)
	if err != nil {
		if ent.IsNotFound(err) {
			return 0, cronsun.ErrNotFound
		}
		return 0, err
	}
	return e.Revision, nil
}

// bumpConfigRevision 在事务内递增配置全局版本号；版本行不存在时创建。
func bumpConfigRevision(ctx context.Context, tx *ent.Tx) error {
	n, err := tx.ConfigRevision.Update().AddRevision(1).Save(ctx)
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	_, err = tx.ConfigRevision.Create().SetRevision(1).Save(ctx)
	return err
}
