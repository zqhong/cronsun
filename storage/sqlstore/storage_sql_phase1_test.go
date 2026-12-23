package sqlstore

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

func TestSQLTimeBuilderDialects(t *testing.T) {
	t.Run("mysql uses UTC_TIMESTAMP without client clock args", func(t *testing.T) {
		q := newSQLTimeBuilder(dialectMySQL)
		now := q.now()
		assert.Equal(t, "UTC_TIMESTAMP(3)", now)
		plus := q.nowPlus(2 * time.Second)
		assert.Contains(t, plus, "DATE_ADD(UTC_TIMESTAMP(3)")
		require.Len(t, q.args, 1)
		assert.Equal(t, int64(2_000_000), q.args[0])
	})

	t.Run("postgres uses now() and interval", func(t *testing.T) {
		q := newSQLTimeBuilder(dialectPostgres)
		assert.Equal(t, "now()", q.now())
		expr := q.nowPlus(1500 * time.Millisecond)
		assert.Contains(t, expr, "now()")
		assert.Contains(t, expr, "interval '1 microsecond'")
		query, args := q.finish("SELECT " + expr + " WHERE expire_at > " + q.now())
		assert.Contains(t, query, "$1")
		assert.NotContains(t, query, "?")
		require.Len(t, args, 1)
		assert.Equal(t, int64(1_500_000), args[0])
	})

	t.Run("sqlite binds client time for format compatibility", func(t *testing.T) {
		q := newSQLTimeBuilder(dialectSQLite3)
		now := q.now()
		plus := q.nowPlus(time.Second)
		query, args := q.finish("UPDATE t SET expire_at = " + plus + " WHERE expire_at > " + now)
		assert.Equal(t, "UPDATE t SET expire_at = ? WHERE expire_at > ?", query)
		require.Len(t, args, 2)
		_, ok := args[0].(time.Time)
		assert.True(t, ok)
		_, ok = args[1].(time.Time)
		assert.True(t, ok)
	})
}

func TestSQLConfigRevisionBumpsOnWrites(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()
	revStore := repo.Revision
	require.NotNil(t, revStore)

	rev, err := revStore.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(0), rev)

	job := &cronsun.Job{
		ID: "j1", Name: "job1", Group: "g1", Command: "echo hi",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *", NodeIDs: []string{"n1"}}},
	}
	require.NoError(t, repo.Jobs.Put(ctx, job))
	rev, err = revStore.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rev)

	// 乐观锁失败不应递增版本号
	stale := *job
	stale.Name = "stale"
	err = repo.Jobs.Update(ctx, &stale, job.Version+99)
	assert.ErrorIs(t, err, cronsun.ErrValueMayChanged)
	rev, err = revStore.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rev)

	got, err := repo.Jobs.Get(ctx, "g1", "j1")
	require.NoError(t, err)
	got.Name = "updated"
	require.NoError(t, repo.Jobs.Update(ctx, got, got.Version))
	rev, err = revStore.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(2), rev)

	moved := *got
	moved.Group = "g2"
	require.NoError(t, repo.Jobs.Move(ctx, &moved, "g1", got.Version))
	rev, err = revStore.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(3), rev)

	require.NoError(t, repo.Jobs.Delete(ctx, "g2", "j1"))
	rev, err = revStore.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(4), rev)

	group := &cronsun.Group{ID: "g1", Name: "g1", NodeIDs: []string{"n1"}}
	require.NoError(t, repo.Groups.Put(ctx, group))
	rev, err = revStore.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(5), rev)

	group.Name = "updated"
	require.NoError(t, repo.Groups.Update(ctx, group, group.Version))
	rev, err = revStore.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(6), rev)

	require.NoError(t, repo.Groups.Delete(ctx, "g1"))
	rev, err = revStore.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(7), rev)
}

func TestSQLOpenWithOptionsSkipsMigration(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "cronsun.db")

	// 未迁移的库在关闭迁移时不应创建 schema
	_, err := OpenSQLWithOptions(&conf.SQLConfig{Driver: "sqlite3", DSN: dsn}, SQLOpenOptions{Migrate: false})
	require.Error(t, err)

	// 先由控制面执行迁移
	migrated, err := OpenSQLWithOptions(&conf.SQLConfig{Driver: "sqlite3", DSN: dsn}, SQLOpenOptions{Migrate: true})
	require.NoError(t, err)
	require.NoError(t, migrated.Repository().Jobs.Put(ctx, &cronsun.Job{
		ID: "j1", Name: "job1", Group: "g1", Command: "true",
	}))
	require.NoError(t, migrated.Close())

	// node 以 Migrate=false 打开已迁移库，能够正常读写且不会重建表
	nodeStore, err := OpenSQLWithOptions(&conf.SQLConfig{Driver: "sqlite3", DSN: dsn}, SQLOpenOptions{Migrate: false})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, nodeStore.Close()) })

	rev, err := nodeStore.Repository().Revision.Revision(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rev)
	job, err := nodeStore.Repository().Jobs.Get(ctx, "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, "job1", job.Name)
}

func TestSQLMigrationDropsLatestLogLargeColumns(t *testing.T) {
	s := newTestSQLStorage(t)
	if s.backend.dialect != dialectSQLite3 {
		t.Skip("PRAGMA table_info only available on sqlite")
	}
	rows, err := s.DB().QueryContext(context.Background(), "PRAGMA table_info(job_latest_logs)")
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var columns []string
	for rows.Next() {
		var (
			cid       int
			name      string
			ctype     string
			notNull   int
			dfltValue any
			pk        int
		)
		require.NoError(t, rows.Scan(&cid, &name, &ctype, &notNull, &dfltValue, &pk))
		columns = append(columns, name)
	}
	require.NoError(t, rows.Err())
	assert.NotContains(t, columns, "command")
	assert.NotContains(t, columns, "output")
}

func TestSQLResetKeepsNoticeSerializationLock(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	require.NoError(t, s.Reset(ctx))
	locks, err := s.Client().JobLock.Query().Select("lock_key").Strings(ctx)
	require.NoError(t, err)
	for _, key := range []string{sqlSerializeInstructions, sqlSerializeNotices} {
		assert.Contains(t, locks, key)
	}
}
