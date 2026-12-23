package sqlstore

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

func TestSQLCleanupInstructionsKeepsIDMonotonic(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord := s.Coordinator()

	require.NoError(t, coord.PutOnce(ctx, "g1", "j1", "n1"))
	first, err := coord.LatestInstructionID(ctx)
	require.NoError(t, err)
	require.Greater(t, first, int64(0))

	// 清空整张 instructions 表后，新写入的指令 ID 不得回退到旧游标之前。
	require.NoError(t, s.CleanupInstructions(ctx, time.Now().UTC().Add(time.Hour)))
	require.NoError(t, coord.PutOnce(ctx, "g1", "j2", "n1"))
	second, err := coord.LatestInstructionID(ctx)
	require.NoError(t, err)
	assert.Greater(t, second, first)

	list, err := coord.PollInstructions(ctx, first, 10)
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, second, list[0].ID)
}

func TestSQLiteFileConcurrentInstances(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "cronsun.db")
	open := func() *SQLStorage {
		s, err := OpenSQL(&conf.SQLConfig{Driver: "sqlite3", DSN: dsn})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		return s
	}
	s1 := open()
	s2 := open()
	stores := []*SQLStorage{s1, s2}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		writers   = 4
		perWriter = 5
		total     = writers * perWriter
	)
	var wg sync.WaitGroup
	errCh := make(chan error, writers)
	start := make(chan struct{})
	for w := range writers {
		wg.Go(func() {
			<-start
			for i := range perWriter {
				coord := stores[w%len(stores)].Coordinator()
				if err := coord.PutOnce(ctx, fmt.Sprintf("g%d", w), fmt.Sprintf("j%d-%d", w, i), "n1"); err != nil {
					errCh <- err
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatalf("concurrent PutOnce failed: %v", err)
	default:
	}

	var cursor int64
	seen := make(map[string]struct{}, total)
	for len(seen) < total {
		list, err := s1.Coordinator().PollInstructions(ctx, cursor, 7)
		require.NoError(t, err)
		if len(list) == 0 {
			t.Fatalf("timeout waiting instructions, got %d/%d", len(seen), total)
		}
		for _, ins := range list {
			cursor = ins.ID
			seen[strconv.FormatInt(ins.ID, 10)] = struct{}{}
		}
	}
	assert.Len(t, seen, total)

	// 两个独立 SQLStorage 实例竞争同一把锁，同一时刻只能有一个持有者。
	lockResults := make(chan bool, 2)
	lockErrs := make(chan error, 2)
	lockStart := make(chan struct{})
	for _, st := range stores {
		go func(st *SQLStorage) {
			<-lockStart
			lock, ok, err := st.Coordinator().Acquire(ctx, "shared-key", time.Minute)
			if err != nil {
				lockErrs <- err
				return
			}
			if ok {
				time.Sleep(50 * time.Millisecond)
				if err := lock.Unlock(ctx); err != nil {
					lockErrs <- err
				}
			}
			lockResults <- ok
		}(st)
	}
	close(lockStart)

	winners := 0
	for range stores {
		select {
		case err := <-lockErrs:
			t.Fatalf("acquire/unlock failed: %v", err)
		case ok := <-lockResults:
			if ok {
				winners++
			}
		case <-ctx.Done():
			t.Fatal("timeout waiting lock results")
		}
	}
	assert.Equal(t, 1, winners, "同一把锁同时只能被一个实例持有")
}

func TestSQLMarkProcKilledDoesNotResurrectDeletedProc(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord := s.Coordinator()

	p := &cronsun.Process{
		ID: "101", JobID: "j1", Group: "g1", NodeID: "n1",
		Time: time.Now().UTC().Truncate(time.Millisecond),
	}
	require.NoError(t, coord.PutProc(ctx, p))
	require.NoError(t, coord.MarkProcKilled(ctx, p))

	got, err := coord.GetProc(ctx, p)
	require.NoError(t, err)
	assert.True(t, got.Killed)

	// 任务结束删除记录后，MarkProcKilled 必须返回 ErrNotFound，且不能复活记录。
	require.NoError(t, coord.DeleteProc(ctx, p))
	err = coord.MarkProcKilled(ctx, p)
	assert.ErrorIs(t, err, cronsun.ErrNotFound)

	procs, err := coord.ListProcs(ctx, "")
	require.NoError(t, err)
	assert.Empty(t, procs)
	count, err := coord.CountRunning(ctx, p.NodeID, p.Group, p.JobID)
	require.NoError(t, err)
	assert.Zero(t, count)
}

func TestSQLWritesTimestampsInUTC(t *testing.T) {
	oldLocal := time.Local
	time.Local = time.FixedZone("UTC+8", 8*3600)
	t.Cleanup(func() { time.Local = oldLocal })

	s := newTestSQLStorage(t)
	if s.backend.dialect != dialectSQLite3 {
		t.Skip("raw timestamp format assertion is SQLite-specific")
	}
	ctx := context.Background()
	repo := s.Repository()

	require.NoError(t, repo.Jobs.Put(ctx, &cronsun.Job{ID: "j1", Name: "j1", Group: "g1", Command: "true"}))
	require.NoError(t, repo.Groups.Put(ctx, &cronsun.Group{ID: "ng1", Name: "ng1"}))
	require.NoError(t, s.Coordinator().PutOnce(ctx, "g1", "j1", "n1"))
	require.NoError(t, repo.Accounts.Create(ctx, &cronsun.Account{
		Role: cronsun.Developer, Email: "a@b.c", Status: cronsun.UserActived, Salt: "salt",
	}))

	checks := []struct {
		name  string
		query string
		args  []any
	}{
		{"job.created_at", "SELECT created_at FROM jobs WHERE job_id = ?", []any{"j1"}},
		{"node_group.created_at", "SELECT created_at FROM node_groups WHERE group_id = ?", []any{"ng1"}},
		{"instruction.created_at", "SELECT created_at FROM instructions ORDER BY id DESC LIMIT 1", nil},
		{"account.create_time", "SELECT create_time FROM accounts WHERE email = ?", []any{"a@b.c"}},
		{"serialization_lock.expire_at", "SELECT expire_at FROM job_locks WHERE lock_key = ?", []any{sqlSerializeInstructions}},
	}
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) {
			var v string
			require.NoError(t, s.DB().QueryRowContext(ctx, c.query, c.args...).Scan(&v))
			parsed, err := time.Parse(time.RFC3339Nano, v)
			if err != nil {
				parsed, err = time.Parse("2006-01-02 15:04:05.999999999-07:00", v)
			}
			require.NoError(t, err, "unexpected timestamp format %q", v)
			_, offset := parsed.Zone()
			assert.Zero(t, offset, "timestamp should be stored in UTC, got %q", v)
		})
	}
}

func TestSQLJobLogLatestByJobsBatched(t *testing.T) {
	oldBatch := latestByJobsBatchSize
	latestByJobsBatchSize = 2
	t.Cleanup(func() { latestByJobsBatchSize = oldBatch })

	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()
	now := time.Now().UTC().Truncate(time.Millisecond)

	refs := make([]cronsun.JobRef, 0, 6)
	for i := range 5 {
		group := "g1"
		if i == 3 {
			group = "g2"
		}
		id := fmt.Sprintf("job-%d", i)
		logID := "log-" + id
		at := now.Add(time.Duration(i) * time.Millisecond)
		require.NoError(t, repo.JobLogs.Create(ctx, &cronsun.JobLog{
			ID: logID, JobID: id, JobGroup: group, Name: id,
			Node: "n1", Hostname: "h1", IP: "10.0.0.1",
			Command: "true", Output: "ok", Success: true,
			BeginTime: at, EndTime: at.Add(time.Millisecond),
		}))
		refs = append(refs, cronsun.JobRef{Group: group, ID: id})
	}
	refs = append(refs, refs[0]) // 重复引用应被忽略

	m, err := repo.JobLogs.LatestByJobs(ctx, refs)
	require.NoError(t, err)
	require.Len(t, m, 5)
	for _, ref := range refs {
		got := m[ref.Key()]
		require.NotNil(t, got, "missing latest log for %s", ref.Key())
		assert.Equal(t, "log-"+ref.ID, got.RefLogID)
	}
}

func TestSQLJobLogLatestByJobsSameBeginTimeUsesIDOrder(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()
	now := time.Now().UTC().Truncate(time.Millisecond)

	for _, node := range []string{"n1", "n2"} {
		require.NoError(t, repo.JobLogs.Create(ctx, &cronsun.JobLog{
			ID: "log-" + node, JobID: "j1", JobGroup: "g1", Name: "j1",
			Node: node, Hostname: "h-" + node, IP: "10.0.0.1",
			Command: "true", Output: node, Success: true,
			BeginTime: now, EndTime: now.Add(time.Millisecond),
		}))
	}

	m, err := repo.JobLogs.LatestByJobs(ctx, []cronsun.JobRef{{Group: "g1", ID: "j1"}})
	require.NoError(t, err)
	require.Len(t, m, 1)
	latest := m[cronsun.JobRef{Group: "g1", ID: "j1"}.Key()]
	require.NotNil(t, latest)
	assert.Equal(t, "n2", latest.Node)
	assert.Equal(t, "log-n2", latest.RefLogID)
}
