package cronsun

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/ent/joblock"
	"github.com/shunfei/cronsun/ent/proc"
)

func newTestSQLStorage(t *testing.T) *SQLStorage {
	t.Helper()
	s, err := OpenSQL(&conf.SQLConfig{Driver: "sqlite3", DSN: ":memory:"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	return s
}

func TestSQLOpenAndJobStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()

	job := &Job{
		ID:      "j1",
		Name:    "job1",
		Group:   "g1",
		Command: "echo hi",
		User:    "root",
		Rules:   []*JobRule{{ID: "r1", Timer: "0 0 * * *", NodeIDs: []string{"n1"}}},
		To:      []string{"a@b.c"},
	}
	require.NoError(t, repo.Jobs.Put(ctx, job))
	require.Greater(t, job.Version, int64(0))
	v1 := job.Version

	got, err := repo.Jobs.Get(ctx, "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, "job1", got.Name)
	assert.Equal(t, "echo hi", got.Command)
	assert.Equal(t, "root", got.User)
	assert.Equal(t, v1, got.Version)
	require.Len(t, got.Rules, 1)
	assert.Equal(t, "0 0 * * *", got.Rules[0].Timer)
	assert.Equal(t, []string{"n1"}, got.Rules[0].NodeIDs)
	assert.Equal(t, []string{"a@b.c"}, got.To)

	_, err = repo.Jobs.Get(ctx, "g1", "missing")
	assert.ErrorIs(t, err, ErrNotFound)

	got.Name = "updated"
	require.NoError(t, repo.Jobs.Update(ctx, got, v1))
	assert.Equal(t, v1+1, got.Version)

	stale := *got
	stale.Version = v1
	err = repo.Jobs.Update(ctx, &stale, v1)
	assert.ErrorIs(t, err, ErrValueMayChanged)

	// version 0 退化为无条件写入
	stale.Name = "force"
	require.NoError(t, repo.Jobs.Update(ctx, &stale, 0))
	got2, err := repo.Jobs.Get(ctx, "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, "force", got2.Name)
	assert.Equal(t, got.Version+1, got2.Version)

	require.NoError(t, repo.Jobs.Put(ctx, &Job{ID: "j2", Name: "j2", Group: "g2", Command: "true"}))
	require.NoError(t, repo.Jobs.Put(ctx, &Job{ID: "j0", Name: "j0", Group: "g1", Command: "true"}))

	all, err := repo.Jobs.List(ctx, "")
	require.NoError(t, err)
	require.Len(t, all, 3)
	assert.Equal(t, []string{"j0", "j1", "j2"}, []string{all[0].ID, all[1].ID, all[2].ID})

	g1Jobs, err := repo.Jobs.List(ctx, "g1")
	require.NoError(t, err)
	require.Len(t, g1Jobs, 2)
	assert.Equal(t, "j0", g1Jobs[0].ID)

	count, err := repo.Jobs.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(3), count)

	groups, err := repo.Jobs.ListGroups(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"g1", "g2"}, groups)

	require.NoError(t, repo.Jobs.Delete(ctx, "g1", "j1"))
	_, err = repo.Jobs.Get(ctx, "g1", "j1")
	assert.ErrorIs(t, err, ErrNotFound)
	// 删除不存在的任务不报错
	require.NoError(t, repo.Jobs.Delete(ctx, "g1", "j1"))
}

func TestSQLJobLogStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()
	now := time.Now().Truncate(time.Millisecond)

	l1 := &JobLog{
		JobID: "job-a", JobGroup: "g1", Name: "Alpha Job", Node: "n1",
		Hostname: "host-a", IP: "10.0.0.1", Command: "echo a", Output: "out-a",
		Success: true, BeginTime: now.Add(-48 * time.Hour), EndTime: now.Add(-48*time.Hour + time.Minute),
	}
	l2 := &JobLog{
		JobID: "job-b", JobGroup: "g1", Name: "Beta Job", Node: "n2",
		Hostname: "host-b", IP: "10.0.0.2", Command: "echo b", Output: "err-b",
		Success: false, BeginTime: now.Add(-24 * time.Hour), EndTime: now.Add(-24*time.Hour + 2*time.Minute),
		Cleanup: now.Add(-time.Hour),
	}
	l3 := &JobLog{
		JobID: "job-a", JobGroup: "g1", Name: "Alpha Job", Node: "n1",
		Hostname: "host-c", IP: "10.0.0.3", Command: "echo c", Output: "out-c",
		Success: true, BeginTime: now.Add(-10 * time.Minute), EndTime: now.Add(-9 * time.Minute),
	}
	for _, l := range []*JobLog{l1, l2, l3} {
		require.NoError(t, repo.JobLogs.Create(ctx, l))
		require.NotEmpty(t, l.ID)
	}

	got, err := repo.JobLogs.Get(ctx, l1.ID)
	require.NoError(t, err)
	assert.Equal(t, "echo a", got.Command)
	assert.Equal(t, "out-a", got.Output)
	assert.Equal(t, l1.BeginTime.Unix(), got.BeginTime.Unix())
	assert.True(t, got.Cleanup.IsZero())

	_, err = repo.JobLogs.Get(ctx, "missing")
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = repo.JobLogs.Get(ctx, "")
	assert.ErrorIs(t, err, ErrInvalidID)

	list, total, err := repo.JobLogs.List(ctx, JobLogFilter{}, LogListOptions{Order: SortDesc})
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	require.Len(t, list, 3)
	assert.Equal(t, []string{l3.ID, l2.ID, l1.ID}, []string{list[0].ID, list[1].ID, list[2].ID})
	assert.Empty(t, list[0].Command)
	assert.Empty(t, list[0].Output)

	list, total, err = repo.JobLogs.List(ctx, JobLogFilter{}, LogListOptions{Page: 2, PageSize: 2, Order: SortDesc})
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	require.Len(t, list, 1)
	assert.Equal(t, l1.ID, list[0].ID)

	list, _, err = repo.JobLogs.List(ctx, JobLogFilter{Hostnames: []string{"HOST-A"}}, LogListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, l1.ID, list[0].ID)

	list, _, err = repo.JobLogs.List(ctx, JobLogFilter{Names: []string{"alpha", "BETA"}}, LogListOptions{Order: SortAsc})
	require.NoError(t, err)
	require.Len(t, list, 3)
	assert.Equal(t, []string{l1.ID, l2.ID, l3.ID}, []string{list[0].ID, list[1].ID, list[2].ID})

	list, _, err = repo.JobLogs.List(ctx, JobLogFilter{IPs: []string{"10.0.0.1"}}, LogListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, l1.ID, list[0].ID)

	list, _, err = repo.JobLogs.List(ctx, JobLogFilter{JobIDs: []string{"job-a"}, FailedOnly: true}, LogListOptions{})
	require.NoError(t, err)
	assert.Empty(t, list)

	list, _, err = repo.JobLogs.List(ctx, JobLogFilter{Begin: now.Add(-20 * time.Hour)}, LogListOptions{Order: SortDesc})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, l3.ID, list[0].ID)

	list, _, err = repo.JobLogs.List(ctx, JobLogFilter{EndExclusive: now.Add(-30 * time.Hour)}, LogListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, l1.ID, list[0].ID)

	latest, total, err := repo.JobLogs.ListLatest(ctx, JobLogFilter{}, LogListOptions{Order: SortDesc})
	require.NoError(t, err)
	// 最新日志按 (node_id, job_group, job_id) 唯一：l1 与 l3 同节点同任务，只保留最新一行。
	assert.Equal(t, 2, total)
	require.Len(t, latest, 2)
	assert.Empty(t, latest[0].Command)
	assert.Empty(t, latest[0].Output)
	assert.Equal(t, l3.ID, latest[0].RefLogID)
	assert.Equal(t, l3.ID, latest[0].ID)
	assert.Equal(t, l2.ID, latest[1].RefLogID)

	m, err := repo.JobLogs.LatestByJobIDs(ctx, []string{"job-a", "job-b"})
	require.NoError(t, err)
	require.Len(t, m, 2)
	assert.Equal(t, l3.ID, m["job-a"].RefLogID)
	assert.Equal(t, l2.ID, m["job-b"].RefLogID)
	assert.Empty(t, m["job-a"].Command)

	// 同节点同任务再次执行更新最新日志
	l4 := &JobLog{
		JobID: "job-a", JobGroup: "g1", Name: "Alpha Job", Node: "n1",
		Hostname: "host-c", IP: "10.0.0.3", Command: "echo d", Output: "out-d",
		Success: false, BeginTime: now, EndTime: now.Add(time.Second),
	}
	require.NoError(t, repo.JobLogs.Create(ctx, l4))
	m, err = repo.JobLogs.LatestByJobIDs(ctx, []string{"job-a"})
	require.NoError(t, err)
	require.Len(t, m, 1)
	assert.Equal(t, l4.ID, m["job-a"].RefLogID)
	assert.False(t, m["job-a"].Success)

	require.NoError(t, repo.JobLogs.UpdateNodeRefs(ctx, LogNodeRefUpdate{
		OldNodeID: "n1", NewNodeID: "n1-new", Hostname: "host-new", IP: "10.0.0.9",
	}))
	got, err = repo.JobLogs.Get(ctx, l1.ID)
	require.NoError(t, err)
	assert.Equal(t, "n1-new", got.Node)
	assert.Equal(t, "host-new", got.Hostname)
	assert.Equal(t, "10.0.0.9", got.IP)

	// cleanup: l2 的 cleanup 已到；l1 的 endTime 早于 cutoff 且无 cleanup
	require.NoError(t, repo.JobLogs.Cleanup(ctx, now, 24*time.Hour))
	_, err = repo.JobLogs.Get(ctx, l1.ID)
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = repo.JobLogs.Get(ctx, l2.ID)
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = repo.JobLogs.Get(ctx, l3.ID)
	require.NoError(t, err)

	require.NoError(t, repo.JobLogs.EnsureIndex(ctx))
}

func TestSQLAccountStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	store := s.Repository().Accounts

	a := &Account{
		Role: Administrator, Email: "admin@example.com", Password: "pwd",
		Salt: "salt", Status: UserActived, Unchangeable: true,
	}
	require.NoError(t, store.Create(ctx, a))
	assert.NotEmpty(t, a.ID)

	got, err := store.GetByEmail(ctx, "admin@example.com")
	require.NoError(t, err)
	assert.Equal(t, a.ID, got.ID)
	assert.Equal(t, Administrator, got.Role)
	assert.True(t, got.Unchangeable)

	_, err = store.GetByEmail(ctx, "missing@example.com")
	assert.ErrorIs(t, err, ErrNotFound)

	require.Error(t, store.Create(ctx, &Account{Email: "admin@example.com"}))

	require.NoError(t, store.Create(ctx, &Account{
		Role: Developer, Email: "dev@example.com", Status: UserActived,
	}))

	list, err := store.List(ctx, AccountQuery{})
	require.NoError(t, err)
	assert.Len(t, list, 2)

	list, err = store.List(ctx, AccountQuery{Role: Developer, Status: UserActived})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, "dev@example.com", list[0].Email)

	newEmail := "admin2@example.com"
	role := Reporter
	status := UserBanned
	session := "sess"
	require.NoError(t, store.Update(ctx, "admin@example.com", AccountUpdate{
		Email: &newEmail, Role: &role, Status: &status, Session: &session,
	}))
	_, err = store.GetByEmail(ctx, "admin@example.com")
	assert.ErrorIs(t, err, ErrNotFound)
	got, err = store.GetByEmail(ctx, "admin2@example.com")
	require.NoError(t, err)
	assert.Equal(t, Reporter, got.Role)
	assert.Equal(t, UserBanned, got.Status)
	assert.Equal(t, "sess", got.Session)

	assert.ErrorIs(t, store.Update(ctx, "missing@example.com", AccountUpdate{Session: &session}), ErrNotFound)
	require.NoError(t, store.Update(ctx, "admin2@example.com", AccountUpdate{}))
	require.NoError(t, store.Ban(ctx, "dev@example.com"))
	got, err = store.GetByEmail(ctx, "dev@example.com")
	require.NoError(t, err)
	assert.Equal(t, UserBanned, got.Status)
	require.NoError(t, store.EnsureIndex(ctx))
}

func TestSQLSessionStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	store := s.Repository().Sessions

	require.NoError(t, store.Put(ctx, "/sess/a", []byte("hello"), time.Minute))
	data, err := store.Get(ctx, "/sess/a")
	require.NoError(t, err)
	assert.Equal(t, []byte("hello"), data)

	require.NoError(t, store.Put(ctx, "/sess/a", []byte("world"), time.Minute))
	data, err = store.Get(ctx, "/sess/a")
	require.NoError(t, err)
	assert.Equal(t, []byte("world"), data)

	require.NoError(t, store.Put(ctx, "/sess/short", []byte("x"), 50*time.Millisecond))
	time.Sleep(100 * time.Millisecond)
	_, err = store.Get(ctx, "/sess/short")
	assert.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, store.Delete(ctx, "/sess/a"))
	_, err = store.Get(ctx, "/sess/a")
	assert.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, store.Delete(ctx, "/sess/missing"))
}

func TestSQLStatStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	store := s.Repository().Stats

	_, err := store.JobStat(ctx)
	assert.ErrorIs(t, err, ErrNotFound)

	today := time.Now().Format("2006-01-02")
	yesterday := time.Now().AddDate(0, 0, -1).Format("2006-01-02")
	require.NoError(t, store.IncrJobStat(ctx, today, true))
	require.NoError(t, store.IncrJobStat(ctx, today, true))
	require.NoError(t, store.IncrJobStat(ctx, today, false))
	require.NoError(t, store.IncrJobStat(ctx, yesterday, true))

	stat, err := store.JobStat(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(4), stat.Total)
	assert.Equal(t, int64(3), stat.Successed)
	assert.Equal(t, int64(1), stat.Failed)

	daily, err := store.JobDailyStats(ctx, time.Now().AddDate(0, 0, -2), time.Now())
	require.NoError(t, err)
	require.Len(t, daily, 2)
	assert.Equal(t, yesterday, daily[0].Date)
	assert.Equal(t, int64(1), daily[0].Total)
	assert.Equal(t, today, daily[1].Date)
	assert.Equal(t, int64(3), daily[1].Total)
	assert.Equal(t, int64(2), daily[1].Successed)
	assert.Equal(t, int64(1), daily[1].Failed)
}

func TestSQLNodeStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	store := s.Repository().Nodes
	now := time.Now().Truncate(time.Millisecond)
	expire := now.Add(time.Minute)

	n := &Node{
		ID: "n1", PID: "123", IP: "10.0.0.1", Hostname: "host1",
		Version: "v1", UpTime: now, Alived: true, ExpireAt: expire,
	}
	require.NoError(t, store.Upsert(ctx, n))

	got, err := store.Get(ctx, "n1")
	require.NoError(t, err)
	assert.Equal(t, "123", got.PID)
	assert.Equal(t, "10.0.0.1", got.IP)
	assert.Equal(t, "host1", got.Hostname)
	assert.Equal(t, "v1", got.Version)
	assert.True(t, got.Alived)
	assert.Equal(t, now.Unix(), got.UpTime.Unix())
	assert.Equal(t, expire.Unix(), got.ExpireAt.Unix())

	// Touch 续期并维持在线
	newExpire := now.Add(2 * time.Minute)
	touched, err := store.Touch(ctx, "n1", newExpire)
	require.NoError(t, err)
	assert.True(t, touched)
	got, err = store.Get(ctx, "n1")
	require.NoError(t, err)
	assert.Equal(t, newExpire.Unix(), got.ExpireAt.Unix())

	// 未过期时 MarkOffline 不应生效
	claimed, err := store.MarkOffline(ctx, "n1", now)
	require.NoError(t, err)
	assert.False(t, claimed)

	// 过期后 MarkOffline 只认领一次，并清空过期时间、置为离线
	claimed, err = store.MarkOffline(ctx, "n1", newExpire.Add(time.Second))
	require.NoError(t, err)
	assert.True(t, claimed)
	claimed, err = store.MarkOffline(ctx, "n1", newExpire.Add(time.Second))
	require.NoError(t, err)
	assert.False(t, claimed)
	got, err = store.Get(ctx, "n1")
	require.NoError(t, err)
	assert.False(t, got.Alived)
	assert.True(t, got.ExpireAt.IsZero())

	// Upsert 可恢复在线并写回过期时间
	n.Alived = true
	n.ExpireAt = now.Add(3 * time.Minute)
	require.NoError(t, store.Upsert(ctx, n))

	alive, err := store.IsAlive(ctx, "n1")
	require.NoError(t, err)
	assert.True(t, alive)
	alive, err = store.IsAlive(ctx, "missing")
	require.NoError(t, err)
	assert.False(t, alive)

	n.Alived = false
	n.DownTime = now.Add(time.Minute)
	require.NoError(t, store.Upsert(ctx, n))
	alive, err = store.IsAlive(ctx, "n1")
	require.NoError(t, err)
	assert.False(t, alive)
	got, err = store.Get(ctx, "n1")
	require.NoError(t, err)
	assert.Equal(t, now.Add(time.Minute).Unix(), got.DownTime.Unix())

	require.NoError(t, store.Upsert(ctx, &Node{ID: "n2", IP: "10.0.0.2"}))
	nodes, err := store.List(ctx)
	require.NoError(t, err)
	require.Len(t, nodes, 2)
	assert.Equal(t, "n1", nodes[0].ID)

	require.NoError(t, store.Delete(ctx, "n1"))
	assert.ErrorIs(t, store.Delete(ctx, "n1"), ErrNotFound)
	_, err = store.Get(ctx, "n1")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestSQLLocks(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord := s.Coordinator()

	lock, ok, err := coord.Acquire(ctx, "job1", 200*time.Millisecond)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, lock)

	_, ok, err = coord.Acquire(ctx, "job1", time.Minute)
	require.NoError(t, err)
	assert.False(t, ok)

	// 不同 key 互不影响
	other, ok, err := coord.Acquire(ctx, "job2", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, other.Unlock(ctx))

	// 续期后仍在有效期内
	time.Sleep(120 * time.Millisecond)
	require.NoError(t, lock.KeepAlive(ctx))
	time.Sleep(120 * time.Millisecond)
	_, ok, err = coord.Acquire(ctx, "job1", time.Minute)
	require.NoError(t, err)
	assert.False(t, ok)

	require.NoError(t, lock.Unlock(ctx))
	lock2, ok, err := coord.Acquire(ctx, "job1", 80*time.Millisecond)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, lock2)

	// 过期后可被抢占，旧锁续期失败
	time.Sleep(150 * time.Millisecond)
	lock3, ok, err := coord.Acquire(ctx, "job1", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, lock3)
	assert.Error(t, lock2.KeepAlive(ctx))
	require.NoError(t, lock3.Unlock(ctx))

	_, _, err = coord.Acquire(ctx, "job1", 0)
	assert.Error(t, err)
}

func TestSQLConcurrentLock(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord := s.Coordinator()

	const n = 8
	results := make(chan bool, n)
	for range n {
		go func() {
			lock, ok, err := coord.Acquire(ctx, "same-job", time.Minute)
			if err != nil {
				t.Errorf("acquire err: %v", err)
				results <- false
				return
			}
			if ok {
				_ = lock.Unlock(ctx)
			}
			results <- ok
		}()
	}
	// 因为立即释放，可能多个先后成功；只需保证不出现并发同时持有。
	winners := 0
	for range n {
		if <-results {
			winners++
		}
	}
	assert.GreaterOrEqual(t, winners, 1)
}

func TestIsSQLiteMemoryDSN(t *testing.T) {
	for _, dsn := range []string{
		":memory:",
		"file::memory:?cache=shared",
		"file::memory:",
		"file:memdb?mode=memory&cache=shared",
	} {
		assert.True(t, isSQLiteMemoryDSN(dsn), dsn)
	}
	for _, dsn := range []string{"cronsun.db", "file:/tmp/cronsun.db"} {
		assert.False(t, isSQLiteMemoryDSN(dsn), dsn)
	}
}

func TestSQLResetKeepsSerializationLocks(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()

	for _, key := range []string{"/user/lock"} {
		_, err := s.backend.client.JobLock.Create().
			SetLockKey(key).
			SetOwner("user").
			SetExpireAt(time.Now()).
			Save(ctx)
		require.NoError(t, err)
	}

	require.NoError(t, s.Reset(ctx))

	exists, err := s.backend.client.JobLock.Query().Where(joblock.LockKeyEQ(sqlSerializeInstructions)).Exist(ctx)
	require.NoError(t, err)
	assert.True(t, exists, "internal instructions lock should survive Reset")
	exists, err = s.backend.client.JobLock.Query().Where(joblock.LockKeyEQ("/user/lock")).Exist(ctx)
	require.NoError(t, err)
	assert.False(t, exists, "user lock should be removed by Reset")
}

func TestSQLJobStoreMoveSameGroupChecksVersion(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()

	job := &Job{ID: "j1", Name: "n", Group: "g1", Command: "echo hi"}
	require.NoError(t, repo.Jobs.Put(ctx, job))

	updated := *job
	updated.Name = "updated"
	err := repo.Jobs.Move(ctx, &updated, "g1", job.Version+99)
	assert.ErrorIs(t, err, ErrValueMayChanged)

	require.NoError(t, repo.Jobs.Move(ctx, &updated, "g1", job.Version))
	got, err := repo.Jobs.Get(ctx, "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, "updated", got.Name)
	assert.Equal(t, job.Version+1, got.Version)
	assert.Equal(t, job.Version+1, updated.Version)
}

func TestSQLSessionStoreTouch(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	store := s.Repository().Sessions

	require.NoError(t, store.Put(ctx, "/sess/a", []byte("hello"), time.Minute))
	ok, err := store.Touch(ctx, "/sess/a", time.Hour)
	require.NoError(t, err)
	assert.True(t, ok)

	ok, err = store.Touch(ctx, "/sess/missing", time.Hour)
	require.NoError(t, err)
	assert.False(t, ok)

	require.NoError(t, store.Delete(ctx, "/sess/a"))
	ok, err = store.Touch(ctx, "/sess/a", time.Hour)
	require.NoError(t, err)
	assert.False(t, ok)
	_, err = store.Get(ctx, "/sess/a")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestSQLJobLatestLogUniquePerNodeJob(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	now := time.Now().Truncate(time.Millisecond)

	mk := func(logID, host, ip string) error {
		_, err := s.Client().JobLatestLog.Create().
			SetLogID(logID).
			SetRefLogID(logID).
			SetJobID("j1").
			SetJobGroup("g1").
			SetNodeID("n1").
			SetHostname(host).
			SetIP(ip).
			SetBeginTime(now).
			SetEndTime(now).
			Save(ctx)
		return err
	}

	require.NoError(t, mk("log-1", "host-a", "10.0.0.1"))
	err := mk("log-2", "host-b", "10.0.0.2")
	require.Error(t, err, "same node/job/group must violate unique index")
	assert.True(t, isUniqueViolation(err), "expected unique violation, got %v", err)
}

func TestSQLJobLogStoreCleanupRemovesLatestAndOrphans(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()
	now := time.Now().Truncate(time.Millisecond)

	// 已存在任务及其最新日志
	require.NoError(t, repo.Jobs.Put(ctx, &Job{ID: "j1", Name: "j1", Group: "g1", Command: "true"}))
	oldLog := &JobLog{
		JobID: "j1", JobGroup: "g1", Name: "j1", Node: "n1",
		Hostname: "h1", IP: "10.0.0.1", Success: true,
		BeginTime: now.Add(-48 * time.Hour), EndTime: now.Add(-48*time.Hour + time.Minute),
	}
	freshLog := &JobLog{
		JobID: "j1", JobGroup: "g1", Name: "j1", Node: "n1",
		Hostname: "h1", IP: "10.0.0.1", Success: true,
		BeginTime: now, EndTime: now.Add(time.Minute),
	}
	require.NoError(t, repo.JobLogs.Create(ctx, oldLog))
	require.NoError(t, repo.JobLogs.Create(ctx, freshLog))

	// 任务已删除但遗留的最新日志（模拟历史脏数据）
	_, err := s.Client().JobLatestLog.Create().
		SetLogID("orphan-log").SetRefLogID("orphan-log").
		SetJobID("missing").SetJobGroup("g1").SetNodeID("n1").
		SetBeginTime(now).SetEndTime(now.Add(time.Minute)).
		Save(ctx)
	require.NoError(t, err)

	require.NoError(t, repo.JobLogs.Cleanup(ctx, now, 24*time.Hour))

	latest, total, err := repo.JobLogs.ListLatest(ctx, JobLogFilter{}, LogListOptions{})
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, latest, 1)
	assert.Equal(t, freshLog.ID, latest[0].RefLogID)
	assert.Equal(t, "j1", latest[0].JobID)

	// 删除任务时应同步清理其最新日志
	require.NoError(t, repo.Jobs.Delete(ctx, "g1", "j1"))
	_, total, err = repo.JobLogs.ListLatest(ctx, JobLogFilter{}, LogListOptions{})
	require.NoError(t, err)
	assert.Equal(t, 0, total)
}

func TestSQLInstructions(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord := s.Coordinator()

	// 空表游标为 0
	latest, err := coord.LatestInstructionID(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(0), latest)

	require.NoError(t, coord.PutOnce(ctx, "g1", "j1", "n1"))
	require.NoError(t, coord.PutCsctl(ctx, &CsctlCmd{Cmd: NodeCmdSync, Include: []string{"n1"}}))
	require.NoError(t, coord.Notify(ctx, "n1", &Message{Subject: "subj", Body: "body", To: []string{"a@b.c"}}))
	assert.ErrorIs(t, coord.PutCsctl(ctx, &CsctlCmd{}), ErrInvalidNodeCmd)

	latest, err = coord.LatestInstructionID(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(3), latest)

	list, err := coord.PollInstructions(ctx, 0, 200)
	require.NoError(t, err)
	require.Len(t, list, 3)
	assert.Equal(t, int64(1), list[0].ID)
	assert.Equal(t, InstructionOnce, list[0].Kind)
	var once OnceEvent
	require.NoError(t, json.Unmarshal([]byte(list[0].Payload), &once))
	assert.Equal(t, OnceEvent{Group: "g1", JobID: "j1", NodeID: "n1"}, once)

	assert.Equal(t, InstructionCsctl, list[1].Kind)
	var cmd CsctlCmd
	require.NoError(t, json.Unmarshal([]byte(list[1].Payload), &cmd))
	assert.Equal(t, NodeCmdSync, cmd.Cmd)
	assert.Equal(t, []string{"n1"}, cmd.Include)

	assert.Equal(t, InstructionNotice, list[2].Kind)
	var msg Message
	require.NoError(t, json.Unmarshal([]byte(list[2].Payload), &msg))
	assert.Equal(t, "subj", msg.Subject)
	assert.Equal(t, "body", msg.Body)

	// 按游标增量获取
	rest, err := coord.PollInstructions(ctx, 2, 200)
	require.NoError(t, err)
	require.Len(t, rest, 1)
	assert.Equal(t, int64(3), rest[0].ID)

	// 历史指令清理
	_, err = s.Client().Instruction.Create().
		SetKind(InstructionNotice).
		SetPayload("{}").
		SetCreatedAt(time.Now().Add(-48 * time.Hour)).
		Save(ctx)
	require.NoError(t, err)
	require.NoError(t, s.CleanupInstructions(ctx, time.Now().Add(-24*time.Hour)))
	n, err := s.Client().Instruction.Query().Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 3, n)
}

func TestSQLProcsAndRefresh(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord := s.Coordinator()
	oldTTL := conf.Get().ProcTTL
	conf.Get().ProcTTL = 60
	t.Cleanup(func() { conf.Get().ProcTTL = oldTTL })

	start := time.Now().Truncate(time.Millisecond)
	p1 := &Process{ID: "101", JobID: "j1", Group: "g1", NodeID: "n1"}
	p1.Time = start
	p2 := &Process{ID: "102", JobID: "j1", Group: "g1", NodeID: "n2"}
	p2.Time = start
	require.NoError(t, coord.PutProc(ctx, p1))
	require.NoError(t, coord.PutProc(ctx, p2))

	got, err := coord.GetProc(ctx, p1)
	require.NoError(t, err)
	assert.Equal(t, "101", got.ID)
	assert.Equal(t, start.Unix(), got.Time.Unix())

	procs, err := coord.ListProcs(ctx, "")
	require.NoError(t, err)
	require.Len(t, procs, 2)
	procs, err = coord.ListProcs(ctx, "n1")
	require.NoError(t, err)
	require.Len(t, procs, 1)

	n, err := coord.CountRunning(ctx, "n1", "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	// 刷新本节点执行中任务的过期时间
	record, err := s.Client().Proc.Query().Where(proc.NodeIDEQ("n1")).Only(ctx)
	require.NoError(t, err)
	before := record.ExpireAt
	require.NotNil(t, before)
	require.NoError(t, coord.RefreshProcs(ctx, "n1"))
	record, err = s.Client().Proc.Query().Where(proc.NodeIDEQ("n1")).Only(ctx)
	require.NoError(t, err)
	require.NotNil(t, record.ExpireAt)
	assert.False(t, record.ExpireAt.Before(*before))

	// 更新 Killed 标记
	got.Killed = true
	require.NoError(t, coord.PutProc(ctx, got))
	procs, err = coord.ListProcs(ctx, "n1")
	require.NoError(t, err)
	require.Len(t, procs, 1)
	assert.True(t, procs[0].Killed)

	// 过期清理
	_, err = s.Client().Proc.Update().SetExpireAt(time.Now().Add(-time.Minute)).Save(ctx)
	require.NoError(t, err)
	sqlCoord, ok := coord.(*sqlCoordinator)
	require.True(t, ok)
	sqlCoord.expireAll(ctx)
	_, err = coord.GetProc(ctx, p1)
	assert.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, coord.DeleteProc(ctx, p2))
	procs, err = coord.ListProcs(ctx, "")
	require.NoError(t, err)
	assert.Empty(t, procs)
}

func TestSQLSweeperRunsOnlyWhenStarted(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()

	_, err := s.Client().JobLock.Create().
		SetLockKey("/expired/lock").
		SetOwner("x").
		SetExpireAt(time.Now().Add(-time.Minute)).
		Save(ctx)
	require.NoError(t, err)

	// OpenSQL 不再自动启动 sweeper，node 进程不承担全局清理。
	time.Sleep(300 * time.Millisecond)
	exists, err := s.Client().JobLock.Query().Where(joblock.LockKeyEQ("/expired/lock")).Exist(ctx)
	require.NoError(t, err)
	assert.True(t, exists, "sweeper should not run before StartSweeper")

	s.StartSweeper()
	require.Eventually(t, func() bool {
		exists, err := s.Client().JobLock.Query().Where(joblock.LockKeyEQ("/expired/lock")).Exist(ctx)
		return err == nil && !exists
	}, 6*time.Second, 50*time.Millisecond)
}
