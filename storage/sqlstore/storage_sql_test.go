package sqlstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/ent/joblatestlog"
	"github.com/shunfei/cronsun/ent/joblock"
	"github.com/shunfei/cronsun/ent/proc"
)

func newTestSQLStorage(t *testing.T) *SQLStorage {
	t.Helper()
	driver := strings.TrimSpace(os.Getenv("TEST_SQL_DRIVER"))
	dsn := strings.TrimSpace(os.Getenv("TEST_SQL_DSN"))
	if driver == "" {
		driver, dsn = "sqlite3", ":memory:"
	}
	if dsn == "" {
		if driver == "sqlite3" {
			dsn = ":memory:"
		} else {
			t.Fatalf("TEST_SQL_DSN is required for driver %s", driver)
		}
	}
	s, err := OpenSQL(&conf.SQLConfig{Driver: driver, DSN: dsn})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	if driver != "sqlite3" || !isSQLiteMemoryDSN(dsn) {
		// 共享数据库每次用例前清空业务数据，避免用例互相污染。
		require.NoError(t, s.Reset(context.Background()))
	}
	return s
}

func TestSQLOpenAndJobStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()

	job := &cronsun.Job{
		ID:      "j1",
		Name:    "job1",
		Group:   "g1",
		Command: "echo hi",
		User:    "root",
		Rules:   []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *", NodeIDs: []string{"n1"}}},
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
	assert.ErrorIs(t, err, cronsun.ErrNotFound)

	got.Name = "updated"
	require.NoError(t, repo.Jobs.Update(ctx, got, v1))
	assert.Equal(t, v1+1, got.Version)

	stale := *got
	stale.Version = v1
	err = repo.Jobs.Update(ctx, &stale, v1)
	assert.ErrorIs(t, err, cronsun.ErrValueMayChanged)

	// version 0 退化为无条件写入
	stale.Name = "force"
	require.NoError(t, repo.Jobs.Update(ctx, &stale, 0))
	got2, err := repo.Jobs.Get(ctx, "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, "force", got2.Name)
	assert.Equal(t, got.Version+1, got2.Version)

	require.NoError(t, repo.Jobs.Put(ctx, &cronsun.Job{ID: "j2", Name: "j2", Group: "g2", Command: "true"}))
	require.NoError(t, repo.Jobs.Put(ctx, &cronsun.Job{ID: "j0", Name: "j0", Group: "g1", Command: "true"}))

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
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
	// 删除不存在的任务不报错
	require.NoError(t, repo.Jobs.Delete(ctx, "g1", "j1"))
}

func TestSQLJobLogStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()
	now := time.Now().Truncate(time.Millisecond)

	l1 := &cronsun.JobLog{
		JobID: "job-a", JobGroup: "g1", Name: "Alpha Job", Node: "n1",
		Hostname: "host-a", IP: "10.0.0.1", Command: "echo a", Output: "out-a",
		Success: true, BeginTime: now.Add(-48 * time.Hour), EndTime: now.Add(-48*time.Hour + time.Minute),
	}
	l2 := &cronsun.JobLog{
		JobID: "job-b", JobGroup: "g1", Name: "Beta Job", Node: "n2",
		Hostname: "host-b", IP: "10.0.0.2", Command: "echo b", Output: "err-b",
		Success: false, BeginTime: now.Add(-24 * time.Hour), EndTime: now.Add(-24*time.Hour + 2*time.Minute),
		Cleanup: now.Add(-time.Hour),
	}
	l3 := &cronsun.JobLog{
		JobID: "job-a", JobGroup: "g1", Name: "Alpha Job", Node: "n1",
		Hostname: "host-c", IP: "10.0.0.3", Command: "echo c", Output: "out-c",
		Success: true, BeginTime: now.Add(-10 * time.Minute), EndTime: now.Add(-9 * time.Minute),
	}
	for _, l := range []*cronsun.JobLog{l1, l2, l3} {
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
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
	_, err = repo.JobLogs.Get(ctx, "")
	assert.ErrorIs(t, err, cronsun.ErrInvalidID)

	list, total, err := repo.JobLogs.List(ctx, cronsun.JobLogFilter{}, cronsun.LogListOptions{Order: cronsun.SortDesc})
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	require.Len(t, list, 3)
	assert.Equal(t, []string{l3.ID, l2.ID, l1.ID}, []string{list[0].ID, list[1].ID, list[2].ID})
	assert.Empty(t, list[0].Command)
	assert.Empty(t, list[0].Output)

	list, total, err = repo.JobLogs.List(ctx, cronsun.JobLogFilter{}, cronsun.LogListOptions{Page: 2, PageSize: 2, Order: cronsun.SortDesc})
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	require.Len(t, list, 1)
	assert.Equal(t, l1.ID, list[0].ID)

	list, _, err = repo.JobLogs.List(ctx, cronsun.JobLogFilter{Hostnames: []string{"HOST-A"}}, cronsun.LogListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, l1.ID, list[0].ID)

	list, _, err = repo.JobLogs.List(ctx, cronsun.JobLogFilter{Names: []string{"alpha", "BETA"}}, cronsun.LogListOptions{Order: cronsun.SortAsc})
	require.NoError(t, err)
	require.Len(t, list, 3)
	assert.Equal(t, []string{l1.ID, l2.ID, l3.ID}, []string{list[0].ID, list[1].ID, list[2].ID})

	list, _, err = repo.JobLogs.List(ctx, cronsun.JobLogFilter{IPs: []string{"10.0.0.1"}}, cronsun.LogListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, l1.ID, list[0].ID)

	list, _, err = repo.JobLogs.List(ctx, cronsun.JobLogFilter{JobIDs: []string{"job-a"}, FailedOnly: true}, cronsun.LogListOptions{})
	require.NoError(t, err)
	assert.Empty(t, list)

	list, _, err = repo.JobLogs.List(ctx, cronsun.JobLogFilter{Begin: now.Add(-20 * time.Hour)}, cronsun.LogListOptions{Order: cronsun.SortDesc})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, l3.ID, list[0].ID)

	list, _, err = repo.JobLogs.List(ctx, cronsun.JobLogFilter{EndExclusive: now.Add(-30 * time.Hour)}, cronsun.LogListOptions{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, l1.ID, list[0].ID)

	latest, total, err := repo.JobLogs.ListLatest(ctx, cronsun.JobLogFilter{}, cronsun.LogListOptions{Order: cronsun.SortDesc})
	require.NoError(t, err)
	// 最新日志按 (node_id, job_group, job_id) 唯一：l1 与 l3 同节点同任务，只保留最新一行。
	assert.Equal(t, 2, total)
	require.Len(t, latest, 2)
	assert.Empty(t, latest[0].Command)
	assert.Empty(t, latest[0].Output)
	assert.Equal(t, l3.ID, latest[0].RefLogID)
	assert.Equal(t, l3.ID, latest[0].ID)
	assert.Equal(t, l2.ID, latest[1].RefLogID)

	m, err := repo.JobLogs.LatestByJobs(ctx, []cronsun.JobRef{
		{Group: "g1", ID: "job-a"},
		{Group: "g1", ID: "job-b"},
	})
	require.NoError(t, err)
	require.Len(t, m, 2)
	assert.Equal(t, l3.ID, m[cronsun.JobRef{Group: "g1", ID: "job-a"}.Key()].RefLogID)
	assert.Equal(t, l2.ID, m[cronsun.JobRef{Group: "g1", ID: "job-b"}.Key()].RefLogID)
	assert.Empty(t, m[cronsun.JobRef{Group: "g1", ID: "job-a"}.Key()].Command)

	// 同节点同任务再次执行更新最新日志
	l4 := &cronsun.JobLog{
		JobID: "job-a", JobGroup: "g1", Name: "Alpha Job", Node: "n1",
		Hostname: "host-c", IP: "10.0.0.3", Command: "echo d", Output: "out-d",
		Success: false, BeginTime: now, EndTime: now.Add(time.Second),
	}
	require.NoError(t, repo.JobLogs.Create(ctx, l4))
	m, err = repo.JobLogs.LatestByJobs(ctx, []cronsun.JobRef{{Group: "g1", ID: "job-a"}})
	require.NoError(t, err)
	require.Len(t, m, 1)
	assert.Equal(t, l4.ID, m[cronsun.JobRef{Group: "g1", ID: "job-a"}.Key()].RefLogID)
	assert.False(t, m[cronsun.JobRef{Group: "g1", ID: "job-a"}.Key()].Success)

	require.NoError(t, repo.JobLogs.UpdateNodeRefs(ctx, cronsun.LogNodeRefUpdate{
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
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
	_, err = repo.JobLogs.Get(ctx, l2.ID)
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
	_, err = repo.JobLogs.Get(ctx, l3.ID)
	require.NoError(t, err)

	require.NoError(t, repo.JobLogs.EnsureIndex(ctx))
}

func TestSQLAccountStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	store := s.Repository().Accounts

	a := &cronsun.Account{
		Role: cronsun.Administrator, Email: "admin@example.com", Password: "pwd",
		Salt: "salt", Status: cronsun.UserActived, Unchangeable: true,
	}
	require.NoError(t, store.Create(ctx, a))
	assert.NotEmpty(t, a.ID)

	got, err := store.GetByEmail(ctx, "admin@example.com")
	require.NoError(t, err)
	assert.Equal(t, a.ID, got.ID)
	assert.Equal(t, cronsun.Administrator, got.Role)
	assert.True(t, got.Unchangeable)

	_, err = store.GetByEmail(ctx, "missing@example.com")
	assert.ErrorIs(t, err, cronsun.ErrNotFound)

	require.Error(t, store.Create(ctx, &cronsun.Account{Email: "admin@example.com"}))

	require.NoError(t, store.Create(ctx, &cronsun.Account{
		Role: cronsun.Developer, Email: "dev@example.com", Status: cronsun.UserActived,
	}))

	list, err := store.List(ctx, cronsun.AccountQuery{})
	require.NoError(t, err)
	assert.Len(t, list, 2)

	list, err = store.List(ctx, cronsun.AccountQuery{Role: cronsun.Developer, Status: cronsun.UserActived})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, "dev@example.com", list[0].Email)

	newEmail := "admin2@example.com"
	role := cronsun.Reporter
	status := cronsun.UserBanned
	session := "sess"
	require.NoError(t, store.Update(ctx, "admin@example.com", cronsun.AccountUpdate{
		Email: &newEmail, Role: &role, Status: &status, Session: &session,
	}))
	_, err = store.GetByEmail(ctx, "admin@example.com")
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
	got, err = store.GetByEmail(ctx, "admin2@example.com")
	require.NoError(t, err)
	assert.Equal(t, cronsun.Reporter, got.Role)
	assert.Equal(t, cronsun.UserBanned, got.Status)
	assert.Equal(t, "sess", got.Session)

	assert.ErrorIs(t, store.Update(ctx, "missing@example.com", cronsun.AccountUpdate{Session: &session}), cronsun.ErrNotFound)
	require.NoError(t, store.Update(ctx, "admin2@example.com", cronsun.AccountUpdate{}))
	require.NoError(t, store.Ban(ctx, "dev@example.com"))
	got, err = store.GetByEmail(ctx, "dev@example.com")
	require.NoError(t, err)
	assert.Equal(t, cronsun.UserBanned, got.Status)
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
	assert.ErrorIs(t, err, cronsun.ErrNotFound)

	require.NoError(t, store.Delete(ctx, "/sess/a"))
	_, err = store.Get(ctx, "/sess/a")
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
	require.NoError(t, store.Delete(ctx, "/sess/missing"))
}

func TestSQLStatStore(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	store := s.Repository().Stats

	_, err := store.JobStat(ctx)
	assert.ErrorIs(t, err, cronsun.ErrNotFound)

	today := time.Now().Format("2006-01-02")
	yesterday := time.Now().AddDate(0, 0, -1).Format("2006-01-02")
	require.NoError(t, store.IncrJobStat(ctx, today, true))
	require.NoError(t, store.IncrJobStat(ctx, today, true))
	require.NoError(t, store.IncrJobStat(ctx, today, false))
	require.NoError(t, store.IncrJobStat(ctx, yesterday, true))

	// 历史遗留的 ("job","") 汇总行不应再影响总计
	_, err = s.Client().Stat.Create().SetName("job").SetDate("").SetTotal(999).SetSuccessed(999).SetFailed(999).Save(ctx)
	require.NoError(t, err)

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

	n := &cronsun.Node{
		ID: "n1", PID: "123", IP: "10.0.0.1", Hostname: "host1",
		Version: "v1", UpTime: now, Alived: true,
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
	// Upsert 不再接受客户端过期时间，在线续期统一由 Touch 按存储层时间计算。
	assert.True(t, got.ExpireAt.IsZero())

	// Touch 按 ttl 续期并维持在线（过期时间由存储层计算）
	before := time.Now().UTC()
	touched, err := store.Touch(ctx, "n1", time.Minute)
	require.NoError(t, err)
	assert.True(t, touched)
	got, err = store.Get(ctx, "n1")
	require.NoError(t, err)
	assert.True(t, got.Alived)
	assert.True(t, got.ExpireAt.After(before.Add(50*time.Second)))
	assert.True(t, got.ExpireAt.Before(before.Add(70*time.Second)))

	alive, err := store.IsAlive(ctx, "n1")
	require.NoError(t, err)
	assert.True(t, alive)
	alive, err = store.IsAlive(ctx, "missing")
	require.NoError(t, err)
	assert.False(t, alive)

	// 未过期时 MarkOffline 不应生效，ListExpired 也不返回
	claimed, err := store.MarkOffline(ctx, "n1")
	require.NoError(t, err)
	assert.False(t, claimed)
	expired, err := store.ListExpired(ctx)
	require.NoError(t, err)
	assert.Empty(t, expired)

	// 用短租约触发过期：IsAlive 为 false，ListExpired 列出，MarkOffline 只认领一次
	touched, err = store.Touch(ctx, "n1", 50*time.Millisecond)
	require.NoError(t, err)
	assert.True(t, touched)
	require.Eventually(t, func() bool {
		ok, err := store.IsAlive(ctx, "n1")
		return err == nil && !ok
	}, 2*time.Second, 20*time.Millisecond)

	expired, err = store.ListExpired(ctx)
	require.NoError(t, err)
	require.Len(t, expired, 1)
	assert.Equal(t, "n1", expired[0].ID)

	claimed, err = store.MarkOffline(ctx, "n1")
	require.NoError(t, err)
	assert.True(t, claimed)
	claimed, err = store.MarkOffline(ctx, "n1")
	require.NoError(t, err)
	assert.False(t, claimed)
	got, err = store.Get(ctx, "n1")
	require.NoError(t, err)
	assert.False(t, got.Alived)
	assert.True(t, got.ExpireAt.IsZero())

	// Upsert 可恢复在线元信息；不覆盖 Touch 写入的过期时间，离线时清空过期时间
	touched, err = store.Touch(ctx, "n1", time.Minute)
	require.NoError(t, err)
	assert.True(t, touched)
	touchedNode, err := store.Get(ctx, "n1")
	require.NoError(t, err)
	touchedExpire := touchedNode.ExpireAt
	n.Alived = true
	n.ExpireAt = time.Now().UTC().Add(3 * time.Minute)
	require.NoError(t, store.Upsert(ctx, n))
	got, err = store.Get(ctx, "n1")
	require.NoError(t, err)
	assert.Equal(t, touchedExpire.Unix(), got.ExpireAt.Unix(), "Upsert 不应覆盖 Touch 写入的过期时间")

	n.Alived = false
	n.DownTime = now.Add(time.Minute)
	require.NoError(t, store.Upsert(ctx, n))
	alive, err = store.IsAlive(ctx, "n1")
	require.NoError(t, err)
	assert.False(t, alive)
	got, err = store.Get(ctx, "n1")
	require.NoError(t, err)
	assert.Equal(t, now.Add(time.Minute).Unix(), got.DownTime.Unix())
	assert.True(t, got.ExpireAt.IsZero(), "离线节点应清空过期时间")

	require.NoError(t, store.Upsert(ctx, &cronsun.Node{ID: "n2", IP: "10.0.0.2"}))
	nodes, err := store.List(ctx)
	require.NoError(t, err)
	require.Len(t, nodes, 2)
	assert.Equal(t, "n1", nodes[0].ID)

	require.NoError(t, store.Delete(ctx, "n1"))
	assert.ErrorIs(t, store.Delete(ctx, "n1"), cronsun.ErrNotFound)
	_, err = store.Get(ctx, "n1")
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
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
	start := make(chan struct{})
	var (
		wg         sync.WaitGroup
		holders    atomic.Int32
		maxHolders atomic.Int32
		winners    atomic.Int32
	)
	for range n {
		wg.Go(func() {
			<-start
			lock, ok, err := coord.Acquire(ctx, "same-job", time.Minute)
			if err != nil {
				t.Errorf("acquire err: %v", err)
				return
			}
			if !ok {
				return
			}
			winners.Add(1)
			cur := holders.Add(1)
			for {
				peak := maxHolders.Load()
				if cur <= peak || maxHolders.CompareAndSwap(peak, cur) {
					break
				}
			}
			// 持锁一段时间，让真实并发冲突有机会暴露；若互斥失效 maxHolders 会大于 1。
			time.Sleep(30 * time.Millisecond)
			holders.Add(-1)
			if err := lock.Unlock(ctx); err != nil {
				t.Errorf("unlock err: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()

	assert.Equal(t, int32(1), maxHolders.Load(), "同一 key 不允许并发同时持锁")
	assert.GreaterOrEqual(t, winners.Load(), int32(1))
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

	job := &cronsun.Job{ID: "j1", Name: "n", Group: "g1", Command: "echo hi"}
	require.NoError(t, repo.Jobs.Put(ctx, job))

	updated := *job
	updated.Name = "updated"
	err := repo.Jobs.Move(ctx, &updated, "g1", job.Version+99)
	assert.ErrorIs(t, err, cronsun.ErrValueMayChanged)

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
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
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
	require.NoError(t, repo.Jobs.Put(ctx, &cronsun.Job{ID: "j1", Name: "j1", Group: "g1", Command: "true"}))
	oldLog := &cronsun.JobLog{
		JobID: "j1", JobGroup: "g1", Name: "j1", Node: "n1",
		Hostname: "h1", IP: "10.0.0.1", Success: true,
		BeginTime: now.Add(-48 * time.Hour), EndTime: now.Add(-48*time.Hour + time.Minute),
	}
	freshLog := &cronsun.JobLog{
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

	latest, total, err := repo.JobLogs.ListLatest(ctx, cronsun.JobLogFilter{}, cronsun.LogListOptions{})
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, latest, 1)
	assert.Equal(t, freshLog.ID, latest[0].RefLogID)
	assert.Equal(t, "j1", latest[0].JobID)

	// 删除任务时应同步清理其最新日志
	require.NoError(t, repo.Jobs.Delete(ctx, "g1", "j1"))
	_, total, err = repo.JobLogs.ListLatest(ctx, cronsun.JobLogFilter{}, cronsun.LogListOptions{})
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
	latestNotice, err := coord.LatestNoticeID(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(0), latestNotice)

	require.NoError(t, coord.PutOnce(ctx, "g1", "j1", "n1"))
	require.NoError(t, coord.PutCsctl(ctx, &cronsun.CsctlCmd{Cmd: cronsun.NodeCmdSync, Include: []string{"n1"}}))
	require.NoError(t, coord.Notify(ctx, "n1", &cronsun.Message{Subject: "subj", Body: "body", To: []string{"a@b.c"}}))
	assert.ErrorIs(t, coord.PutCsctl(ctx, &cronsun.CsctlCmd{}), cronsun.ErrInvalidNodeCmd)

	// Notify 写入独立 notices 表，不污染控制指令游标
	latest, err = coord.LatestInstructionID(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2), latest)

	list, err := coord.PollInstructions(ctx, 0, 200)
	require.NoError(t, err)
	require.Len(t, list, 2)
	baseID := latest - 1
	assert.Equal(t, baseID, list[0].ID)
	assert.Equal(t, cronsun.InstructionOnce, list[0].Kind)
	var once cronsun.OnceEvent
	require.NoError(t, json.Unmarshal([]byte(list[0].Payload), &once))
	assert.Equal(t, cronsun.OnceEvent{Group: "g1", JobID: "j1", NodeID: "n1"}, once)

	assert.Equal(t, cronsun.InstructionCsctl, list[1].Kind)
	var cmd cronsun.CsctlCmd
	require.NoError(t, json.Unmarshal([]byte(list[1].Payload), &cmd))
	assert.Equal(t, cronsun.NodeCmdSync, cmd.Cmd)
	assert.Equal(t, []string{"n1"}, cmd.Include)

	// 按游标增量获取
	rest, err := coord.PollInstructions(ctx, baseID, 200)
	require.NoError(t, err)
	require.Len(t, rest, 1)
	assert.Equal(t, baseID+1, rest[0].ID)

	// 通知独立游标与内容
	noticeLatest, err := coord.LatestNoticeID(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), noticeLatest)
	notices, err := coord.PollNotices(ctx, 0, 200)
	require.NoError(t, err)
	require.Len(t, notices, 1)
	assert.Equal(t, noticeLatest, notices[0].ID)
	var msg cronsun.Message
	require.NoError(t, json.Unmarshal([]byte(notices[0].Payload), &msg))
	assert.Equal(t, "subj", msg.Subject)
	assert.Equal(t, "body", msg.Body)
	restNotices, err := coord.PollNotices(ctx, noticeLatest, 200)
	require.NoError(t, err)
	assert.Empty(t, restNotices)

	// 历史指令与通知清理
	old := time.Now().Add(-48 * time.Hour)
	_, err = s.Client().Instruction.Create().SetKind(cronsun.InstructionOnce).SetPayload("{}").SetCreatedAt(old).Save(ctx)
	require.NoError(t, err)
	_, err = s.Client().Notice.Create().SetPayload("{}").SetCreatedAt(old).Save(ctx)
	require.NoError(t, err)
	require.NoError(t, s.CleanupInstructions(ctx, time.Now().Add(-24*time.Hour)))
	n, err := s.Client().Instruction.Query().Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	nn, err := s.Client().Notice.Query().Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, nn)
}

func TestSQLProcsAndRefresh(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord := s.Coordinator()
	oldTTL := conf.Get().ProcTTL
	conf.Get().ProcTTL = 60
	t.Cleanup(func() { conf.Get().ProcTTL = oldTTL })

	start := time.Now().Truncate(time.Millisecond)
	p1 := &cronsun.Process{ID: "101", JobID: "j1", Group: "g1", NodeID: "n1"}
	p1.Time = start
	p2 := &cronsun.Process{ID: "102", JobID: "j1", Group: "g1", NodeID: "n2"}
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
	_, err = s.Client().Proc.Update().SetExpireAt(time.Now().Add(-time.Minute).UTC()).Save(ctx)
	require.NoError(t, err)
	sqlCoord, ok := coord.(*sqlCoordinator)
	require.True(t, ok)
	sqlCoord.expireAll(ctx)
	_, err = coord.GetProc(ctx, p1)
	assert.ErrorIs(t, err, cronsun.ErrNotFound)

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
		SetExpireAt(time.Now().Add(-time.Minute).UTC()).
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

func TestSQLJobStoreMoveCrossGroup(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()

	rule := []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}}
	job := &cronsun.Job{ID: "j1", Name: "v1", Group: "g1", Command: "echo 1", Rules: rule}
	require.NoError(t, repo.Jobs.Put(ctx, job))
	v1 := job.Version

	// 原分组不存在返回 ErrNotFound
	err := repo.Jobs.Move(ctx, &cronsun.Job{ID: "missing", Name: "m", Group: "g2", Command: "true", Rules: rule}, "g1", 1)
	assert.ErrorIs(t, err, cronsun.ErrNotFound)

	// 更新一次让版本递增，确保迁移后版本继续递增而非重置
	job.Name = "v2"
	require.NoError(t, repo.Jobs.Update(ctx, job, v1))
	v2 := job.Version
	require.Equal(t, v1+1, v2)

	// 版本不匹配返回 ErrValueMayChanged，原数据不变
	mismatch := *job
	mismatch.Name = "v3"
	mismatch.Group = "g2"
	err = repo.Jobs.Move(ctx, &mismatch, "g1", v2+99)
	assert.ErrorIs(t, err, cronsun.ErrValueMayChanged)
	orig, err := repo.Jobs.Get(ctx, "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, "v2", orig.Name)
	assert.Equal(t, v2, orig.Version)

	// 先写入旧分组的最新日志，迁移成功后应被清理
	now := time.Now().UTC()
	require.NoError(t, repo.JobLogs.Create(ctx, &cronsun.JobLog{
		JobID: "j1", JobGroup: "g1", Name: "v2", Node: "n1", Hostname: "h1", IP: "10.0.0.1",
		Command: "echo 1", Output: "ok", Success: true,
		BeginTime: now, EndTime: now.Add(time.Millisecond),
	}))

	moved := *orig
	moved.Group = "g2"
	moved.Name = "v3"
	require.NoError(t, repo.Jobs.Move(ctx, &moved, "g1", v2))
	assert.Equal(t, v2+1, moved.Version)

	_, err = repo.Jobs.Get(ctx, "g1", "j1")
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
	got, err := repo.Jobs.Get(ctx, "g2", "j1")
	require.NoError(t, err)
	assert.Equal(t, "v3", got.Name)
	assert.Equal(t, v2+1, got.Version)
	latest, err := repo.JobLogs.LatestByJobs(ctx, []cronsun.JobRef{{Group: "g1", ID: "j1"}})
	require.NoError(t, err)
	assert.Empty(t, latest)

	// 目标分组已存在相同 job.ID 时事务回滚，原任务和最新日志完好
	seed1 := &cronsun.Job{ID: "j2", Name: "g1-job", Group: "g1", Command: "echo g1", Rules: rule}
	seed2 := &cronsun.Job{ID: "j2", Name: "g2-job", Group: "g2", Command: "echo g2", Rules: rule}
	require.NoError(t, repo.Jobs.Put(ctx, seed1))
	require.NoError(t, repo.Jobs.Put(ctx, seed2))
	require.NoError(t, repo.JobLogs.Create(ctx, &cronsun.JobLog{
		JobID: "j2", JobGroup: "g1", Name: "g1-job", Node: "n1", Hostname: "h1", IP: "10.0.0.1",
		Command: "echo g1", Output: "ok", Success: true,
		BeginTime: now, EndTime: now.Add(time.Millisecond),
	}))

	conflict := *seed1
	conflict.Group = "g2"
	conflict.Name = "conflict"
	err = repo.Jobs.Move(ctx, &conflict, "g1", seed1.Version)
	require.Error(t, err)
	assert.True(t, IsUniqueViolation(err), "expected unique violation, got %v", err)

	stillG1, err := repo.Jobs.Get(ctx, "g1", "j2")
	require.NoError(t, err)
	assert.Equal(t, "g1-job", stillG1.Name)
	assert.Equal(t, seed1.Version, stillG1.Version)
	latest, err = repo.JobLogs.LatestByJobs(ctx, []cronsun.JobRef{{Group: "g1", ID: "j2"}})
	require.NoError(t, err)
	assert.NotEmpty(t, latest)

	stillG2, err := repo.Jobs.Get(ctx, "g2", "j2")
	require.NoError(t, err)
	assert.Equal(t, "g2-job", stillG2.Name)
	assert.Equal(t, seed2.Version, stillG2.Version)
}

func TestSQLJobLogLatestByJobsDistinctGroups(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()
	now := time.Now().UTC()

	for _, group := range []string{"g1", "g2"} {
		require.NoError(t, repo.JobLogs.Create(ctx, &cronsun.JobLog{
			JobID: "dup", JobGroup: group, Name: group, Node: "n1", Hostname: "h1", IP: "10.0.0.1",
			Command: "echo " + group, Output: group, Success: true,
			BeginTime: now, EndTime: now.Add(time.Millisecond),
		}))
	}

	m, err := repo.JobLogs.LatestByJobs(ctx, []cronsun.JobRef{{Group: "g1", ID: "dup"}, {Group: "g2", ID: "dup"}})
	require.NoError(t, err)
	require.Len(t, m, 2)
	assert.Equal(t, "g1", m[cronsun.JobRef{Group: "g1", ID: "dup"}.Key()].JobGroup)
	assert.Equal(t, "g2", m[cronsun.JobRef{Group: "g2", ID: "dup"}.Key()].JobGroup)

	// 仅查询其中一个分组时不应返回另一分组的记录
	m, err = repo.JobLogs.LatestByJobs(ctx, []cronsun.JobRef{{Group: "g1", ID: "dup"}})
	require.NoError(t, err)
	require.Len(t, m, 1)
	assert.Contains(t, m, cronsun.JobRef{Group: "g1", ID: "dup"}.Key())
}

func TestSQLInstructionsConcurrentWritesKeepCursorOrder(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	coord := s.Coordinator()

	const (
		writers   = 4
		perWriter = 10
		total     = writers * perWriter
	)
	expected := make(map[string]struct{}, total)
	for w := range writers {
		for i := range perWriter {
			expected[fmt.Sprintf("g%d/j%d-%d", w, w, i)] = struct{}{}
		}
	}

	errCh := make(chan error, writers)
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := range perWriter {
				if err := coord.PutOnce(ctx, fmt.Sprintf("g%d", w), fmt.Sprintf("j%d-%d", w, i), "n1"); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}

	got := make(map[string]int, total)
	var cursor int64
	for len(got) < total {
		select {
		case err := <-errCh:
			t.Fatalf("put once err: %v", err)
		case <-ctx.Done():
			t.Fatalf("timeout waiting instructions, got %d/%d", len(got), total)
		default:
		}
		list, err := coord.PollInstructions(ctx, cursor, 5)
		require.NoError(t, err)
		if len(list) == 0 {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		for _, ins := range list {
			if ins.ID <= cursor {
				t.Fatalf("instruction id %d <= cursor %d", ins.ID, cursor)
			}
			cursor = ins.ID
			if ins.Kind != cronsun.InstructionOnce {
				continue
			}
			var ev cronsun.OnceEvent
			require.NoError(t, json.Unmarshal([]byte(ins.Payload), &ev))
			got[ev.Group+"/"+ev.JobID]++
		}
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("writers did not finish")
	}
	select {
	case err := <-errCh:
		t.Fatalf("put once err: %v", err)
	default:
	}
	assert.Len(t, got, total)
	for key := range expected {
		assert.Equal(t, 1, got[key], "missing or duplicated instruction %s", key)
	}
}

func TestSQLRefreshProcsZeroTTLAndLazyExpire(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord := s.Coordinator()
	oldTTL := conf.Get().ProcTTL
	t.Cleanup(func() { conf.Get().ProcTTL = oldTTL })

	conf.Get().ProcTTL = 60
	start := time.Now().UTC()
	p := &cronsun.Process{ID: "100", JobID: "j1", Group: "g1", NodeID: "n1"}
	p.Time = start
	require.NoError(t, coord.PutProc(ctx, p))

	// 置为过期后 GetProc 应惰性删除记录并返回 ErrNotFound
	_, err := s.Client().Proc.Update().
		Where(proc.ProcIDEQ("100")).
		SetExpireAt(time.Now().UTC().Add(-time.Minute)).
		Save(ctx)
	require.NoError(t, err)
	_, err = coord.GetProc(ctx, p)
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
	cnt, err := s.Client().Proc.Query().Where(proc.ProcIDEQ("100")).Count(ctx)
	require.NoError(t, err)
	assert.Zero(t, cnt)

	// ProcTTL <= 0 时刷新应把 expire_at 置为 NULL（不过期）
	conf.Get().ProcTTL = 0
	p2 := &cronsun.Process{ID: "101", JobID: "j2", Group: "g1", NodeID: "n1"}
	p2.Time = start
	require.NoError(t, coord.PutProc(ctx, p2))
	require.NoError(t, coord.RefreshProcs(ctx, "n1"))
	rec, err := s.Client().Proc.Query().Where(proc.ProcIDEQ("101")).Only(ctx)
	require.NoError(t, err)
	assert.Nil(t, rec.ExpireAt)
	got, err := coord.GetProc(ctx, p2)
	require.NoError(t, err)
	assert.Equal(t, "101", got.ID)
}

func TestSQLCleanupBatchedDeletes(t *testing.T) {
	oldBatch := cleanupBatchSize
	cleanupBatchSize = 2
	t.Cleanup(func() { cleanupBatchSize = oldBatch })

	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()
	now := time.Now().UTC().Truncate(time.Millisecond)

	require.NoError(t, repo.Jobs.Put(ctx, &cronsun.Job{ID: "j1", Name: "j1", Group: "g1", Command: "true"}))
	for i := range 5 {
		require.NoError(t, repo.JobLogs.Create(ctx, &cronsun.JobLog{
			JobID: "j1", JobGroup: "g1", Name: "j1", Node: fmt.Sprintf("n%d", i),
			Hostname: "h", IP: "10.0.0.1", Command: "true", Success: true,
			BeginTime: now.Add(-48 * time.Hour), EndTime: now.Add(-48*time.Hour + time.Minute),
		}))
	}
	fresh := &cronsun.JobLog{
		JobID: "j1", JobGroup: "g1", Name: "j1", Node: "fresh",
		Hostname: "h", IP: "10.0.0.1", Command: "true", Success: true,
		BeginTime: now, EndTime: now.Add(time.Minute),
	}
	require.NoError(t, repo.JobLogs.Create(ctx, fresh))

	// 孤儿最新日志（任务不存在）也应被分批清理
	_, err := s.Client().JobLatestLog.Create().
		SetLogID("orphan").SetRefLogID("orphan").
		SetJobID("missing").SetJobGroup("g1").SetNodeID("n9").
		SetBeginTime(now).SetEndTime(now.Add(time.Minute)).
		Save(ctx)
	require.NoError(t, err)

	require.NoError(t, repo.JobLogs.Cleanup(ctx, now, 24*time.Hour))

	logCount, err := s.Client().JobLog.Query().Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, logCount)
	latestCount, err := s.Client().JobLatestLog.Query().Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, latestCount)
	orphanCount, err := s.Client().JobLatestLog.Query().Where(joblatestlog.LogIDEQ("orphan")).Count(ctx)
	require.NoError(t, err)
	assert.Zero(t, orphanCount)

	// 指令表分批清理
	before := now.Add(-24 * time.Hour)
	for range 5 {
		_, err := s.Client().Instruction.Create().
			SetKind(cronsun.InstructionOnce).SetPayload("{}").SetCreatedAt(now.Add(-48 * time.Hour)).
			Save(ctx)
		require.NoError(t, err)
	}
	_, err = s.Client().Instruction.Create().
		SetKind(cronsun.InstructionOnce).SetPayload("{}").SetCreatedAt(now).
		Save(ctx)
	require.NoError(t, err)
	require.NoError(t, s.CleanupInstructions(ctx, before))
	n, err := s.Client().Instruction.Query().Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

func TestRetryUniqueWriteTransientErrors(t *testing.T) {
	for _, msg := range []string{
		"database is locked",
		"Error 1213: Deadlock found when trying to get lock",
		"could not serialize access due to concurrent update",
	} {
		var attempts int
		err := retryUniqueWrite(func() error {
			attempts++
			if attempts == 1 {
				return errors.New(msg)
			}
			return nil
		})
		require.NoError(t, err, msg)
		assert.Equal(t, 2, attempts, msg)
	}

	attempts := 0
	err := retryUniqueWrite(func() error {
		attempts++
		return errors.New("disk full")
	})
	require.Error(t, err)
	assert.Equal(t, 1, attempts)

	assert.True(t, IsUniqueViolation(errors.New("Error 1062: Duplicate entry 'x' for key 'email'")))
	assert.True(t, IsUniqueViolation(errors.New(`pq: duplicate key value violates unique constraint "u"`)))
	assert.False(t, IsUniqueViolation(errors.New("some other error")))
}

func TestSQLJobLogStoreCreateClearsCleanupAndRejectsDuplicateID(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()
	now := time.Now().UTC().Truncate(time.Millisecond)

	first := &cronsun.JobLog{
		ID: "fixed-log-id", JobID: "j1", JobGroup: "g1", Name: "j1", Node: "n1",
		Hostname: "h1", IP: "10.0.0.1", Command: "true", Output: "first", Success: true,
		BeginTime: now, EndTime: now.Add(time.Second), Cleanup: now.Add(time.Hour),
	}
	require.NoError(t, repo.JobLogs.Create(ctx, first))

	// 重复 log_id 应返回错误（唯一约束重试后仍失败）
	dup := *first
	dup.Output = "dup"
	require.Error(t, repo.JobLogs.Create(ctx, &dup))

	latestRow, err := s.Client().JobLatestLog.Query().
		Where(joblatestlog.JobIDEQ("j1"), joblatestlog.JobGroupEQ("g1"), joblatestlog.NodeIDEQ("n1")).
		Only(ctx)
	require.NoError(t, err)
	require.NotNil(t, latestRow.Cleanup)
	assert.Equal(t, first.ID, latestRow.RefLogID)

	// 后续日志 Cleanup 为空时，应清空 latest 表中的 cleanup 字段
	second := &cronsun.JobLog{
		JobID: "j1", JobGroup: "g1", Name: "j1", Node: "n1",
		Hostname: "h1", IP: "10.0.0.1", Command: "true", Output: "second", Success: true,
		BeginTime: now.Add(time.Minute), EndTime: now.Add(time.Minute + time.Second),
	}
	require.NoError(t, repo.JobLogs.Create(ctx, second))
	latestRow, err = s.Client().JobLatestLog.Query().
		Where(joblatestlog.JobIDEQ("j1"), joblatestlog.JobGroupEQ("g1"), joblatestlog.NodeIDEQ("n1")).
		Only(ctx)
	require.NoError(t, err)
	assert.Nil(t, latestRow.Cleanup)
	assert.Equal(t, second.ID, latestRow.RefLogID)
}

func TestSQLAccountStoreConcurrentCreateSameEmail(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	store := s.Repository().Accounts

	const n = 5
	start := make(chan struct{})
	var wg sync.WaitGroup
	var success, failed atomic.Int32
	for range n {
		wg.Go(func() {
			<-start
			err := store.Create(ctx, &cronsun.Account{
				Role:   cronsun.Developer,
				Email:  "same@example.com",
				Status: cronsun.UserActived,
				Salt:   "salt",
			})
			if err == nil {
				success.Add(1)
				return
			}
			assert.True(t, IsUniqueViolation(err), "unexpected error: %v", err)
			failed.Add(1)
		})
	}
	close(start)
	wg.Wait()

	assert.Equal(t, int32(1), success.Load())
	assert.Equal(t, int32(n-1), failed.Load())
	list, err := store.List(ctx, cronsun.AccountQuery{})
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, "same@example.com", list[0].Email)
}
