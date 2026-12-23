package cronsun

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/ent/joblock"
	"github.com/shunfei/cronsun/ent/nodepresence"
)

func newTestSQLStorage(t *testing.T) *SQLStorage {
	t.Helper()
	s, err := OpenSQL(&conf.SQLConfig{Driver: "sqlite3", DSN: ":memory:"})
	require.NoError(t, err)
	// 测试中缩短轮询间隔，避免等待默认的 500ms 生产周期。
	s.coord.pollInterval = 50 * time.Millisecond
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

func TestSQLWatchJobsAndGroups(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	jobsCh, err := s.Coordinator().WatchJobs(ctx)
	require.NoError(t, err)
	groupsCh, err := s.Coordinator().WatchGroups(ctx)
	require.NoError(t, err)

	job := &Job{ID: "j1", Name: "job1", Group: "g1", Command: "echo", Rules: []*JobRule{{ID: "r1", Timer: "* * * * * *"}}}
	require.NoError(t, s.Repository().Jobs.Put(ctx, job))

	select {
	case ev := <-jobsCh:
		require.Equal(t, EventCreate, ev.Type)
		require.NotNil(t, ev.Job)
		assert.Equal(t, "j1", ev.Job.ID)
		require.NotNil(t, ev.Job.Rules[0].Schedule)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting job create event")
	}

	job.Name = "job1-mod"
	require.NoError(t, s.Repository().Jobs.Put(ctx, job))
	select {
	case ev := <-jobsCh:
		require.Equal(t, EventModify, ev.Type)
		assert.Equal(t, "job1-mod", ev.Job.Name)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting job modify event")
	}

	require.NoError(t, s.Repository().Jobs.Delete(ctx, "g1", "j1"))
	select {
	case ev := <-jobsCh:
		require.Equal(t, EventDelete, ev.Type)
		assert.Equal(t, "j1", ev.ID)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting job delete event")
	}

	g := &Group{ID: "ng1", Name: "group1", NodeIDs: []string{"n1"}}
	require.NoError(t, s.Repository().Groups.Put(ctx, g))
	select {
	case ev := <-groupsCh:
		require.Equal(t, EventCreate, ev.Type)
		require.NotNil(t, ev.Group)
		assert.Equal(t, "ng1", ev.Group.ID)
		assert.Equal(t, []string{"n1"}, ev.Group.NodeIDs)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting group create event")
	}

	g.Name = "group1-mod"
	require.NoError(t, s.Repository().Groups.Put(ctx, g))
	select {
	case ev := <-groupsCh:
		require.Equal(t, EventModify, ev.Type)
		assert.Equal(t, "group1-mod", ev.Group.Name)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting group modify event")
	}

	require.NoError(t, s.Repository().Groups.Delete(ctx, "ng1"))
	select {
	case ev := <-groupsCh:
		require.Equal(t, EventDelete, ev.Type)
		assert.Equal(t, "ng1", ev.ID)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting group delete event")
	}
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

	n := &Node{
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

func TestSQLOnceCsctlNoticesWatch(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	coord := s.Coordinator()

	onceCh, err := coord.WatchOnce(ctx)
	require.NoError(t, err)
	require.NoError(t, coord.PutOnce(ctx, "g1", "j1", "n1"))
	select {
	case ev := <-onceCh:
		assert.Equal(t, OnceEvent{Group: "g1", JobID: "j1", NodeID: "n1"}, ev)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting once event")
	}

	csctlCh, err := coord.WatchCsctl(ctx)
	require.NoError(t, err)
	assert.ErrorIs(t, coord.PutCsctl(ctx, &CsctlCmd{}), ErrInvalidNodeCmd)
	require.NoError(t, coord.PutCsctl(ctx, &CsctlCmd{Cmd: NodeCmdSync, Include: []string{"n1"}}))
	select {
	case ev := <-csctlCh:
		require.NotNil(t, ev.Cmd)
		assert.Equal(t, NodeCmdSync, ev.Cmd.Cmd)
		assert.Equal(t, []string{"n1"}, ev.Cmd.Include)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting csctl event")
	}

	notice1, err := coord.WatchNotices(ctx)
	require.NoError(t, err)
	notice2, err := coord.WatchNotices(ctx)
	require.NoError(t, err)
	msg := &Message{Subject: "subj", Body: "body", To: []string{"a@b.c"}}
	require.NoError(t, coord.Notify(ctx, "n1", msg))
	for _, ch := range []<-chan *Message{notice1, notice2} {
		select {
		case got := <-ch:
			require.NotNil(t, got)
			assert.Equal(t, "subj", got.Subject)
			assert.Equal(t, "body", got.Body)
		case <-time.After(3 * time.Second):
			t.Fatal("timeout waiting notice")
		}
	}
}

func TestSQLNodePresenceLeaseAndWatch(t *testing.T) {
	s := newTestSQLStorage(t)
	s.StartSweeper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	coord := s.Coordinator()

	nodeCh, err := coord.WatchNode(ctx)
	require.NoError(t, err)

	lease, err := coord.GrantLease(ctx, time.Second)
	require.NoError(t, err)
	require.NoError(t, coord.PutNodePresence(ctx, "n1", "123", lease))

	pid, exists, err := coord.GetNodePresence(ctx, "n1")
	require.NoError(t, err)
	assert.True(t, exists)
	assert.Equal(t, "123", pid)

	ids, err := coord.ListConnectedNodes(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"n1"}, ids)

	select {
	case ev := <-nodeCh:
		assert.Equal(t, EventCreate, ev.Type)
		assert.Equal(t, "n1", ev.ID)
		assert.Equal(t, "123", ev.PID)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting node create")
	}

	// KeepAlive 续期后不会过期
	time.Sleep(400 * time.Millisecond)
	require.NoError(t, lease.KeepAlive(ctx))
	time.Sleep(600 * time.Millisecond)
	_, exists, err = coord.GetNodePresence(ctx, "n1")
	require.NoError(t, err)
	assert.True(t, exists, "lease keepalive should extend presence")

	// 停止续期后由巡检清理并产生 delete 事件
	select {
	case ev := <-nodeCh:
		assert.Equal(t, EventDelete, ev.Type)
		assert.Equal(t, "n1", ev.ID)
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting node delete")
	}
	_, exists, err = coord.GetNodePresence(ctx, "n1")
	require.NoError(t, err)
	assert.False(t, exists)

	// Revoke 主动清理关联数据
	lease2, err := coord.GrantLease(ctx, time.Minute)
	require.NoError(t, err)
	require.NoError(t, coord.PutNodePresence(ctx, "n2", "456", lease2))
	<-nodeCh // create
	require.NoError(t, lease2.Revoke(ctx))
	_, exists, err = coord.GetNodePresence(ctx, "n2")
	require.NoError(t, err)
	assert.False(t, exists)
	select {
	case ev := <-nodeCh:
		assert.Equal(t, EventDelete, ev.Type)
		assert.Equal(t, "n2", ev.ID)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting node delete after revoke")
	}

	// ClaimNodeOffline 去重，重新注册后重置
	claimer, ok := coord.(NodeOfflineAlertClaimer)
	require.True(t, ok)
	claimed, err := claimer.ClaimNodeOffline(ctx, "n2")
	require.NoError(t, err)
	assert.True(t, claimed)
	claimed, err = claimer.ClaimNodeOffline(ctx, "n2")
	require.NoError(t, err)
	assert.False(t, claimed)
	require.NoError(t, coord.PutNodePresence(ctx, "n2", "456", nil))
	claimed, err = claimer.ClaimNodeOffline(ctx, "n2")
	require.NoError(t, err)
	assert.True(t, claimed)
	require.NoError(t, coord.DeleteNodePresence(ctx, "n2"))
}

func TestSQLProcsAndLease(t *testing.T) {
	s := newTestSQLStorage(t)
	s.StartSweeper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	coord := s.Coordinator()

	procCh, err := coord.WatchProcs(ctx, "n1")
	require.NoError(t, err)

	lease, err := coord.GrantLease(ctx, time.Second)
	require.NoError(t, err)
	start := time.Now().Truncate(time.Millisecond)
	p1 := &Process{ID: "101", JobID: "j1", Group: "g1", NodeID: "n1"}
	p1.Time = start
	p2 := &Process{ID: "102", JobID: "j1", Group: "g1", NodeID: "n2"}
	p2.Time = start
	require.NoError(t, coord.PutProc(ctx, p1, lease))
	require.NoError(t, coord.PutProc(ctx, p2, lease))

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

	select {
	case ev := <-procCh:
		assert.Equal(t, EventCreate, ev.Type)
		assert.Equal(t, "101", ev.Process.ID)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting proc create")
	}

	// n2 的 proc 不会投递给 n1 watcher
	got.Killed = true
	require.NoError(t, coord.PutProc(ctx, got, nil))
	select {
	case ev := <-procCh:
		assert.Equal(t, EventModify, ev.Type)
		assert.True(t, ev.Process.Killed)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting proc modify")
	}

	// 共享 lease 续期
	time.Sleep(400 * time.Millisecond)
	require.NoError(t, lease.KeepAlive(ctx))
	time.Sleep(600 * time.Millisecond)
	n, err = coord.CountRunning(ctx, "n1", "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	// 过期后清理
	select {
	case ev := <-procCh:
		assert.Equal(t, EventDelete, ev.Type)
		assert.Equal(t, "101", ev.Process.ID)
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting proc delete")
	}
	_, err = coord.GetProc(ctx, p1)
	assert.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, coord.DeleteProc(ctx, p2))
	procs, err = coord.ListProcs(ctx, "")
	require.NoError(t, err)
	assert.Empty(t, procs)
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

func TestSQLLeaseKeepAliveDetectsLostPresence(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord, ok := s.Coordinator().(*sqlCoordinator)
	require.True(t, ok)
	lease, err := coord.GrantLease(ctx, time.Minute)
	require.NoError(t, err)
	require.NoError(t, coord.PutNodePresence(ctx, "n1", "123", lease))

	sl, ok := lease.(*sqlLease)
	require.True(t, ok)
	sl.mu.Lock()
	before := sl.expireAt
	sl.mu.Unlock()

	_, err = s.DB().ExecContext(ctx, "DELETE FROM node_presences WHERE node_id = ?", "n1")
	require.NoError(t, err)

	err = lease.KeepAlive(ctx)
	require.Error(t, err)

	sl.mu.Lock()
	assert.Equal(t, before, sl.expireAt)
	sl.mu.Unlock()
	managedLease, ok := lease.(*sqlLease)
	require.True(t, ok)
	assert.Empty(t, coord.ownedPresenceKeys(managedLease))
}

func TestSQLLeaseDetachesDeletedAndMissingProcs(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord, ok := s.Coordinator().(*sqlCoordinator)
	require.True(t, ok)
	lease, err := coord.GrantLease(ctx, time.Minute)
	require.NoError(t, err)
	managedLease, ok := lease.(*sqlLease)
	require.True(t, ok)

	p1 := &Process{ID: "101", JobID: "j1", Group: "g1", NodeID: "n1", Time: time.Now()}
	require.NoError(t, coord.PutProc(ctx, p1, lease))
	require.Len(t, coord.ownedProcKeys(managedLease), 1)

	require.NoError(t, coord.DeleteProc(ctx, p1))
	assert.Empty(t, coord.ownedProcKeys(managedLease))
	require.NoError(t, lease.KeepAlive(ctx))

	// proc 被其他路径删除后，KeepAlive 应忽略而不是让整份 lease 失效
	p2 := &Process{ID: "102", JobID: "j1", Group: "g1", NodeID: "n1", Time: time.Now()}
	require.NoError(t, coord.PutProc(ctx, p2, lease))
	_, err = s.DB().ExecContext(ctx, "DELETE FROM procs WHERE proc_id = ?", "102")
	require.NoError(t, err)
	require.NoError(t, lease.KeepAlive(ctx))
	assert.Empty(t, coord.ownedProcKeys(managedLease))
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

func TestSQLCleanupOldChanges(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()

	_, err := s.backend.client.Change.Create().
		SetTopic(sqlTopicJobs).
		SetCreatedAt(time.Now().Add(-2 * time.Hour)).
		Save(ctx)
	require.NoError(t, err)
	_, err = s.backend.client.Change.Create().
		SetTopic(sqlTopicJobs).
		SetCreatedAt(time.Now()).
		Save(ctx)
	require.NoError(t, err)

	require.NoError(t, s.CleanupChanges(ctx, time.Now().Add(-time.Hour)))
	count, err := s.backend.client.Change.Query().Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}

func TestSQLResetKeepsSerializationLocks(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()

	for _, key := range []string{"/user/lock", "__cronsun_internal_job_latest_log"} {
		_, err := s.backend.client.JobLock.Create().
			SetLockKey(key).
			SetOwner("user").
			SetExpireAt(time.Now()).
			Save(ctx)
		require.NoError(t, err)
	}

	require.NoError(t, s.Reset(ctx))

	exists, err := s.backend.client.JobLock.Query().Where(joblock.LockKeyEQ(sqlSerializeChanges)).Exist(ctx)
	require.NoError(t, err)
	assert.True(t, exists, "internal changes lock should survive Reset")
	for _, key := range []string{"/user/lock", "__cronsun_internal_job_latest_log"} {
		exists, err := s.backend.client.JobLock.Query().Where(joblock.LockKeyEQ(key)).Exist(ctx)
		require.NoError(t, err)
		assert.False(t, exists, "lock %q should be removed by Reset", key)
	}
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

func TestSQLDedupeJobLatestLogs(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// 表不存在时应直接返回成功
	require.NoError(t, dedupeJobLatestLogs(ctx, db))

	_, err = db.ExecContext(ctx, `CREATE TABLE job_latest_logs (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		node_id TEXT, job_group TEXT, job_id TEXT, log_id TEXT
	)`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `INSERT INTO job_latest_logs (node_id, job_group, job_id, log_id) VALUES
		('n1', 'g1', 'j1', 'old-1'),
		('n1', 'g1', 'j1', 'old-2'),
		('n1', 'g1', 'j1', 'keep'),
		('n2', 'g1', 'j1', 'other-node')`)
	require.NoError(t, err)

	require.NoError(t, dedupeJobLatestLogs(ctx, db))

	var count, keepCount int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM job_latest_logs`).Scan(&count))
	assert.Equal(t, 2, count)
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM job_latest_logs WHERE node_id='n1' AND log_id='keep'`).Scan(&keepCount))
	assert.Equal(t, 1, keepCount)
}

func TestSQLSweeperRunsOnlyWhenStarted(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	now := time.Now()

	_, err := s.Client().NodePresence.Create().
		SetNodeID("n-expired").
		SetPid("1").
		SetExpireAt(now.Add(-time.Minute)).
		Save(ctx)
	require.NoError(t, err)

	// OpenSQL 不再自动启动 sweeper，node 进程不承担全局清理。
	time.Sleep(300 * time.Millisecond)
	exists, err := s.Client().NodePresence.Query().Where(nodepresence.NodeIDEQ("n-expired")).Exist(ctx)
	require.NoError(t, err)
	assert.True(t, exists, "sweeper should not run before StartSweeper")

	s.StartSweeper()
	require.Eventually(t, func() bool {
		exists, err := s.Client().NodePresence.Query().Where(nodepresence.NodeIDEQ("n-expired")).Exist(ctx)
		return err == nil && !exists
	}, 6*time.Second, 50*time.Millisecond)
}

func TestSQLExpirePresenceDetachesOwner(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx := context.Background()
	coord, ok := s.Coordinator().(*sqlCoordinator)
	require.True(t, ok)
	lease, err := coord.GrantLease(ctx, time.Minute)
	require.NoError(t, err)
	require.NoError(t, coord.PutNodePresence(ctx, "n-old", "123", lease))

	_, err = s.DB().ExecContext(ctx, "UPDATE node_presences SET expire_at = ? WHERE node_id = ?",
		time.Now().Add(-time.Minute), "n-old")
	require.NoError(t, err)

	coord.expireAll(ctx)

	managed, ok := lease.(*sqlLease)
	require.True(t, ok)
	assert.Empty(t, coord.ownedPresenceKeys(managed))
}

func TestSQLWatchStartsFromCurrentRevision(t *testing.T) {
	s := newTestSQLStorage(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	job := &Job{ID: "j1", Name: "before", Group: "g1", Command: "echo", Rules: []*JobRule{{ID: "r1", Timer: "* * * * * *"}}}
	require.NoError(t, s.Repository().Jobs.Put(ctx, job))

	ch, err := s.Coordinator().WatchJobs(ctx)
	require.NoError(t, err)

	select {
	case ev := <-ch:
		t.Fatalf("unexpected historical event: %+v", ev)
	case <-time.After(200 * time.Millisecond):
	}

	job.Name = "after"
	require.NoError(t, s.Repository().Jobs.Put(ctx, job))
	select {
	case ev := <-ch:
		require.NotNil(t, ev.Job)
		assert.Equal(t, "after", ev.Job.Name)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting job modify event")
	}
}
