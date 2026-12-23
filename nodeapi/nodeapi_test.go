package nodeapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/nodeapi"
	"github.com/shunfei/cronsun/storage/sqlstore"
)

const testToken = "test-node-token"

func setupNodeAPI(t *testing.T) (*nodeapi.Client, string, *cronsun.Repository, cronsun.Coordinator, *sqlstore.SQLStorage) {
	t.Helper()
	client, baseURL, repo, coord, storage, _ := setupNodeAPIWithBroker(t)
	return client, baseURL, repo, coord, storage
}

func setupNodeAPIWithBroker(t *testing.T) (*nodeapi.Client, string, *cronsun.Repository, cronsun.Coordinator, *sqlstore.SQLStorage, *nodeapi.Broker) {
	t.Helper()
	oldLock := conf.Get().Lock
	oldProcTTL := conf.Get().ProcTTL
	conf.Get().Lock = "/cronsun/lock/"
	conf.Get().ProcTTL = 60
	t.Cleanup(func() {
		conf.Get().Lock = oldLock
		conf.Get().ProcTTL = oldProcTTL
	})

	storage, err := sqlstore.OpenSQL(&conf.SQLConfig{Driver: "sqlite3", DSN: ":memory:"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	repo := storage.Repository()
	coord := storage.Coordinator()
	broker := nodeapi.NewBroker()
	srv := httptest.NewServer(nodeapi.NewHandlerWithBroker(testToken, repo, coord, broker))
	t.Cleanup(srv.Close)

	client := nodeapi.NewClient(srv.URL, testToken)
	t.Cleanup(client.CloseIdleConnections)
	return client, srv.URL, repo, coord, storage, broker
}

func TestNodeAPIAuthAndNotFound(t *testing.T) {
	client, baseURL, _, _, _ := setupNodeAPI(t)
	bad := nodeapi.NewClient(baseURL, "wrong-token")
	_, err := bad.Repository().Nodes.IsAlive(context.Background(), "missing")
	require.Error(t, err)

	alive, err := client.Repository().Nodes.IsAlive(context.Background(), "missing")
	require.NoError(t, err)
	assert.False(t, alive)

	_, err = client.Repository().Nodes.Get(context.Background(), "missing")
	assert.True(t, errors.Is(err, cronsun.ErrNotFound), "expected ErrNotFound, got %v", err)
}

func TestNodeAPINodesAndSnapshot(t *testing.T) {
	client, _, repo, _, _ := setupNodeAPI(t)
	ctx := context.Background()
	nodes := client.Repository().Nodes

	node := &cronsun.Node{ID: "n1", PID: "123", IP: "10.0.0.1", Hostname: "host1", Version: "v1", Alived: true}
	require.NoError(t, nodes.Upsert(ctx, node))
	touched, err := nodes.Touch(ctx, "n1", time.Minute)
	require.NoError(t, err)
	assert.True(t, touched)
	alive, err := nodes.IsAlive(ctx, "n1")
	require.NoError(t, err)
	assert.True(t, alive)
	got, err := nodes.Get(ctx, "n1")
	require.NoError(t, err)
	assert.Equal(t, "host1", got.Hostname)
	assert.True(t, got.Alived)

	// 准备分组与任务
	require.NoError(t, repo.Groups.Put(ctx, &cronsun.Group{ID: "g1", Name: "g1", NodeIDs: []string{"n1"}}))
	require.NoError(t, repo.Groups.Put(ctx, &cronsun.Group{ID: "g2", Name: "g2", NodeIDs: []string{"n2"}}))
	require.NoError(t, repo.Jobs.Put(ctx, &cronsun.Job{
		ID: "j1", Name: "j1", Group: "default", Command: "echo 1",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "* * * * * *", GroupIDs: []string{"g1"}}},
	}))
	require.NoError(t, repo.Jobs.Put(ctx, &cronsun.Job{
		ID: "j2", Name: "j2", Group: "default", Command: "echo 2",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "* * * * * *", GroupIDs: []string{"g2"}}},
	}))

	snap := client.Repository().Snapshot
	gotSnap, err := snap.FetchSnapshot(ctx, "n1", 0, false)
	require.NoError(t, err)
	require.False(t, gotSnap.NotModified)
	require.Greater(t, gotSnap.Revision, int64(0))
	require.Len(t, gotSnap.Groups, 2)
	require.Len(t, gotSnap.Jobs, 1, "only jobs runnable on n1 should be returned")
	assert.Equal(t, "j1", gotSnap.Jobs[0].ID)
	require.Len(t, gotSnap.Jobs[0].Rules, 1)
	assert.Equal(t, "* * * * * *", gotSnap.Jobs[0].Rules[0].Timer)

	// revision 未变化时返回 not_modified
	notModified, err := snap.FetchSnapshot(ctx, "n1", gotSnap.Revision, true)
	require.NoError(t, err)
	assert.True(t, notModified.NotModified)

	// 配置变化后 revision 递增并返回新任务
	require.NoError(t, repo.Jobs.Put(ctx, &cronsun.Job{
		ID: "j3", Name: "j3", Group: "default", Command: "echo 3",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "* * * * * *", NodeIDs: []string{"n1"}}},
	}))
	changed, err := snap.FetchSnapshot(ctx, "n1", gotSnap.Revision, true)
	require.NoError(t, err)
	assert.False(t, changed.NotModified)
	assert.Greater(t, changed.Revision, gotSnap.Revision)
	require.Len(t, changed.Jobs, 2)

	// 节点删除
	require.NoError(t, nodes.Delete(ctx, "n1"))
	_, err = nodes.Get(ctx, "n1")
	assert.True(t, errors.Is(err, cronsun.ErrNotFound))
}

func TestNodeAPIInstructionsNoticesAndLogs(t *testing.T) {
	client, _, repo, _, _ := setupNodeAPI(t)
	ctx := context.Background()
	coord := client.Coordinator()

	require.NoError(t, coord.PutOnce(ctx, "g1", "j1", "n1"))
	require.NoError(t, coord.PutCsctl(ctx, &cronsun.CsctlCmd{Cmd: cronsun.NodeCmdSync, Include: []string{"n1"}}))
	require.ErrorIs(t, coord.PutCsctl(ctx, &cronsun.CsctlCmd{}), cronsun.ErrInvalidNodeCmd)
	require.NoError(t, coord.Notify(ctx, "n1", &cronsun.Message{Subject: "subj", Body: "body", To: []string{"a@b.c"}}))

	latest, err := coord.LatestInstructionID(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(2), latest)
	list, err := coord.PollInstructions(ctx, 0, 100)
	require.NoError(t, err)
	require.Len(t, list, 2)
	assert.Equal(t, cronsun.InstructionOnce, list[0].Kind)
	assert.Equal(t, cronsun.InstructionCsctl, list[1].Kind)

	latestNotice, err := coord.LatestNoticeID(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), latestNotice)
	notices, err := coord.PollNotices(ctx, 0, 100)
	require.NoError(t, err)
	require.Len(t, notices, 1)
	var msg cronsun.Message
	require.NoError(t, json.Unmarshal([]byte(notices[0].Payload), &msg))
	assert.Equal(t, "subj", msg.Subject)

	// 日志+统计合并上报
	now := time.Now().UTC()
	logEntry := &cronsun.JobLog{
		JobID: "j1", JobGroup: "g1", Name: "j1", Node: "n1", Hostname: "h1", IP: "10.0.0.1",
		Command: "echo hi", Output: "hi", Success: true,
		BeginTime: now, EndTime: now.Add(time.Second),
	}
	reporter, ok := client.Repository().JobLogs.(cronsun.JobLogReporter)
	require.True(t, ok, "rpc job log store should merge log and stat reporting")
	require.NoError(t, reporter.Report(ctx, logEntry, now.Format("2006-01-02"), true))

	list2, total, err := repo.JobLogs.List(ctx, cronsun.JobLogFilter{}, cronsun.LogListOptions{})
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, list2, 1)
	stored, err := repo.JobLogs.Get(ctx, list2[0].ID)
	require.NoError(t, err)
	assert.Equal(t, "echo hi", stored.Command)
	assert.Equal(t, "hi", stored.Output)
	stat, err := repo.Stats.JobStat(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), stat.Total)
	assert.Equal(t, int64(1), stat.Successed)

	require.NoError(t, client.Repository().Stats.IncrJobStat(ctx, now.Format("2006-01-02"), false))
	stat, err = repo.Stats.JobStat(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(2), stat.Total)
	assert.Equal(t, int64(1), stat.Failed)
}

func TestNodeAPIProcsAndLocks(t *testing.T) {
	client, _, _, _, _ := setupNodeAPI(t)
	ctx := context.Background()
	coord := client.Coordinator()

	start := time.Now().UTC().Truncate(time.Millisecond)
	p := &cronsun.Process{ID: "101", JobID: "j1", Group: "g1", NodeID: "n1"}
	p.Time = start
	require.NoError(t, coord.PutProc(ctx, p))
	procs, err := coord.ListProcs(ctx, "n1")
	require.NoError(t, err)
	require.Len(t, procs, 1)
	assert.Equal(t, "101", procs[0].ID)
	assert.Equal(t, start.Unix(), procs[0].Time.Unix())
	count, err := coord.CountRunning(ctx, "n1", "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)

	require.NoError(t, coord.RefreshProcs(ctx, "n1"))
	require.NoError(t, coord.MarkProcKilled(ctx, procs[0]))
	procs, err = coord.ListProcs(ctx, "n1")
	require.NoError(t, err)
	require.Len(t, procs, 1)
	assert.True(t, procs[0].Killed)

	require.NoError(t, coord.DeleteProc(ctx, procs[0]))
	procs, err = coord.ListProcs(ctx, "n1")
	require.NoError(t, err)
	assert.Empty(t, procs)

	// 分布式锁代理
	lock, ok, err := coord.Acquire(ctx, "job-key", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, lock)
	_, ok, err = coord.Acquire(ctx, "job-key", time.Minute)
	require.NoError(t, err)
	assert.False(t, ok)
	require.NoError(t, lock.KeepAlive(ctx))
	require.NoError(t, lock.Unlock(ctx))

	short, ok, err := coord.Acquire(ctx, "short-key", 50*time.Millisecond)
	require.NoError(t, err)
	require.True(t, ok)
	time.Sleep(120 * time.Millisecond)
	err = short.KeepAlive(ctx)
	assert.True(t, errors.Is(err, cronsun.ErrLockLost), "expected ErrLockLost, got %v", err)
	require.NoError(t, short.Unlock(ctx))

	reacquired, ok, err := coord.Acquire(ctx, "job-key", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, reacquired.Unlock(ctx))
}

func TestNodeAPIEventStream(t *testing.T) {
	client, _, _, _, _, broker := setupNodeAPIWithBroker(t)
	ctx, cancel := context.WithCancel(context.Background())
	connected := make(chan struct{}, 1)
	events := make(chan cronsun.Event, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = client.Repository().Events.WatchEvents(ctx, "n1",
			func() {
				select {
				case connected <- struct{}{}:
				default:
				}
			},
			func(ev cronsun.Event) { events <- ev })
	}()

	select {
	case <-connected:
	case <-time.After(2 * time.Second):
		t.Fatal("event stream did not connect")
	}

	broker.PublishConfigChanged()
	assert.Equal(t, cronsun.EventConfigChanged, waitEvent(t, events).Type)
	broker.PublishInstructions()
	assert.Equal(t, cronsun.EventInstructions, waitEvent(t, events).Type)
	broker.PublishKill("n1")
	assert.Equal(t, cronsun.EventProcKilled, waitEvent(t, events).Type)

	// 定向事件不应发给其他节点
	broker.PublishKill("n2")
	select {
	case ev := <-events:
		t.Fatalf("unexpected event for other node: %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WatchEvents did not stop after cancel")
	}
}

func waitEvent(t *testing.T, events <-chan cronsun.Event) cronsun.Event {
	t.Helper()
	select {
	case ev := <-events:
		return ev
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting event")
		return cronsun.Event{}
	}
}

func TestNodeAPIHeartbeatMergesProcsRefresh(t *testing.T) {
	client, _, _, coord, storage, _ := setupNodeAPIWithBroker(t)
	ctx := context.Background()
	nodes := client.Repository().Nodes
	hb, ok := nodes.(cronsun.NodeHeartbeater)
	require.True(t, ok, "rpc node store should implement merged heartbeat")

	require.NoError(t, nodes.Upsert(ctx, &cronsun.Node{
		ID: "n1", PID: "1", IP: "10.0.0.1", Hostname: "host1", Alived: true,
	}))
	start := time.Now().UTC()
	p := &cronsun.Process{ID: "101", JobID: "j1", Group: "g1", NodeID: "n1"}
	p.Time = start
	require.NoError(t, coord.PutProc(ctx, p))

	// 把执行中记录的过期时间改到过去，heartbeat 应同时刷新节点与 procs
	_, err := storage.Client().Proc.Update().SetExpireAt(time.Now().Add(-time.Minute).UTC()).Save(ctx)
	require.NoError(t, err)

	touched, err := hb.Heartbeat(ctx, "n1", time.Minute)
	require.NoError(t, err)
	assert.True(t, touched)
	procs, err := coord.ListProcs(ctx, "n1")
	require.NoError(t, err)
	require.Len(t, procs, 1, "heartbeat should refresh procs expiry")
	alive, err := nodes.IsAlive(ctx, "n1")
	require.NoError(t, err)
	assert.True(t, alive)
}

func TestNodeAPIBatchReporting(t *testing.T) {
	_, baseURL, repo, _, _, _ := setupNodeAPIWithBroker(t)
	ctx := context.Background()

	batched := nodeapi.NewClientWithOptions(baseURL, testToken, nodeapi.ClientOptions{
		Batching:      true,
		BatchSize:     2,
		FlushInterval: 20 * time.Millisecond,
		QueueSize:     10,
	})
	t.Cleanup(func() { batched.CloseIdleConnections() })
	reporter, ok := batched.Repository().JobLogs.(cronsun.JobLogReporter)
	require.True(t, ok)
	batchReporter, ok := batched.Repository().JobLogs.(cronsun.JobLogBatchReporter)
	require.True(t, ok)

	now := time.Now().UTC()
	mkLog := func(id string, success bool) *cronsun.JobLog {
		return &cronsun.JobLog{
			ID: id, JobID: "j1", JobGroup: "g1", Name: "j1", Node: "n1",
			Hostname: "h1", IP: "10.0.0.1", Command: "echo " + id, Output: "out-" + id,
			Success: success, BeginTime: now, EndTime: now.Add(time.Second),
		}
	}
	date := now.Format("2006-01-02")
	require.NoError(t, reporter.Report(ctx, mkLog("l1", true), date, true))
	require.NoError(t, reporter.Report(ctx, mkLog("l2", true), date, true))
	require.NoError(t, reporter.Report(ctx, mkLog("l3", false), date, false))

	require.Eventually(t, func() bool {
		_, total, err := repo.JobLogs.List(ctx, cronsun.JobLogFilter{}, cronsun.LogListOptions{})
		return err == nil && total == 3
	}, 2*time.Second, 10*time.Millisecond)
	stat, err := repo.Stats.JobStat(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(3), stat.Total)
	assert.Equal(t, int64(2), stat.Successed)
	assert.Equal(t, int64(1), stat.Failed)

	// 重复上报（网络重试）应保持幂等：不重复写日志也不重复累计统计
	require.NoError(t, batchReporter.ReportBatch(ctx, []cronsun.JobLogReport{
		{Log: mkLog("l1", true), Date: date, Success: true},
		{Log: mkLog("l2", true), Date: date, Success: true},
	}))
	_, total, err := repo.JobLogs.List(ctx, cronsun.JobLogFilter{}, cronsun.LogListOptions{})
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	stat, err = repo.Stats.JobStat(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(3), stat.Total)

	// Close 时应把队列中剩余日志 flush 出去
	flushing := nodeapi.NewClientWithOptions(baseURL, testToken, nodeapi.ClientOptions{
		Batching:      true,
		BatchSize:     100,
		FlushInterval: time.Hour,
		QueueSize:     10,
	})
	flushingReporter, ok := flushing.Repository().JobLogs.(cronsun.JobLogReporter)
	require.True(t, ok)
	require.NoError(t, flushingReporter.Report(ctx, mkLog("l4", true), date, true))
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	flushing.Close(closeCtx)
	stored, err := repo.JobLogs.Get(ctx, "l4")
	require.NoError(t, err)
	assert.Equal(t, "out-l4", stored.Output)

	// 队列满时丢弃新日志并计数
	overflow := nodeapi.NewClientWithOptions("http://127.0.0.1:1", testToken, nodeapi.ClientOptions{
		Batching:      true,
		BatchSize:     100,
		FlushInterval: time.Hour,
		QueueSize:     2,
	})
	overflowReporter, ok := overflow.Repository().JobLogs.(cronsun.JobLogReporter)
	require.True(t, ok)
	require.NoError(t, overflowReporter.Report(ctx, mkLog("q1", true), date, true))
	require.NoError(t, overflowReporter.Report(ctx, mkLog("q2", true), date, true))
	err = overflowReporter.Report(ctx, mkLog("q3", true), date, true)
	require.Error(t, err)
	assert.Equal(t, int64(1), overflow.DroppedReports())
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer shortCancel()
	overflow.Close(shortCtx)
}
