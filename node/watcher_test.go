package node

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

type nodeTestCoordinator struct {
	cronsun.Coordinator

	mu           sync.Mutex
	latestID     int64
	instructions []cronsun.Instruction
	procs        []*cronsun.Process
	refreshCalls int
}

func newNodeTestCoordinator() *nodeTestCoordinator {
	return &nodeTestCoordinator{}
}

func (c *nodeTestCoordinator) LatestInstructionID(ctx context.Context) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.latestID, nil
}

func (c *nodeTestCoordinator) PollInstructions(ctx context.Context, afterID int64, limit int) ([]cronsun.Instruction, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]cronsun.Instruction, 0, len(c.instructions))
	for _, ins := range c.instructions {
		if ins.ID > afterID {
			out = append(out, ins)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (c *nodeTestCoordinator) RefreshProcs(ctx context.Context, nodeID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refreshCalls++
	return nil
}

func (c *nodeTestCoordinator) ListProcs(ctx context.Context, nodeID string) ([]*cronsun.Process, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*cronsun.Process, 0, len(c.procs))
	for _, p := range c.procs {
		if nodeID == "" || p.NodeID == nodeID {
			out = append(out, &cronsun.Process{
				ID:         p.ID,
				JobID:      p.JobID,
				Group:      p.Group,
				NodeID:     p.NodeID,
				ProcessVal: p.ProcessVal,
			})
		}
	}
	return out, nil
}

func (c *nodeTestCoordinator) pushInstruction(ins cronsun.Instruction) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.instructions = append(c.instructions, ins)
	if ins.ID > c.latestID {
		c.latestID = ins.ID
	}
}

func (c *nodeTestCoordinator) refreshCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.refreshCalls
}

type testNodeStore struct {
	cronsun.NodeStore

	mu         sync.Mutex
	nodes      []*cronsun.Node
	byID       map[string]*cronsun.Node
	deleted    []string
	touchCalls int
}

func (s *testNodeStore) initLocked() {
	if s.byID == nil {
		s.byID = make(map[string]*cronsun.Node)
	}
}

func (s *testNodeStore) Upsert(ctx context.Context, node *cronsun.Node) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.initLocked()
	cp := *node
	s.nodes = append(s.nodes, &cp)
	stored := cp
	s.byID[node.ID] = &stored
	return nil
}

func (s *testNodeStore) Get(ctx context.Context, id string) (*cronsun.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.byID[id]
	if !ok {
		return nil, cronsun.ErrNotFound
	}
	cp := *n
	return &cp, nil
}

func (s *testNodeStore) Delete(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = append(s.deleted, id)
	delete(s.byID, id)
	return nil
}

func (s *testNodeStore) IsAlive(ctx context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.byID[id]
	if !ok || !n.Alived {
		return false, nil
	}
	if n.ExpireAt.IsZero() {
		return true, nil
	}
	return n.ExpireAt.After(time.Now().UTC()), nil
}

func (s *testNodeStore) Touch(ctx context.Context, id string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.touchCalls++
	n, ok := s.byID[id]
	if !ok {
		return false, nil
	}
	n.ExpireAt = time.Now().UTC().Add(ttl)
	n.Alived = true
	cp := *n
	s.nodes = append(s.nodes, &cp)
	return true, nil
}

func (s *testNodeStore) MarkOffline(ctx context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.byID[id]
	if !ok || !n.Alived || n.ExpireAt.IsZero() || n.ExpireAt.After(time.Now().UTC()) {
		return false, nil
	}
	n.Alived = false
	n.ExpireAt = time.Time{}
	return true, nil
}

func (s *testNodeStore) ListExpired(ctx context.Context) ([]*cronsun.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	out := make([]*cronsun.Node, 0)
	for _, n := range s.byID {
		if !n.Alived || n.ExpireAt.IsZero() || n.ExpireAt.After(now) {
			continue
		}
		cp := *n
		out = append(out, &cp)
	}
	return out, nil
}

func (s *testNodeStore) touchCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.touchCalls
}

func (s *testNodeStore) lastNode() *cronsun.Node {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.nodes) == 0 {
		return nil
	}
	return s.nodes[len(s.nodes)-1]
}

func TestNodePollInstructionsCsctl(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord

	// 首次轮询只初始化游标，不消费历史指令
	coord.pushInstruction(cronsun.Instruction{ID: 10, Kind: cronsun.InstructionNotice, Payload: "{}"})
	n.pollInstructions()
	assert.Empty(t, store.nodes)

	coord.pushInstruction(cronsun.Instruction{
		ID: 11, Kind: cronsun.InstructionCsctl,
		Payload: `{"Cmd":2}`,
	})
	coord.pushInstruction(cronsun.Instruction{
		ID: 12, Kind: cronsun.InstructionCsctl,
		Payload: `{"Cmd":1}`,
	})
	n.pollInstructions()

	require.Len(t, store.nodes, 1)
	assert.Equal(t, n.ID, store.lastNode().ID)
	assert.Equal(t, []string{n.IP}, store.deleted)

	// 已消费的游标不会重复处理
	n.pollInstructions()
	assert.Len(t, store.nodes, 1)
	assert.Equal(t, []string{n.IP}, store.deleted)
}

func TestNodePollInstructionsCsctlIncludeExclude(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord

	coord.latestID = 1
	n.pollInstructions()
	coord.pushInstruction(cronsun.Instruction{
		ID: 2, Kind: cronsun.InstructionCsctl,
		Payload: `{"Cmd":2,"Include":["other"]}`,
	})
	coord.pushInstruction(cronsun.Instruction{
		ID: 3, Kind: cronsun.InstructionCsctl,
		Payload: `{"Cmd":1,"Exclude":["node1"]}`,
	})
	coord.pushInstruction(cronsun.Instruction{
		ID: 4, Kind: cronsun.InstructionCsctl,
		Payload: `{"Cmd":2,"Exclude":["other"]}`,
	})
	n.pollInstructions()

	require.Len(t, store.nodes, 1)
	assert.Equal(t, n.ID, store.lastNode().ID)
	assert.Empty(t, store.deleted)
}

func TestNodePollInstructionsOnce(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord

	rule := mustTestRule(t, "r1", "0 0 0 1 1 *", nil, []string{"node1"}, nil)
	job := newTestJob("job1", "g1", rule)
	target := filepath.Join(t.TempDir(), "once-ran")
	job.Command = "sh -c 'touch " + target + "'"
	require.NoError(t, job.Valid())
	n.jobs["g1/job1"] = job

	n.pollInstructions()

	// 目标节点不匹配时不执行
	coord.pushInstruction(cronsun.Instruction{
		ID: 1, Kind: cronsun.InstructionOnce, Payload: `{"group":"g1","jobId":"job1","nodeId":"other"}`,
	})
	n.pollInstructions()
	_, err := os.Stat(target)
	assert.True(t, os.IsNotExist(err))

	// 空 NodeID 表示所有运行该任务的节点都执行
	coord.pushInstruction(cronsun.Instruction{
		ID: 2, Kind: cronsun.InstructionOnce, Payload: `{"group":"g1","jobId":"job1","nodeId":""}`,
	})
	n.pollInstructions()
	require.Eventually(t, func() bool {
		_, err := os.Stat(target)
		return err == nil
	}, 3*time.Second, 20*time.Millisecond)
}

func TestNodePollKilledProcs(t *testing.T) {
	coord := newNodeTestCoordinator()
	n := newTestNode()
	n.coord = coord

	killed := &cronsun.Process{ID: "not-a-pid", JobID: "j1", Group: "g1", NodeID: "node1"}
	killed.Killed = true
	coord.procs = []*cronsun.Process{killed}
	require.NotPanics(t, n.pollKilledProcs)
	assert.True(t, n.killedProcs["node1/g1/j1/not-a-pid"])

	coord.procs = nil
	n.pollKilledProcs()
	assert.Empty(t, n.killedProcs)
}

func TestNodeRegisterWritesPresence(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	cfg := &conf.Conf{
		UUIDFile: filepath.Join(t.TempDir(), "uuid"),
		PIDFile:  filepath.Join(t.TempDir(), "node.pid"),
		TTL:      10,
	}
	repo := &cronsun.Repository{Nodes: store}
	n, err := NewNodeWithServices(cfg, repo, coord)
	require.NoError(t, err)
	t.Cleanup(n.removePIDFile)

	before := time.Now()
	require.NoError(t, n.Register())

	stored, err := store.Get(context.Background(), n.ID)
	require.NoError(t, err)
	assert.Equal(t, n.PID, stored.PID)
	assert.True(t, stored.ExpireAt.After(before.Add(11*time.Second)))
	assert.True(t, stored.ExpireAt.Before(before.Add(14*time.Second)))

	data, err := os.ReadFile(n.PIDFile)
	require.NoError(t, err)
	assert.Equal(t, n.PID, string(data))

	// 已存在未过期且本机进程存活时再次注册应失败
	require.NoError(t, store.Upsert(context.Background(), &cronsun.Node{
		ID: n.ID, PID: strconv.Itoa(os.Getpid()), Alived: true, ExpireAt: time.Now().Add(time.Minute),
	}))
	err = n.Register()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exist")

	// 过期记录不再阻止注册
	require.NoError(t, store.Upsert(context.Background(), &cronsun.Node{
		ID: n.ID, PID: strconv.Itoa(os.Getpid()), Alived: true, ExpireAt: time.Now().Add(-time.Minute),
	}))
	require.NoError(t, n.Register())
}

func TestNodeStopUsesServices(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord

	n.Stop(nil)

	last := store.lastNode()
	require.NotNil(t, last)
	assert.False(t, last.Alived)
	assert.True(t, last.ExpireAt.IsZero())
}

func TestNodeRunInitialSyncAndLoops(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	jobs := &memJobStore{}
	groups := &memGroupStore{}
	rule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
	job := newTestJob("job1", "g1", rule)
	job.Version = 1
	jobs.jobs = []*cronsun.Job{job}

	repo := &cronsun.Repository{Jobs: jobs, Groups: groups, Nodes: store}
	uuidFile := filepath.Join(t.TempDir(), "uuid")
	require.NoError(t, os.WriteFile(uuidFile, []byte("node1"), 0o600))
	cfg := &conf.Conf{
		UUIDFile: uuidFile,
		PIDFile:  filepath.Join(t.TempDir(), "node.pid"),
		TTL:      10,
	}
	n, err := NewNodeWithServices(cfg, repo, coord)
	require.NoError(t, err)
	require.NoError(t, n.Run())

	require.Contains(t, n.jobs, "g1/job1")
	require.Contains(t, n.cmds, "g1/job1/r1")
	last := store.lastNode()
	require.NotNil(t, last)
	assert.True(t, last.Alived)

	n.Stop(nil)
	last = store.lastNode()
	require.NotNil(t, last)
	assert.False(t, last.Alived)
}

func TestNodeStopWaitsForRunningJobs(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord
	n.done = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	n.ctx, n.cancel = ctx, cancel

	started := make(chan struct{})
	release := make(chan struct{})
	n.Schedule(cron.Every(time.Second), cron.FuncJob(func() {
		close(started)
		<-release
	}))
	n.Start()

	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("job did not start")
	}

	stopped := make(chan struct{})
	go func() {
		n.Stop(nil)
		close(stopped)
	}()

	select {
	case <-stopped:
		t.Fatal("Stop returned before running job finished")
	case <-time.After(150 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not return after running job finished")
	}
	last := store.lastNode()
	require.NotNil(t, last)
	assert.False(t, last.Alived)
}

func TestNodeKeepAliveTouchesAndRefreshesProcs(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord
	n.ttl = 3
	n.done = make(chan struct{})
	n.ctx = context.Background()
	require.NoError(t, n.set())

	finished := make(chan struct{})
	go func() {
		n.keepAlive()
		close(finished)
	}()

	require.Eventually(t, func() bool {
		return store.touchCount() >= 1 && coord.refreshCount() >= 1
	}, 2*time.Second, 50*time.Millisecond)

	close(n.done)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("keepAlive did not stop")
	}
}

func TestNodeKeepAliveUpdatesExpireAtBeforeSyncNode(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord
	n.ttl = 3
	n.done = make(chan struct{})
	n.ctx = context.Background()
	require.NoError(t, n.set())

	// 模拟长时间运行后内存中的 ExpireAt 已过期，而数据库由 keepAlive 续期。
	n.metaMu.Lock()
	n.ExpireAt = time.Now().UTC().Add(-time.Hour)
	n.metaMu.Unlock()

	finished := make(chan struct{})
	go func() {
		n.keepAlive()
		close(finished)
	}()

	require.Eventually(t, func() bool {
		n.metaMu.Lock()
		cur := n.ExpireAt
		n.metaMu.Unlock()
		return cur.After(time.Now().UTC())
	}, 2*time.Second, 20*time.Millisecond)

	// 收到 csctl sync 后 syncNode 不得把过期的内存 ExpireAt 写回数据库。
	n.syncNode()
	stored := store.lastNode()
	require.NotNil(t, stored)
	assert.True(t, stored.ExpireAt.After(time.Now().UTC()), "syncNode 写回了过期的 ExpireAt")

	close(n.done)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("keepAlive did not stop")
	}
}

func TestNodeStopWaitsForOnceJobsAndRejectsNewOnes(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord
	n.done = make(chan struct{})
	n.loopDone = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	n.ctx, n.cancel = ctx, cancel

	target := filepath.Join(t.TempDir(), "once-ran")
	rule := mustTestRule(t, "r1", "0 0 0 1 1 *", nil, []string{"node1"}, nil)
	job := newTestJob("job1", "g1", rule)
	job.Command = "sh -c 'sleep 0.2; touch " + target + "'"
	require.NoError(t, job.Valid())
	job.Init("node1", "host1", "10.0.0.1")
	n.jobs["g1/job1"] = job

	n.handleOnce(cronsun.OnceEvent{Group: "g1", JobID: "job1"})
	time.Sleep(30 * time.Millisecond)

	start := time.Now()
	stopped := make(chan struct{})
	go func() {
		n.Stop(nil)
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not return")
	}
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, elapsed, 150*time.Millisecond, "Stop 应等待手动执行任务结束")
	_, err := os.Stat(target)
	assert.NoError(t, err, "once 任务在 Stop 返回前应已执行完成")

	// 停止后不应再启动新的手动任务
	target2 := filepath.Join(t.TempDir(), "once-after-stop")
	job2 := newTestJob("job1", "g1", rule)
	job2.Command = "sh -c 'touch " + target2 + "'"
	require.NoError(t, job2.Valid())
	job2.Init("node1", "host1", "10.0.0.1")
	n.jobs["g1/job1"] = job2
	n.handleOnce(cronsun.OnceEvent{Group: "g1", JobID: "job1"})
	time.Sleep(100 * time.Millisecond)
	_, err = os.Stat(target2)
	assert.True(t, os.IsNotExist(err), "停止过程中不应启动新的 once 任务")
}

type fakeEventWatcher struct {
	connectedOnce sync.Once
	connected     chan struct{}
	events        chan cronsun.Event
}

func newFakeEventWatcher() *fakeEventWatcher {
	return &fakeEventWatcher{
		connected: make(chan struct{}),
		events:    make(chan cronsun.Event, 8),
	}
}

func (f *fakeEventWatcher) WatchEvents(ctx context.Context, nodeID string, onConnect func(), onEvent func(cronsun.Event)) error {
	if onConnect != nil {
		onConnect()
	}
	f.connectedOnce.Do(func() { close(f.connected) })
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev := <-f.events:
			if onEvent != nil {
				onEvent(ev)
			}
		}
	}
}

func TestNodeHandleEventSignals(t *testing.T) {
	n := newTestNode()
	n.reconcileCh = make(chan struct{}, 1)
	n.instrCh = make(chan struct{}, 1)
	n.procCh = make(chan struct{}, 1)

	expectSignal := func(ch chan struct{}, name string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("expected %s signal", name)
		}
	}
	n.handleEvent(cronsun.Event{Type: cronsun.EventConfigChanged})
	expectSignal(n.reconcileCh, "reconcile")
	n.handleEvent(cronsun.Event{Type: cronsun.EventInstructions})
	expectSignal(n.instrCh, "instructions")
	n.handleEvent(cronsun.Event{Type: cronsun.EventProcKilled})
	expectSignal(n.procCh, "proc kill")
	// 未知事件不产生信号
	n.handleEvent(cronsun.Event{Type: "unknown"})
	select {
	case <-n.reconcileCh:
		t.Fatal("unexpected signal for unknown event")
	default:
	}
}

func TestNodeWatchEventsTriggersResyncAndEvents(t *testing.T) {
	n := newTestNode()
	n.reconcileCh = make(chan struct{}, 1)
	n.instrCh = make(chan struct{}, 1)
	n.procCh = make(chan struct{}, 1)
	n.loopDone = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	n.ctx, n.cancel = ctx, cancel
	fake := newFakeEventWatcher()
	n.repo = &cronsun.Repository{Events: fake}

	done := make(chan struct{})
	go func() {
		defer close(done)
		n.watchEvents()
	}()

	select {
	case <-fake.connected:
	case <-time.After(2 * time.Second):
		t.Fatal("watcher did not connect")
	}
	// 连接建立后应触发一次全量同步信号
	for _, ch := range []chan struct{}{n.reconcileCh, n.instrCh, n.procCh} {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatal("expected resync signal after connect")
		}
	}

	fake.events <- cronsun.Event{Type: cronsun.EventConfigChanged}
	select {
	case <-n.reconcileCh:
	case <-time.After(time.Second):
		t.Fatal("expected reconcile signal")
	}
	fake.events <- cronsun.Event{Type: cronsun.EventInstructions}
	select {
	case <-n.instrCh:
	case <-time.After(time.Second):
		t.Fatal("expected instructions signal")
	}
	fake.events <- cronsun.Event{Type: cronsun.EventProcKilled}
	select {
	case <-n.procCh:
	case <-time.After(time.Second):
		t.Fatal("expected proc signal")
	}

	close(n.loopDone)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("watchEvents did not stop after loopDone closed")
	}
}
