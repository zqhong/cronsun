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

type testLease struct {
	mu        sync.Mutex
	revoked   bool
	keepAlive int
}

func (l *testLease) KeepAlive(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.keepAlive++
	return nil
}

func (l *testLease) Revoke(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.revoked = true
	return nil
}

func (l *testLease) keepAliveCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.keepAlive
}

type nodeTestCoordinator struct {
	cronsun.Coordinator

	jobsCh   chan cronsun.JobEvent
	groupsCh chan cronsun.GroupEvent
	csctlCh  chan cronsun.CsctlEvent
	onceCh   chan cronsun.OnceEvent
	procsCh  chan cronsun.ProcEvent
	nodeCh   chan cronsun.NodeEvent

	mu              sync.Mutex
	leaseTTL        time.Duration
	lease           *testLease
	presence        map[string]string
	putPresence     int
	deletedPresence []string
}

func newNodeTestCoordinator() *nodeTestCoordinator {
	return &nodeTestCoordinator{
		presence: make(map[string]string),
	}
}

func (c *nodeTestCoordinator) WatchJobs(ctx context.Context) (<-chan cronsun.JobEvent, error) {
	return c.jobsCh, nil
}

func (c *nodeTestCoordinator) WatchGroups(ctx context.Context) (<-chan cronsun.GroupEvent, error) {
	return c.groupsCh, nil
}

func (c *nodeTestCoordinator) WatchCsctl(ctx context.Context) (<-chan cronsun.CsctlEvent, error) {
	return c.csctlCh, nil
}

func (c *nodeTestCoordinator) WatchOnce(ctx context.Context) (<-chan cronsun.OnceEvent, error) {
	return c.onceCh, nil
}

func (c *nodeTestCoordinator) WatchProcs(ctx context.Context, nodeID string) (<-chan cronsun.ProcEvent, error) {
	return c.procsCh, nil
}

func (c *nodeTestCoordinator) WatchNode(ctx context.Context) (<-chan cronsun.NodeEvent, error) {
	return c.nodeCh, nil
}

func (c *nodeTestCoordinator) GrantLease(ctx context.Context, ttl time.Duration) (cronsun.Lease, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leaseTTL = ttl
	c.lease = &testLease{}
	return c.lease, nil
}

func (c *nodeTestCoordinator) GetNodePresence(ctx context.Context, nodeID string) (string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pid, ok := c.presence[nodeID]
	return pid, ok, nil
}

func (c *nodeTestCoordinator) PutNodePresence(ctx context.Context, nodeID, pid string, lease cronsun.Lease) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.presence[nodeID] = pid
	c.putPresence++
	return nil
}

func (c *nodeTestCoordinator) DeleteNodePresence(ctx context.Context, nodeID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.presence, nodeID)
	c.deletedPresence = append(c.deletedPresence, nodeID)
	return nil
}

type testNodeStore struct {
	cronsun.NodeStore

	mu      sync.Mutex
	nodes   []*cronsun.Node
	deleted []string
}

func (s *testNodeStore) Upsert(ctx context.Context, node *cronsun.Node) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes = append(s.nodes, node)
	return nil
}

func (s *testNodeStore) Delete(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = append(s.deleted, id)
	return nil
}

func TestNodeWatchJobsEvents(t *testing.T) {
	coord := newNodeTestCoordinator()
	coord.jobsCh = make(chan cronsun.JobEvent, 8)
	n := newTestNode()
	n.coord = coord

	rule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
	job1 := newTestJob("job1", "g1", rule)
	job2 := newTestJob("job2", "g1", rule)

	coord.jobsCh <- cronsun.JobEvent{Type: cronsun.EventCreate, Job: job1}
	coord.jobsCh <- cronsun.JobEvent{Type: cronsun.EventCreate, Job: job2}

	updated := newTestJob("job2", "g1", rule)
	updated.Command = "echo updated"
	coord.jobsCh <- cronsun.JobEvent{Type: cronsun.EventModify, Job: updated}
	coord.jobsCh <- cronsun.JobEvent{Type: cronsun.EventDelete, ID: "job1"}
	close(coord.jobsCh)

	n.watchJobs()

	assert.NotContains(t, n.jobs, "job1")
	assert.NotContains(t, n.cmds, "job1r1")
	require.Contains(t, n.jobs, "job2")
	assert.Equal(t, "echo updated", n.jobs["job2"].Command)
	require.Contains(t, n.cmds, "job2r1")
	assert.Equal(t, "echo updated", n.cmds["job2r1"].Command)
}

func TestNodeWatchGroupsEvents(t *testing.T) {
	coord := newNodeTestCoordinator()
	coord.groupsCh = make(chan cronsun.GroupEvent, 8)
	n := newTestNode()
	n.coord = coord

	g1 := &cronsun.Group{ID: "g1", Name: "group1", NodeIDs: []string{"node1"}}
	g2 := &cronsun.Group{ID: "g2", Name: "group2", NodeIDs: []string{"node2"}}

	coord.groupsCh <- cronsun.GroupEvent{Type: cronsun.EventCreate, Group: g1}
	coord.groupsCh <- cronsun.GroupEvent{Type: cronsun.EventCreate, Group: g2}
	coord.groupsCh <- cronsun.GroupEvent{
		Type:  cronsun.EventModify,
		Group: &cronsun.Group{ID: "g2", Name: "group2", NodeIDs: []string{"node1", "node2"}},
	}
	coord.groupsCh <- cronsun.GroupEvent{Type: cronsun.EventDelete, ID: "g1"}
	close(coord.groupsCh)

	n.watchGroups()

	assert.NotContains(t, n.groups, "g1")
	require.Contains(t, n.groups, "g2")
	assert.Equal(t, []string{"node1", "node2"}, n.groups["g2"].NodeIDs)
}

func TestNodeWatchCsctlEvents(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	coord.csctlCh = make(chan cronsun.CsctlEvent, 2)
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord

	coord.csctlCh <- cronsun.CsctlEvent{Cmd: &cronsun.CsctlCmd{Cmd: cronsun.NodeCmdSync}}
	coord.csctlCh <- cronsun.CsctlEvent{Cmd: &cronsun.CsctlCmd{Cmd: cronsun.NodeCmdRmOld}}
	close(coord.csctlCh)

	n.watchCsctl()

	require.Len(t, store.nodes, 1)
	assert.Same(t, n.Node, store.nodes[0])
	assert.Equal(t, []string{n.IP}, store.deleted)
	assert.Equal(t, []string{n.IP}, coord.deletedPresence)
}

func TestNodeRegisterUsesCoordinatorLease(t *testing.T) {
	coord := newNodeTestCoordinator()
	cfg := &conf.Conf{
		UUIDFile: filepath.Join(t.TempDir(), "uuid"),
		PIDFile:  filepath.Join(t.TempDir(), "node.pid"),
		TTL:      10,
	}
	n, err := NewNodeWithServices(cfg, nil, coord)
	require.NoError(t, err)
	t.Cleanup(n.removePIDFile)

	require.NoError(t, n.Register())
	assert.Equal(t, 12*time.Second, coord.leaseTTL)
	assert.Equal(t, 1, coord.putPresence)
	assert.Equal(t, n.PID, coord.presence[n.ID])

	data, err := os.ReadFile(n.PIDFile)
	require.NoError(t, err)
	assert.Equal(t, n.PID, string(data))

	// 已存在存活进程时再次注册应失败
	coord.presence[n.ID] = strconv.Itoa(os.Getpid())
	err = n.Register()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exist")
}

func TestNodeStopUsesServices(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	coord.presence["node1"] = "123"
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord

	n.Stop(nil)

	require.Len(t, store.nodes, 1)
	assert.False(t, store.nodes[0].Alived)
	assert.Equal(t, []string{"node1"}, coord.deletedPresence)
}

func TestNodeWatchCsctlIncludeExclude(t *testing.T) {
	store := &testNodeStore{}
	coord := newNodeTestCoordinator()
	coord.csctlCh = make(chan cronsun.CsctlEvent, 4)
	n := newTestNode()
	n.repo = &cronsun.Repository{Nodes: store}
	n.coord = coord

	coord.csctlCh <- cronsun.CsctlEvent{Cmd: &cronsun.CsctlCmd{Cmd: cronsun.NodeCmdSync, Include: []string{"other"}}}
	coord.csctlCh <- cronsun.CsctlEvent{Cmd: &cronsun.CsctlCmd{Cmd: cronsun.NodeCmdRmOld, Exclude: []string{"node1"}}}
	coord.csctlCh <- cronsun.CsctlEvent{Cmd: &cronsun.CsctlCmd{Cmd: cronsun.NodeCmdSync, Exclude: []string{"other"}}}
	close(coord.csctlCh)

	n.watchCsctl()

	require.Len(t, store.nodes, 1)
	assert.Same(t, n.Node, store.nodes[0])
	assert.Empty(t, store.deleted)
	assert.Empty(t, coord.deletedPresence)
}

type orderTestCoordinator struct {
	*nodeTestCoordinator

	mu             sync.Mutex
	watchJobsFirst bool
	listBefore     bool
}

func (c *orderTestCoordinator) WatchJobs(ctx context.Context) (<-chan cronsun.JobEvent, error) {
	c.mu.Lock()
	c.watchJobsFirst = true
	c.mu.Unlock()
	return nil, nil
}

func (c *orderTestCoordinator) markListed() {
	c.mu.Lock()
	if !c.watchJobsFirst {
		c.listBefore = true
	}
	c.mu.Unlock()
}

type orderJobStore struct {
	cronsun.JobStore
	coord *orderTestCoordinator
}

func (s *orderJobStore) List(ctx context.Context, group string) ([]*cronsun.Job, error) {
	s.coord.markListed()
	return nil, nil
}

type orderGroupStore struct {
	cronsun.GroupStore
	coord *orderTestCoordinator
}

func (s *orderGroupStore) List(ctx context.Context) ([]*cronsun.Group, error) {
	s.coord.markListed()
	return nil, nil
}

func TestNodeRunOpensWatchersBeforeLoadingJobs(t *testing.T) {
	coord := &orderTestCoordinator{nodeTestCoordinator: newNodeTestCoordinator()}
	repo := &cronsun.Repository{
		Jobs:   &orderJobStore{coord: coord},
		Groups: &orderGroupStore{coord: coord},
		Nodes:  &testNodeStore{},
	}
	cfg := &conf.Conf{
		UUIDFile: filepath.Join(t.TempDir(), "uuid"),
		PIDFile:  filepath.Join(t.TempDir(), "node.pid"),
		TTL:      10,
	}
	n, err := NewNodeWithServices(cfg, repo, coord)
	require.NoError(t, err)
	require.NoError(t, n.Run())
	n.Stop(nil)

	coord.mu.Lock()
	defer coord.mu.Unlock()
	assert.True(t, coord.watchJobsFirst)
	assert.False(t, coord.listBefore)
}

func TestNodeWatcherConcurrentAccess(t *testing.T) {
	n := newTestNode()
	n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
	jobsCh := make(chan cronsun.JobEvent, 128)
	groupsCh := make(chan cronsun.GroupEvent, 128)

	for i := range 20 {
		id := "job" + strconv.Itoa(i)
		rule := mustTestRule(t, "r1", "0 0 0 1 1 *", []string{"g1"}, nil, nil)
		job := newTestJob(id, "jobgroup", rule)
		jobsCh <- cronsun.JobEvent{Type: cronsun.EventCreate, Job: job}
		updated := newTestJob(id, "jobgroup", rule)
		updated.Name = "updated"
		jobsCh <- cronsun.JobEvent{Type: cronsun.EventModify, Job: updated}
		groupsCh <- cronsun.GroupEvent{Type: cronsun.EventModify, Group: &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}}
		if i%3 == 0 {
			jobsCh <- cronsun.JobEvent{Type: cronsun.EventDelete, ID: id}
		}
	}
	close(jobsCh)
	close(groupsCh)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		n.consumeJobs(jobsCh)
	}()
	go func() {
		defer wg.Done()
		n.consumeGroups(groupsCh)
	}()
	wg.Wait()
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
	assert.Equal(t, []string{"node1"}, coord.deletedPresence)
	require.Len(t, store.nodes, 1)
	assert.False(t, store.nodes[0].Alived)
}

func TestNodeKeepAliveIntervalAllowsMissedBeat(t *testing.T) {
	coord := newNodeTestCoordinator()
	n := newTestNode()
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
		coord.mu.Lock()
		lease := coord.lease
		coord.mu.Unlock()
		return lease != nil && lease.keepAliveCount() >= 1
	}, 2*time.Second, 50*time.Millisecond)

	close(n.done)
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("keepAlive did not stop")
	}
}
