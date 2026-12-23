package node

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
)

type memJobStore struct {
	cronsun.JobStore

	mu   sync.Mutex
	jobs []*cronsun.Job
}

func (s *memJobStore) List(ctx context.Context, group string) ([]*cronsun.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*cronsun.Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		if group == "" || j.Group == group {
			cp := *j
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *memJobStore) Get(ctx context.Context, group, id string) (*cronsun.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.Group == group && j.ID == id {
			cp := *j
			return &cp, nil
		}
	}
	return nil, cronsun.ErrNotFound
}

type memGroupStore struct {
	cronsun.GroupStore

	mu     sync.Mutex
	groups []*cronsun.Group
}

func (s *memGroupStore) List(ctx context.Context) ([]*cronsun.Group, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*cronsun.Group, 0, len(s.groups))
	for _, g := range s.groups {
		cp := *g
		out = append(out, &cp)
	}
	return out, nil
}

func newReconcileNode(jobs *memJobStore, groups *memGroupStore) *Node {
	n := newTestNode()
	n.coord = newNodeTestCoordinator()
	n.repo = &cronsun.Repository{
		Jobs:   jobs,
		Groups: groups,
		Nodes:  &testNodeStore{},
	}
	return n
}

func TestNodeReconcileAppliesMissedChanges(t *testing.T) {
	groups := &memGroupStore{}
	jobs := &memJobStore{}
	n := newReconcileNode(jobs, groups)

	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	groups.groups = []*cronsun.Group{{ID: "g1", Name: "g1", NodeIDs: []string{"node1"}, Version: 1}}
	jobs.jobs = []*cronsun.Job{job}

	// 启动后漏掉了 create 事件，对账应补齐任务与命令。
	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "job1")
	require.Contains(t, n.cmds, "job1r1")
	assert.Equal(t, 1, len(n.Entries()))

	// 漏掉 modify 事件：版本变化应更新内存配置。
	updated := newTestJob("job1", "jobgroup", rule)
	updated.Version = 2
	updated.Name = "updated"
	updated.Command = "echo updated"
	jobs.jobs = []*cronsun.Job{updated}

	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "job1")
	assert.Equal(t, "updated", n.jobs["job1"].Name)
	assert.Equal(t, "echo updated", n.jobs["job1"].Command)
	require.Contains(t, n.cmds, "job1r1")
	assert.Equal(t, "echo updated", n.cmds["job1r1"].Command)

	// 未变化的版本重复对账不应重建任务。
	require.NoError(t, n.reconcile())
	assert.Equal(t, 1, len(n.Entries()))

	// 漏掉 delete 事件：任务与命令都应被移除，链接同步清理。
	jobs.jobs = nil
	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "job1")
	assert.NotContains(t, n.cmds, "job1r1")
	assert.NotContains(t, n.link, "g1")
	assert.Empty(t, n.Entries())
}

func TestNodeReconcileGroupMembership(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node2"}, Version: 1},
	}}
	jobs := &memJobStore{}
	n := newReconcileNode(jobs, groups)

	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	jobs.jobs = []*cronsun.Job{job}

	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "job1")
	assert.Empty(t, n.cmds)

	// 漏掉分组变更事件：节点加入分组后应开始调度任务。
	groups.groups = []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1", "node2"}, Version: 2},
	}
	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "job1")
	require.Contains(t, n.cmds, "job1r1")

	// 节点被移出分组后应停止调度。
	groups.groups = []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node2"}, Version: 3},
	}
	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "job1")
	assert.NotContains(t, n.cmds, "job1r1")
}

func TestNodeReconcileRemovesStaleLink(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node2"}, Version: 1},
	}}
	jobs := &memJobStore{}
	n := newReconcileNode(jobs, groups)

	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	jobs.jobs = []*cronsun.Job{job}
	require.NoError(t, n.reconcile())
	require.Contains(t, n.link, "g1")

	// 任务规则不再引用该分组，对账应清理旧链接。
	updated := newTestJob("job1", "jobgroup", mustTestRule(t, "r1", "* * * * * *", nil, []string{"node2"}, nil))
	updated.Version = 2
	jobs.jobs = []*cronsun.Job{updated}
	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.link, "g1")
}
