package node

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
)

type memJobStore struct {
	cronsun.JobStore

	mu        sync.Mutex
	jobs      []*cronsun.Job
	listErr   error
	getCalls  int
	listCalls int
}

func (s *memJobStore) List(ctx context.Context, group string) ([]*cronsun.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++
	if s.listErr != nil {
		return nil, s.listErr
	}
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
	s.getCalls++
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

type memRevisionStore struct {
	mu   sync.Mutex
	revs []int64
	err  error
}

func (s *memRevisionStore) Revision(ctx context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return 0, s.err
	}
	if len(s.revs) == 0 {
		return 0, cronsun.ErrNotFound
	}
	rev := s.revs[0]
	if len(s.revs) > 1 {
		s.revs = s.revs[1:]
	}
	return rev, nil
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
	require.Contains(t, n.jobs, "jobgroup/job1")
	require.Contains(t, n.cmds, "jobgroup/job1/r1")
	assert.Equal(t, 1, len(n.Entries()))

	// 漏掉 modify 事件：版本变化应更新内存配置。
	updated := newTestJob("job1", "jobgroup", rule)
	updated.Version = 2
	updated.Name = "updated"
	updated.Command = "echo updated"
	jobs.jobs = []*cronsun.Job{updated}

	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "jobgroup/job1")
	assert.Equal(t, "updated", n.jobs["jobgroup/job1"].Name)
	assert.Equal(t, "echo updated", n.jobs["jobgroup/job1"].Command)
	require.Contains(t, n.cmds, "jobgroup/job1/r1")
	assert.Equal(t, "echo updated", n.cmds["jobgroup/job1/r1"].Command)

	// 未变化的版本重复对账不应重建任务。
	require.NoError(t, n.reconcile())
	assert.Equal(t, 1, len(n.Entries()))

	// 漏掉 delete 事件：任务与命令都应被移除，链接同步清理。
	jobs.jobs = nil
	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "jobgroup/job1")
	assert.NotContains(t, n.cmds, "jobgroup/job1/r1")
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
	assert.NotContains(t, n.jobs, "jobgroup/job1")
	assert.Empty(t, n.cmds)

	// 漏掉分组变更事件：节点加入分组后应开始调度任务。
	groups.groups = []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1", "node2"}, Version: 2},
	}
	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "jobgroup/job1")
	require.Contains(t, n.cmds, "jobgroup/job1/r1")

	// 节点被移出分组后应停止调度。
	groups.groups = []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node2"}, Version: 3},
	}
	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "jobgroup/job1")
	assert.NotContains(t, n.cmds, "jobgroup/job1/r1")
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

func TestNodeReconcileKeepsStateWhenDBListsFail(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1"}, Version: 1},
	}}
	jobs := &memJobStore{}
	n := newReconcileNode(jobs, groups)

	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	jobs.jobs = []*cronsun.Job{job}
	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "jobgroup/job1")
	require.Contains(t, n.cmds, "jobgroup/job1/r1")
	require.Len(t, n.Entries(), 1)

	jobs.mu.Lock()
	jobs.listErr = errors.New("db unavailable")
	jobs.mu.Unlock()
	err := n.reconcile()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "db unavailable")

	// 对账读取失败时不得清理已调度任务与命令
	require.Contains(t, n.jobs, "jobgroup/job1")
	require.Contains(t, n.cmds, "jobgroup/job1/r1")
	assert.Len(t, n.Entries(), 1)
}

func TestNodeReconcileUpdatesJobAcrossGroups(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1"}, Version: 1},
		{ID: "g2", Name: "g2", NodeIDs: []string{"node1"}, Version: 1},
	}}
	jobs := &memJobStore{}
	n := newReconcileNode(jobs, groups)

	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "g1", rule)
	job.Version = 1
	job.Command = "echo g1"
	jobs.jobs = []*cronsun.Job{job}
	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "g1/job1")
	require.Contains(t, n.cmds, "g1/job1/r1")

	// 任务跨分组迁移（同 ID）：旧分组运行态必须移除，新分组配置生效
	moved := newTestJob("job1", "g2", mustTestRule(t, "r1", "0 * * * * *", []string{"g2"}, nil, nil))
	moved.Version = 2
	moved.Command = "echo g2"
	jobs.jobs = []*cronsun.Job{moved}
	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "g1/job1")
	assert.NotContains(t, n.cmds, "g1/job1/r1")
	require.Contains(t, n.jobs, "g2/job1")
	require.Contains(t, n.cmds, "g2/job1/r1")
	assert.Equal(t, "echo g2", n.cmds["g2/job1/r1"].Command)
	assert.Len(t, n.Entries(), 1)
}

func TestNodeReconcileDetectsRecreatedJobWithSameVersion(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1"}, Version: 1},
	}}
	jobs := &memJobStore{}
	n := newReconcileNode(jobs, groups)

	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	job.Command = "echo old"
	job.Name = "old"
	jobs.jobs = []*cronsun.Job{job}
	require.NoError(t, n.reconcile())
	require.Equal(t, "echo old", n.cmds["jobgroup/job1/r1"].Command)

	// 删除后以相同 ID 重建，版本号同为 1，但内容已变化，对账仍必须感知
	recreated := newTestJob("job1", "jobgroup", rule)
	recreated.Version = 1
	recreated.Command = "echo new"
	recreated.Name = "recreated"
	jobs.jobs = []*cronsun.Job{recreated}
	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "jobgroup/job1")
	assert.Equal(t, "echo new", n.jobs["jobgroup/job1"].Command)
	require.Contains(t, n.cmds, "jobgroup/job1/r1")
	assert.Equal(t, "echo new", n.cmds["jobgroup/job1/r1"].Command)
	assert.Len(t, n.Entries(), 1)
}

func TestNodeReconcileSupportsSameJobIDInDifferentGroups(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1"}, Version: 1},
		{ID: "g2", Name: "g2", NodeIDs: []string{"node1"}, Version: 1},
	}}
	jobs := &memJobStore{}
	n := newReconcileNode(jobs, groups)

	j1 := newTestJob("dup", "g1", mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil))
	j1.Version = 1
	j1.Command = "echo one"
	j2 := newTestJob("dup", "g2", mustTestRule(t, "r1", "0 * * * * *", nil, []string{"node1"}, nil))
	j2.Version = 1
	j2.Command = "echo two"
	jobs.jobs = []*cronsun.Job{j1, j2}
	require.NoError(t, n.reconcile())

	require.Contains(t, n.jobs, "g1/dup")
	require.Contains(t, n.jobs, "g2/dup")
	assert.Equal(t, "echo one", n.jobs["g1/dup"].Command)
	assert.Equal(t, "echo two", n.jobs["g2/dup"].Command)
	require.Contains(t, n.cmds, "g1/dup/r1")
	require.Contains(t, n.cmds, "g2/dup/r1")
	assert.Equal(t, "echo one", n.cmds["g1/dup/r1"].Command)
	assert.Equal(t, "echo two", n.cmds["g2/dup/r1"].Command)

	// 删除其中一个分组任务不应影响另一个分组同 ID 任务
	jobs.jobs = []*cronsun.Job{j2}
	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "g1/dup")
	assert.NotContains(t, n.cmds, "g1/dup/r1")
	require.Contains(t, n.jobs, "g2/dup")
	require.Contains(t, n.cmds, "g2/dup/r1")
	assert.Len(t, n.Entries(), 1)
}

func TestNodeReconcileNewGroupWithoutNodeSkipsJobLookup(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g2", Name: "g2", NodeIDs: []string{"node2"}, Version: 1},
	}}
	jobs := &memJobStore{}
	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g2"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	jobs.jobs = []*cronsun.Job{job}
	n := newReconcileNode(jobs, groups)
	// 构造历史链接：job 尚未加载到运行态但 link 中记录了该 job 引用了 g2。
	n.add("g2", "job1", "r1", "jobgroup")

	require.NoError(t, n.reconcile())
	assert.Contains(t, n.groups, "g2")
	assert.NotContains(t, n.jobs, "jobgroup/job1")
	assert.Zero(t, jobs.getCalls, "新分组不包含本节点时不应查询任务")
	assert.Empty(t, n.cmds)
}

func TestNodeReconcileGroupMembershipChangeUsesSnapshot(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node2"}, Version: 1},
	}}
	jobs := &memJobStore{}
	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	jobs.jobs = []*cronsun.Job{job}
	n := newReconcileNode(jobs, groups)

	require.NoError(t, n.reconcile())
	require.Contains(t, n.link, "g1")
	assert.NotContains(t, n.jobs, "jobgroup/job1")

	// 节点加入分组：应直接使用本轮对账快照中的任务配置，不能持锁再查数据库。
	groups.mu.Lock()
	groups.groups = []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1", "node2"}, Version: 2},
	}
	groups.mu.Unlock()

	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "jobgroup/job1")
	require.Contains(t, n.cmds, "jobgroup/job1/r1")
	jobs.mu.Lock()
	getCalls := jobs.getCalls
	jobs.mu.Unlock()
	assert.Zero(t, getCalls, "reconcile 不应在持锁期间调用 Jobs.Get")
}

type pointerJobStore struct {
	cronsun.JobStore
	job      *cronsun.Job
	getCalls int
}

func (s *pointerJobStore) List(ctx context.Context, group string) ([]*cronsun.Job, error) {
	return []*cronsun.Job{s.job}, nil
}

func (s *pointerJobStore) Get(ctx context.Context, group, id string) (*cronsun.Job, error) {
	s.getCalls++
	return s.job, nil
}

func TestNodeReconcileDoesNotInitNonLocalJobs(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node2"}, Version: 1},
	}}
	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	sentinel := int64(42)
	job.Count = &sentinel
	store := &pointerJobStore{job: job}

	n := newTestNode()
	n.coord = newNodeTestCoordinator()
	n.repo = &cronsun.Repository{Jobs: store, Groups: groups, Nodes: &testNodeStore{}}

	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "jobgroup/job1")
	assert.Same(t, &sentinel, job.Count, "非本节点任务不应重新初始化运行态")
	assert.Zero(t, store.getCalls)
}

func TestNodeReconcileSkipsSnapshotWhenRevisionUnchanged(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1"}, Version: 1},
	}}
	jobs := &memJobStore{}
	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	jobs.jobs = []*cronsun.Job{job}
	rev := &memRevisionStore{revs: []int64{5}}

	n := newReconcileNode(jobs, groups)
	n.repo.Revision = rev

	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "jobgroup/job1")
	jobs.mu.Lock()
	calls := jobs.listCalls
	jobs.mu.Unlock()
	require.Equal(t, 1, calls)

	// 版本号未变化时跳过快照拉取
	require.NoError(t, n.reconcile())
	jobs.mu.Lock()
	calls = jobs.listCalls
	jobs.mu.Unlock()
	assert.Equal(t, 1, calls, "revision 未变化时不应全量拉取任务")

	// 版本号变化后重新拉取并应用变更
	rev.mu.Lock()
	rev.revs = []int64{6}
	rev.mu.Unlock()
	job2 := newTestJob("job2", "jobgroup", rule)
	job2.Version = 1
	jobs.mu.Lock()
	jobs.jobs = []*cronsun.Job{job, job2}
	jobs.mu.Unlock()

	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "jobgroup/job2")
	jobs.mu.Lock()
	calls = jobs.listCalls
	jobs.mu.Unlock()
	assert.Equal(t, 2, calls)
}

func TestNodeReconcileFallsBackWhenRevisionUnknown(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1"}, Version: 1},
	}}
	jobs := &memJobStore{}
	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	jobs.jobs = []*cronsun.Job{job}

	n := newReconcileNode(jobs, groups)
	// 版本行未初始化（ErrNotFound）时退化为每次全量拉取
	n.repo.Revision = &memRevisionStore{err: cronsun.ErrNotFound}

	require.NoError(t, n.reconcile())
	require.NoError(t, n.reconcile())
	jobs.mu.Lock()
	calls := jobs.listCalls
	jobs.mu.Unlock()
	assert.Equal(t, 2, calls)
}

func TestNodeReconcileRetriesWhenRevisionChangesMidSnapshot(t *testing.T) {
	groups := &memGroupStore{groups: []*cronsun.Group{
		{ID: "g1", Name: "g1", NodeIDs: []string{"node1"}, Version: 1},
	}}
	jobs := &memJobStore{}
	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	jobs.jobs = []*cronsun.Job{job}
	// 快照读取前后 revision 不一致，不能记录为已知版本
	rev := &memRevisionStore{revs: []int64{10, 11}}
	n := newReconcileNode(jobs, groups)
	n.repo.Revision = rev

	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "jobgroup/job1")
	assert.False(t, n.configRevKnown, "revision 在快照期间变化时不应标记为已知")

	// 下一轮 revision 稳定后记录版本，再下一轮可跳过
	rev.mu.Lock()
	rev.revs = []int64{11}
	rev.mu.Unlock()
	require.NoError(t, n.reconcile())
	assert.True(t, n.configRevKnown)
	assert.Equal(t, int64(11), n.configRev)
	require.NoError(t, n.reconcile())
	jobs.mu.Lock()
	calls := jobs.listCalls
	jobs.mu.Unlock()
	assert.Equal(t, 2, calls)
}

type fakeSnapshotFetcher struct {
	mu        sync.Mutex
	snap      *cronsun.NodeSnapshot
	calls     int
	lastKnown bool
	lastRev   int64
}

func (f *fakeSnapshotFetcher) FetchSnapshot(ctx context.Context, nodeID string, revision int64, revisionKnown bool) (*cronsun.NodeSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastKnown = revisionKnown
	f.lastRev = revision
	if f.snap == nil {
		return &cronsun.NodeSnapshot{NotModified: true}, nil
	}
	cp := *f.snap
	if revisionKnown && cp.Revision > 0 && cp.Revision == revision {
		return &cronsun.NodeSnapshot{Revision: cp.Revision, NotModified: true}, nil
	}
	return &cp, nil
}

func TestNodeReconcileUsesFilteredSnapshot(t *testing.T) {
	groups := &memGroupStore{}
	jobs := &memJobStore{}
	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	job.Version = 1
	groups.groups = []*cronsun.Group{{ID: "g1", Name: "g1", NodeIDs: []string{"node2"}, Version: 1}}

	groups.mu.Lock()
	snapshotGroups := make([]*cronsun.Group, len(groups.groups))
	for i, g := range groups.groups {
		cp := *g
		snapshotGroups[i] = &cp
	}
	groups.mu.Unlock()

	fetcher := &fakeSnapshotFetcher{snap: &cronsun.NodeSnapshot{Revision: 1, Groups: snapshotGroups, Jobs: nil}}
	n := newReconcileNode(jobs, groups)
	n.repo.Snapshot = fetcher

	// 服务端按节点裁剪后不下发不可运行任务
	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "jobgroup/job1")
	assert.True(t, n.configRevKnown)
	assert.Equal(t, int64(1), n.configRev)

	// 版本未变化时走 not_modified 短路
	require.NoError(t, n.reconcile())
	assert.Equal(t, 2, fetcher.calls)
	fetcher.mu.Lock()
	assert.True(t, fetcher.lastKnown)
	assert.Equal(t, int64(1), fetcher.lastRev)
	fetcher.mu.Unlock()

	// 节点加入分组后任务变为可运行并出现在新快照中
	fetcher.mu.Lock()
	fetcher.snap = &cronsun.NodeSnapshot{
		Revision: 2,
		Groups:   []*cronsun.Group{{ID: "g1", Name: "g1", NodeIDs: []string{"node1", "node2"}, Version: 2}},
		Jobs:     []*cronsun.Job{job},
	}
	fetcher.mu.Unlock()
	require.NoError(t, n.reconcile())
	require.Contains(t, n.jobs, "jobgroup/job1")
	require.Contains(t, n.cmds, "jobgroup/job1/r1")
	assert.Equal(t, int64(2), n.configRev)

	// 节点被移出分组后任务从新快照中消失
	fetcher.mu.Lock()
	fetcher.snap = &cronsun.NodeSnapshot{
		Revision: 3,
		Groups:   []*cronsun.Group{{ID: "g1", Name: "g1", NodeIDs: []string{"node2"}, Version: 3}},
		Jobs:     nil,
	}
	fetcher.mu.Unlock()
	require.NoError(t, n.reconcile())
	assert.NotContains(t, n.jobs, "jobgroup/job1")
	assert.NotContains(t, n.cmds, "jobgroup/job1/r1")
	assert.Equal(t, int64(3), n.configRev)
}
