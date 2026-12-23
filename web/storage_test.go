package web

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

type webJobStore struct {
	cronsun.JobStore

	job       *cronsun.Job
	jobs      []*cronsun.Job
	updateVer int64
	updated   *cronsun.Job
	updateErr error
	putCalled bool
	putJob    *cronsun.Job
	listCalls int
	getCalls  int
	deleted   []string
	moveCalls int
	moveOld   string
	moveVer   int64
}

func (s *webJobStore) Get(ctx context.Context, group, id string) (*cronsun.Job, error) {
	s.getCalls++
	if s.job == nil {
		return nil, cronsun.ErrNotFound
	}
	return s.job, nil
}

func (s *webJobStore) List(ctx context.Context, group string) ([]*cronsun.Job, error) {
	s.listCalls++
	return s.jobs, nil
}

func (s *webJobStore) Put(ctx context.Context, job *cronsun.Job) error {
	s.putCalled = true
	s.putJob = job
	return nil
}

func (s *webJobStore) Update(ctx context.Context, job *cronsun.Job, version int64) error {
	s.updateVer = version
	s.updated = job
	return s.updateErr
}

func (s *webJobStore) Delete(ctx context.Context, group, id string) error {
	s.deleted = append(s.deleted, group+"/"+id)
	return nil
}

func (s *webJobStore) Move(ctx context.Context, job *cronsun.Job, oldGroup string, version int64) error {
	s.moveCalls++
	s.moveOld = oldGroup
	s.moveVer = version
	s.updated = job
	return nil
}

type webGroupStore struct {
	cronsun.GroupStore

	groups       []*cronsun.Group
	putCalled    bool
	updateVer    int64
	updated      *cronsun.Group
	updateErr    error
	deletedGroup []string
}

func (s *webGroupStore) List(ctx context.Context) ([]*cronsun.Group, error) {
	return s.groups, nil
}

func (s *webGroupStore) Put(ctx context.Context, group *cronsun.Group) error {
	s.putCalled = true
	return nil
}

func (s *webGroupStore) Update(ctx context.Context, group *cronsun.Group, version int64) error {
	s.updateVer = version
	s.updated = group
	return s.updateErr
}

func (s *webGroupStore) Delete(ctx context.Context, id string) error {
	s.deletedGroup = append(s.deletedGroup, id)
	return nil
}

func installWebRepository(t *testing.T, repo *cronsun.Repository) {
	t.Helper()
	old := cronsun.DefaultRepository()
	cronsun.SetRepository(repo)
	t.Cleanup(func() { cronsun.SetRepository(old) })
}

func TestUpdateJobStatusUsesOptimisticLock(t *testing.T) {
	store := &webJobStore{
		job: &cronsun.Job{ID: "j1", Group: "g1", Pause: false, Version: 5},
	}
	installWebRepository(t, &cronsun.Repository{Jobs: store})

	job, err := (&Job{}).updateJobStatus("g1", "j1", true)
	require.NoError(t, err)
	require.NotNil(t, job)
	assert.True(t, job.Pause)
	assert.Equal(t, int64(5), store.updateVer)
	assert.Same(t, store.job, store.updated)

	// 状态未变化时不触发更新
	store.updateVer = 0
	job, err = (&Job{}).updateJobStatus("g1", "j1", true)
	require.NoError(t, err)
	assert.True(t, job.Pause)
	assert.Equal(t, int64(0), store.updateVer)

	// 版本冲突返回错误
	store.job.Pause = false
	store.updateErr = cronsun.ErrValueMayChanged
	_, err = (&Job{}).updateJobStatus("g1", "j1", true)
	assert.ErrorIs(t, err, cronsun.ErrValueMayChanged)
}

func TestUpdateGroupUsesOptimisticLock(t *testing.T) {
	store := &webGroupStore{}
	installWebRepository(t, &cronsun.Repository{Groups: store})

	body := `{"id":"g1","name":"group","nids":["n1"],"version":3}`
	req := httptest.NewRequest(http.MethodPut, "/v1/node/group", strings.NewReader(body))
	rec := httptest.NewRecorder()
	ctx := newContext(rec, req)
	handler := &Node{}
	handler.UpdateGroup(ctx)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, int64(3), store.updateVer)
	require.NotNil(t, store.updated)
	assert.Equal(t, "g1", store.updated.ID)
	assert.Equal(t, []string{"n1"}, store.updated.NodeIDs)
	assert.False(t, store.putCalled)

	// 未携带版本号时走无条件 Put
	body = `{"id":"g1","name":"group","nids":["n1"]}`
	req = httptest.NewRequest(http.MethodPut, "/v1/node/group", strings.NewReader(body))
	rec = httptest.NewRecorder()
	handler.UpdateGroup(newContext(rec, req))
	require.Equal(t, http.StatusOK, rec.Code)
	assert.True(t, store.putCalled)

	// 版本冲突返回 409
	store.updateErr = cronsun.ErrValueMayChanged
	body = `{"id":"g1","name":"group","nids":["n1"],"version":3}`
	req = httptest.NewRequest(http.MethodPut, "/v1/node/group", strings.NewReader(body))
	rec = httptest.NewRecorder()
	handler.UpdateGroup(newContext(rec, req))
	assert.Equal(t, http.StatusConflict, rec.Code)
}

func TestDeleteGroupUpdatesJobsWithVersion(t *testing.T) {
	job := &cronsun.Job{
		ID:      "j1",
		Group:   "g1",
		Version: 11,
		Rules: []*cronsun.JobRule{
			{ID: "r1", Timer: "* * * * * *", GroupIDs: []string{"g1", "g2"}},
		},
	}
	jobStore := &webJobStore{jobs: []*cronsun.Job{job}}
	groupStore := &webGroupStore{}
	installWebRepository(t, &cronsun.Repository{Jobs: jobStore, Groups: groupStore})

	req := httptest.NewRequest(http.MethodDelete, "/v1/node/group/g1", nil)
	req = mux.SetURLVars(req, map[string]string{"id": "g1"})
	rec := httptest.NewRecorder()
	(&Node{}).DeleteGroup(newContext(rec, req))

	require.Equal(t, http.StatusNoContent, rec.Code)
	assert.Equal(t, []string{"g1"}, groupStore.deletedGroup)
	require.Len(t, jobStore.updated.Rules, 1)
	assert.Equal(t, []string{"g2"}, jobStore.updated.Rules[0].GroupIDs)
	assert.Equal(t, int64(11), jobStore.updateVer)
}

func TestProcsFetchOptionsMatch(t *testing.T) {
	proc := &cronsun.Process{
		ID:     "1",
		Group:  "g1",
		JobID:  "j1",
		NodeID: "n1",
	}

	assert.True(t, (&ProcFetchOptions{}).Match(proc))
	assert.True(t, (&ProcFetchOptions{Groups: []string{"g1"}}).Match(proc))
	assert.False(t, (&ProcFetchOptions{Groups: []string{"g2"}}).Match(proc))
	assert.True(t, (&ProcFetchOptions{JobIDs: []string{"j1"}}).Match(proc))
	assert.False(t, (&ProcFetchOptions{JobIDs: []string{"j2"}}).Match(proc))
	assert.True(t, (&ProcFetchOptions{NodeIDs: []string{"n1"}}).Match(proc))
	assert.False(t, (&ProcFetchOptions{NodeIDs: []string{"n2"}}).Match(proc))
}

func TestUpdateJobUsesVersion(t *testing.T) {
	oldSecurity := conf.Get().Security
	conf.Get().Security = &conf.Security{Open: false}
	t.Cleanup(func() { conf.Get().Security = oldSecurity })

	store := &webJobStore{}
	installWebRepository(t, &cronsun.Repository{Jobs: store})

	payload := map[string]any{
		"id":       "j1",
		"oldGroup": "default",
		"name":     "job",
		"group":    "default",
		"cmd":      "echo hi",
		"version":  5,
		"rules":    []map[string]any{{"id": "r1", "timer": "* * * * * *"}},
	}
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPut, "/v1/job", strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	(&Job{}).UpdateJob(newContext(rec, req))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, int64(5), store.updateVer)
	require.NotNil(t, store.updated)
	assert.Equal(t, "j1", store.updated.ID)
	assert.False(t, store.putCalled)

	// 未携带版本号时沿用历史无条件写入行为
	delete(payload, "version")
	body, err = json.Marshal(payload)
	require.NoError(t, err)
	req = httptest.NewRequest(http.MethodPut, "/v1/job", strings.NewReader(string(body)))
	rec = httptest.NewRecorder()
	(&Job{}).UpdateJob(newContext(rec, req))
	require.Equal(t, http.StatusOK, rec.Code)
	assert.True(t, store.putCalled)
}

func TestUpdateJobEmptyOldGroupDoesNotBypassOptimisticLock(t *testing.T) {
	oldSecurity := conf.Get().Security
	conf.Get().Security = &conf.Security{Open: false}
	t.Cleanup(func() { conf.Get().Security = oldSecurity })

	store := &webJobStore{}
	installWebRepository(t, &cronsun.Repository{Jobs: store})

	payload := map[string]any{
		"id":      "j1",
		"name":    "job",
		"group":   "default",
		"cmd":     "echo hi",
		"version": 5,
		"rules":   []map[string]any{{"id": "r1", "timer": "* * * * * *"}},
	}
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPut, "/v1/job", strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	(&Job{}).UpdateJob(newContext(rec, req))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, int64(5), store.updateVer)
	assert.False(t, store.putCalled)
	assert.Empty(t, store.deleted)
}

func TestUpdateJobMoveUsesAtomicMove(t *testing.T) {
	oldSecurity := conf.Get().Security
	conf.Get().Security = &conf.Security{Open: false}
	t.Cleanup(func() { conf.Get().Security = oldSecurity })

	store := &webJobStore{}
	installWebRepository(t, &cronsun.Repository{Jobs: store})

	payload := map[string]any{
		"id":       "j1",
		"oldGroup": "g1",
		"name":     "job",
		"group":    "g2",
		"cmd":      "echo hi",
		"version":  7,
		"rules":    []map[string]any{{"id": "r1", "timer": "* * * * * *"}},
	}
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPut, "/v1/job", strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	(&Job{}).UpdateJob(newContext(rec, req))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, 1, store.moveCalls)
	assert.Equal(t, "g1", store.moveOld)
	assert.Equal(t, int64(7), store.moveVer)
	assert.Empty(t, store.deleted)
	assert.False(t, store.putCalled)
}

func TestUpdateJobNormalizesAloneJobParallels(t *testing.T) {
	oldSecurity := conf.Get().Security
	conf.Get().Security = &conf.Security{Open: false}
	t.Cleanup(func() { conf.Get().Security = oldSecurity })

	store := &webJobStore{}
	installWebRepository(t, &cronsun.Repository{Jobs: store})

	payload := map[string]any{
		"id":        "j1",
		"name":      "job",
		"group":     "default",
		"cmd":       "echo hi",
		"kind":      cronsun.KindAlone,
		"parallels": 5,
		"version":   3,
		"rules":     []map[string]any{{"id": "r1", "timer": "* * * * * *"}},
	}
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPut, "/v1/job", strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	(&Job{}).UpdateJob(newContext(rec, req))

	require.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, store.updated)
	assert.Equal(t, int64(1), store.updated.Parallels, "单机任务的 Parallels 应被规范化为 1")
}

type webProcCoordinator struct {
	cronsun.Coordinator
	procs []*cronsun.Process
}

func (c *webProcCoordinator) ListProcs(ctx context.Context, nodeID string) ([]*cronsun.Process, error) {
	return c.procs, nil
}

type webKillCoordinator struct {
	cronsun.Coordinator
	markErr error
	marked  []*cronsun.Process
}

func (c *webKillCoordinator) GetProc(ctx context.Context, proc *cronsun.Process) (*cronsun.Process, error) {
	return &cronsun.Process{
		ID:         proc.ID,
		JobID:      proc.JobID,
		Group:      proc.Group,
		NodeID:     proc.NodeID,
		ProcessVal: proc.ProcessVal,
	}, nil
}

func (c *webKillCoordinator) MarkProcKilled(ctx context.Context, proc *cronsun.Process) error {
	c.marked = append(c.marked, proc)
	return c.markErr
}

func TestKillExecutingJobConcurrentDeleteReturnsNotFound(t *testing.T) {
	coord := &webKillCoordinator{markErr: cronsun.ErrNotFound}
	oldCoord := cronsun.DefaultCoordinator()
	cronsun.SetCoordinator(coord)
	t.Cleanup(func() { cronsun.SetCoordinator(oldCoord) })

	req := httptest.NewRequest(http.MethodDelete,
		"/v1/job/executing?pid=101&job=j1&group=g1&node=node1", nil)
	rec := httptest.NewRecorder()
	(&Job{}).KillExecutingJob(newContext(rec, req))

	require.Equal(t, http.StatusNotFound, rec.Code)
	assert.Contains(t, rec.Body.String(), "Porcess not found")
	require.Len(t, coord.marked, 1)
	assert.True(t, coord.marked[0].Killed)
}

func TestGetExecutingJobBatchLoadsJobNames(t *testing.T) {
	near := time.Now().UTC()
	store := &webJobStore{jobs: []*cronsun.Job{
		{ID: "j1", Group: "g1", Name: "Job One"},
		{ID: "j2", Group: "g2", Name: "Job Two"},
	}}
	installWebRepository(t, &cronsun.Repository{Jobs: store})
	coord := &webProcCoordinator{procs: []*cronsun.Process{
		{ID: "101", JobID: "j1", Group: "g1", NodeID: "n1", Time: near},
		{ID: "102", JobID: "j1", Group: "g1", NodeID: "n2", Time: near.Add(time.Second)},
		{ID: "103", JobID: "j2", Group: "g2", NodeID: "n1", Time: near.Add(2 * time.Second)},
		{ID: "104", JobID: "missing", Group: "g1", NodeID: "n1", Time: near},
	}}
	oldCoord := cronsun.DefaultCoordinator()
	cronsun.SetCoordinator(coord)
	t.Cleanup(func() { cronsun.SetCoordinator(oldCoord) })

	req := httptest.NewRequest(http.MethodGet, "/v1/job/executing", nil)
	rec := httptest.NewRecorder()
	(&Job{}).GetExecutingJob(newContext(rec, req))

	require.Equal(t, http.StatusOK, rec.Code)
	var list []struct {
		ID      string `json:"id"`
		JobName string `json:"jobName"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &list))
	require.Len(t, list, 4)
	names := map[string]string{}
	for _, item := range list {
		names[item.ID] = item.JobName
	}
	assert.Equal(t, "Job One", names["101"])
	assert.Equal(t, "Job One", names["102"])
	assert.Equal(t, "Job Two", names["103"])
	assert.Equal(t, "missing", names["104"])
	assert.Equal(t, 1, store.listCalls, "任务列表应只查询一次")
	assert.Zero(t, store.getCalls, "不应按执行中进程逐条 Get 任务")
}

func TestGetJobNodesExcludesArePerRule(t *testing.T) {
	job := &cronsun.Job{
		ID:    "j1",
		Group: "g1",
		Rules: []*cronsun.JobRule{
			{ID: "r1", Timer: "0 0 * * *", NodeIDs: []string{"n1"}, ExcludeNodeIDs: []string{"n2"}},
			{ID: "r2", Timer: "0 0 * * *", NodeIDs: []string{"n2"}},
		},
	}
	installWebRepository(t, &cronsun.Repository{
		Jobs:   &webJobStore{job: job},
		Groups: &webGroupStore{},
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/job/g1-j1/nodes", nil)
	req = mux.SetURLVars(req, map[string]string{"group": "g1", "id": "j1"})
	rec := httptest.NewRecorder()
	(&Job{}).GetJobNodes(newContext(rec, req))

	require.Equal(t, http.StatusOK, rec.Code)
	var nodes []string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &nodes))
	assert.ElementsMatch(t, []string{"n1", "n2"}, nodes)
}

type failingJobLogStore struct {
	cronsun.JobLogStore
}

func (s *failingJobLogStore) LatestByJobs(ctx context.Context, jobs []cronsun.JobRef) (map[string]*cronsun.JobLatestLog, error) {
	return nil, errors.New("latest log unavailable")
}

func TestGetListComputesNextRunTimeWhenLatestLogQueryFails(t *testing.T) {
	job := &cronsun.Job{
		ID:    "j1",
		Group: "g1",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
	}
	installWebRepository(t, &cronsun.Repository{
		Jobs:    &webJobStore{jobs: []*cronsun.Job{job}},
		JobLogs: &failingJobLogStore{},
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
	rec := httptest.NewRecorder()
	(&Job{}).GetList(newContext(rec, req))

	require.Equal(t, http.StatusOK, rec.Code)
	var list []struct {
		ID          string `json:"id"`
		NextRunTime string `json:"nextRunTime"`
		Latest      any    `json:"latestStatus"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &list))
	require.Len(t, list, 1)
	assert.Equal(t, "j1", list[0].ID)
	assert.NotEmpty(t, list[0].NextRunTime)
	assert.NotEqual(t, "NO!!", list[0].NextRunTime)
}
