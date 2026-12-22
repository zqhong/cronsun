package cronsun

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun/conf"
)

func TestJobAndGroupVersionJSON(t *testing.T) {
	job := &Job{ID: "j1", Name: "job", Group: "g1", Command: "echo hi", Version: 42}
	data, err := json.Marshal(job)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"version":42`)

	var decodedJob Job
	require.NoError(t, json.Unmarshal(data, &decodedJob))
	assert.Equal(t, int64(42), decodedJob.Version)

	job.Version = 0
	data, err = json.Marshal(job)
	require.NoError(t, err)
	assert.NotContains(t, string(data), `"version"`)

	group := &Group{ID: "g1", Name: "group", Version: 7}
	data, err = json.Marshal(group)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"version":7`)

	var decodedGroup Group
	require.NoError(t, json.Unmarshal(data, &decodedGroup))
	assert.Equal(t, int64(7), decodedGroup.Version)
}

func TestParseValuesCarryVersion(t *testing.T) {
	oldSecurity := conf.Config.Security
	conf.Config.Security = &conf.Security{Open: false}
	t.Cleanup(func() { conf.Config.Security = oldSecurity })

	job, err := parseJobValue(
		[]byte("/cronsun/cmd/g1/j1"),
		[]byte(`{"id":"j1","name":"job","group":"g1","cmd":"echo hi","rules":[{"id":"r1","timer":"* * * * * *"}]}`),
		12,
	)
	require.NoError(t, err)
	assert.Equal(t, int64(12), job.Version)

	group, err := parseGroupValue(
		[]byte("/cronsun/group/g1"),
		[]byte(`{"id":"g1","name":"group","nids":["n1"]}`),
		34,
	)
	require.NoError(t, err)
	assert.Equal(t, int64(34), group.Version)
}

type stubJobStore struct {
	JobStore

	job       *Job
	getErr    error
	getGroup  string
	getID     string
	deleted   []string
	updated   []updateCall
	updateErr error
}

type updateCall struct {
	job     *Job
	version int64
}

func (s *stubJobStore) Get(ctx context.Context, group, id string) (*Job, error) {
	s.getGroup, s.getID = group, id
	return s.job, s.getErr
}

func (s *stubJobStore) List(ctx context.Context, group string) ([]*Job, error) {
	if s.job == nil {
		return nil, nil
	}
	return []*Job{s.job}, nil
}

func (s *stubJobStore) Put(ctx context.Context, job *Job) error {
	return nil
}

func (s *stubJobStore) Update(ctx context.Context, job *Job, version int64) error {
	s.updated = append(s.updated, updateCall{job: job, version: version})
	return s.updateErr
}

func (s *stubJobStore) Delete(ctx context.Context, group, id string) error {
	s.deleted = append(s.deleted, group+"/"+id)
	return nil
}

func installTestRepository(t *testing.T, repo *Repository) {
	t.Helper()
	old := DefaultRepository()
	SetRepository(repo)
	t.Cleanup(func() { SetRepository(old) })
}

func TestJobStoreWrappersUseVersion(t *testing.T) {
	store := &stubJobStore{
		job: &Job{ID: "j1", Group: "g1", Name: "job", Version: 9},
	}
	installTestRepository(t, &Repository{Jobs: store})

	job, rev, err := GetJobAndRev("g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, "g1", store.getGroup)
	assert.Equal(t, "j1", store.getID)
	assert.Same(t, store.job, job)
	assert.Equal(t, int64(9), rev)

	jobs, err := GetJobs()
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	assert.Same(t, store.job, jobs["j1"])

	require.NoError(t, DeleteJob("g1", "j1"))
	assert.Equal(t, []string{"g1/j1"}, store.deleted)
}

func TestVersionConflictError(t *testing.T) {
	store := &stubJobStore{
		job:       &Job{ID: "j1", Group: "g1"},
		updateErr: ErrValueMayChanged,
	}
	installTestRepository(t, &Repository{Jobs: store})

	job, err := GetJob("g1", "j1")
	require.NoError(t, err)
	err = store.Update(context.Background(), job, job.Version)
	assert.ErrorIs(t, err, ErrValueMayChanged)
}

type stubJobLogStore struct {
	JobLogStore

	created   []*JobLog
	createErr error
}

func (s *stubJobLogStore) Create(ctx context.Context, log *JobLog) error {
	if log.ID == "" {
		log.ID = "log-1"
	}
	s.created = append(s.created, log)
	return s.createErr
}

type stubStatStore struct {
	StatStore

	dates   []string
	success []bool
	incrErr error
}

func (s *stubStatStore) IncrJobStat(ctx context.Context, date string, success bool) error {
	s.dates = append(s.dates, date)
	s.success = append(s.success, success)
	return s.incrErr
}

func TestCreateJobLogUsesStores(t *testing.T) {
	oldWeb := conf.Config.Web
	conf.Config.Web = nil
	t.Cleanup(func() { conf.Config.Web = oldWeb })

	logs := &stubJobLogStore{}
	stats := &stubStatStore{}
	installTestRepository(t, &Repository{JobLogs: logs, Stats: stats})

	job := &Job{
		ID:      "j1",
		Group:   "g1",
		Name:    "job",
		User:    "root",
		Command: "echo hi",
	}
	job.Init("n1", "host1", "10.0.0.1")
	begin := time.Now()
	CreateJobLog(job, begin, "output", true)

	require.Len(t, logs.created, 1)
	created := logs.created[0]
	assert.Equal(t, "j1", created.JobID)
	assert.Equal(t, "g1", created.JobGroup)
	assert.Equal(t, "n1", created.Node)
	assert.Equal(t, "host1", created.Hostname)
	assert.Equal(t, "10.0.0.1", created.IP)
	assert.Equal(t, "output", created.Output)
	assert.True(t, created.Success)
	assert.Equal(t, begin, created.BeginTime)
	assert.False(t, created.EndTime.IsZero())

	require.Len(t, stats.dates, 1)
	assert.Equal(t, time.Now().Format("2006-01-02"), stats.dates[0])
	assert.Equal(t, []bool{true}, stats.success)
}

func TestAccountStoreWrappers(t *testing.T) {
	store := &stubAccountStore{}
	installTestRepository(t, &Repository{Accounts: store})

	_, err := GetAccounts(AccountQuery{Role: Administrator, Status: UserActived})
	require.NoError(t, err)
	assert.Equal(t, AccountQuery{Role: Administrator, Status: UserActived}, store.query)

	email := "a@b.c"
	role := Developer
	status := UserBanned
	session := "sess"
	update := AccountUpdate{Email: &email, Role: &role, Status: &status, Session: &session}
	assert.False(t, update.Empty())
	require.NoError(t, UpdateAccount("old@b.c", update))
	assert.Equal(t, "old@b.c", store.updateEmail)
	assert.Equal(t, update, store.lastUpdate)

	status = UserBanned
	ban := AccountUpdate{Status: &status}
	assert.False(t, ban.Empty())
	assert.True(t, (AccountUpdate{}).Empty())
}

type stubAccountStore struct {
	AccountStore

	query       AccountQuery
	updateEmail string
	lastUpdate  AccountUpdate
}

func (s *stubAccountStore) List(ctx context.Context, query AccountQuery) ([]*Account, error) {
	s.query = query
	return nil, nil
}

func (s *stubAccountStore) Update(ctx context.Context, email string, update AccountUpdate) error {
	s.updateEmail = email
	s.lastUpdate = update
	return nil
}
