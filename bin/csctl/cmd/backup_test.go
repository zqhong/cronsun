package cmd

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
)

type backupTestJobStore struct {
	cronsun.JobStore

	jobs    map[string]*cronsun.Job
	listErr error
	putErr  error
}

func newBackupTestJobStore(jobs ...*cronsun.Job) *backupTestJobStore {
	s := &backupTestJobStore{jobs: map[string]*cronsun.Job{}}
	for _, j := range jobs {
		cp := *j
		s.jobs[j.Group+"/"+j.ID] = &cp
	}
	return s
}

func (s *backupTestJobStore) List(ctx context.Context, group string) ([]*cronsun.Job, error) {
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

func (s *backupTestJobStore) Put(ctx context.Context, job *cronsun.Job) error {
	if s.putErr != nil {
		return s.putErr
	}
	cp := *job
	cp.Version = 1
	s.jobs[job.Group+"/"+job.ID] = &cp
	job.Version = 1
	return nil
}

func (s *backupTestJobStore) Get(ctx context.Context, group, id string) (*cronsun.Job, error) {
	job, ok := s.jobs[group+"/"+id]
	if !ok {
		return nil, cronsun.ErrNotFound
	}
	cp := *job
	return &cp, nil
}

type backupTestGroupStore struct {
	cronsun.GroupStore

	groups  map[string]*cronsun.Group
	listErr error
	putErr  error
}

func newBackupTestGroupStore(groups ...*cronsun.Group) *backupTestGroupStore {
	s := &backupTestGroupStore{groups: map[string]*cronsun.Group{}}
	for _, g := range groups {
		cp := *g
		s.groups[g.ID] = &cp
	}
	return s
}

func (s *backupTestGroupStore) List(ctx context.Context) ([]*cronsun.Group, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	out := make([]*cronsun.Group, 0, len(s.groups))
	for _, g := range s.groups {
		cp := *g
		out = append(out, &cp)
	}
	return out, nil
}

func (s *backupTestGroupStore) Put(ctx context.Context, group *cronsun.Group) error {
	if s.putErr != nil {
		return s.putErr
	}
	cp := *group
	cp.Version = 1
	s.groups[group.ID] = &cp
	group.Version = 1
	return nil
}

func (s *backupTestGroupStore) Get(ctx context.Context, id string) (*cronsun.Group, error) {
	g, ok := s.groups[id]
	if !ok {
		return nil, cronsun.ErrNotFound
	}
	cp := *g
	return &cp, nil
}

func TestBackupRestoreRoundTrip(t *testing.T) {
	job := &cronsun.Job{
		ID: "j1", Name: "Job One", Group: "g1", Command: "echo hi", User: "root",
		Pause: true, Version: 7,
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *", NodeIDs: []string{"n1"}}},
		To:    []string{"a@b.c"},
	}
	group := &cronsun.Group{ID: "ng1", Name: "Group One", NodeIDs: []string{"n1"}, Version: 4}
	srcRepo := &cronsun.Repository{
		Jobs:   newBackupTestJobStore(job),
		Groups: newBackupTestGroupStore(group),
	}

	// 备份条目中的 Version 应清零，避免恢复时误用旧版本。
	entries, err := collectJobEntries(srcRepo)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	var backedUp cronsun.Job
	require.NoError(t, json.Unmarshal(entries[0].value, &backedUp))
	assert.Zero(t, backedUp.Version)
	gentries, err := collectGroupEntries(srcRepo)
	require.NoError(t, err)
	require.Len(t, gentries, 1)
	var backedGroup cronsun.Group
	require.NoError(t, json.Unmarshal(gentries[0].value, &backedGroup))
	assert.Zero(t, backedGroup.Version)

	var buf bytes.Buffer
	require.NoError(t, backupRepository(&buf, srcRepo))

	zr, err := zip.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	require.Len(t, zr.File, 2)

	dstJobs := newBackupTestJobStore()
	dstGroups := newBackupTestGroupStore()
	dstRepo := &cronsun.Repository{Jobs: dstJobs, Groups: dstGroups}
	for _, f := range zr.File {
		rc, err := f.Open()
		require.NoError(t, err)
		err = restoreKvs(rc, f.Name, dstRepo)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
	}

	restoredJob, err := dstJobs.Get(context.Background(), "g1", "j1")
	require.NoError(t, err)
	assert.Equal(t, "Job One", restoredJob.Name)
	assert.Equal(t, "g1", restoredJob.Group)
	assert.Equal(t, "echo hi", restoredJob.Command)
	require.Len(t, restoredJob.Rules, 1)
	assert.Equal(t, "0 0 * * *", restoredJob.Rules[0].Timer)
	assert.Equal(t, []string{"n1"}, restoredJob.Rules[0].NodeIDs)

	restoredGroup, err := dstGroups.Get(context.Background(), "ng1")
	require.NoError(t, err)
	assert.Equal(t, "Group One", restoredGroup.Name)
	assert.Equal(t, []string{"n1"}, restoredGroup.NodeIDs)
}

func TestBackupRepositoryPropagatesErrors(t *testing.T) {
	t.Run("job list error", func(t *testing.T) {
		repo := &cronsun.Repository{
			Jobs:   &backupTestJobStore{listErr: errors.New("list jobs failed")},
			Groups: newBackupTestGroupStore(),
		}
		var buf bytes.Buffer
		err := backupRepository(&buf, repo)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "list jobs failed")
	})

	t.Run("group list error", func(t *testing.T) {
		repo := &cronsun.Repository{
			Jobs:   newBackupTestJobStore(),
			Groups: &backupTestGroupStore{listErr: errors.New("list groups failed")},
		}
		var buf bytes.Buffer
		err := backupRepository(&buf, repo)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "list groups failed")
	})
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func TestBackupStoreEntriesWriteError(t *testing.T) {
	err := storeEntries(failingWriter{}, []backupEntry{{key: []byte("g1/j1"), value: []byte("{}")}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "write failed")
}

func TestBackupRepositoryZipContentReadable(t *testing.T) {
	repo := &cronsun.Repository{
		Jobs:   newBackupTestJobStore(&cronsun.Job{ID: "j1", Name: "j1", Group: "g1", Command: "true"}),
		Groups: newBackupTestGroupStore(&cronsun.Group{ID: "ng1", Name: "ng"}),
	}
	var buf bytes.Buffer
	require.NoError(t, backupRepository(&buf, repo))
	zr, err := zip.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	names := make([]string, 0, len(zr.File))
	for _, f := range zr.File {
		names = append(names, f.Name)
		rc, err := f.Open()
		require.NoError(t, err)
		_, err = io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
	}
	assert.ElementsMatch(t, []string{backupKindJob, backupKindGroup}, names)
}
