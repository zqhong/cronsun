package cmd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
)

type captureJobStore struct {
	cronsun.JobStore
	jobs []*cronsun.Job
}

func (s *captureJobStore) Put(ctx context.Context, job *cronsun.Job) error {
	s.jobs = append(s.jobs, job)
	return nil
}

func encodeBackupEntry(key, value []byte, claimedValueLen uint32) []byte {
	var buf bytes.Buffer
	var lenBuf [2]byte
	binary.LittleEndian.PutUint16(lenBuf[:], uint16(len(key)))
	buf.Write(lenBuf[:])
	buf.Write(key)
	var valLenBuf [4]byte
	binary.LittleEndian.PutUint32(valLenBuf[:], claimedValueLen)
	buf.Write(valLenBuf[:])
	buf.Write(value)
	return buf.Bytes()
}

func TestRestoreKvsSupportsLongKeys(t *testing.T) {
	group := strings.Repeat("g", 150)
	id := strings.Repeat("j", 150)
	key := group + "/" + id
	require.Greater(t, len(key), 256)

	store := &captureJobStore{}
	data := encodeBackupEntry([]byte(key), []byte("{}"), uint32(len("{}")))
	require.NoError(t, restoreKvs(bytes.NewReader(data), backupKindJob, &cronsun.Repository{Jobs: store}))

	require.Len(t, store.jobs, 1)
	assert.Equal(t, group, store.jobs[0].Group)
	assert.Equal(t, id, store.jobs[0].ID)
}

func TestRestoreKvsRejectsTruncatedValue(t *testing.T) {
	store := &captureJobStore{}
	data := encodeBackupEntry([]byte("g1/j1"), []byte("{}"), 100)
	err := restoreKvs(bytes.NewReader(data), backupKindJob, &cronsun.Repository{Jobs: store})
	require.Error(t, err)
	assert.Empty(t, store.jobs)
}

func TestRestoreKvsRejectsOversizedValue(t *testing.T) {
	store := &captureJobStore{}
	data := encodeBackupEntry([]byte("g1/j1"), nil, maxRestoreValueSize+1)
	err := restoreKvs(bytes.NewReader(data), backupKindJob, &cronsun.Repository{Jobs: store})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "too large")
}

type captureGroupStore struct {
	cronsun.GroupStore
	groups []*cronsun.Group
}

func (s *captureGroupStore) Put(ctx context.Context, g *cronsun.Group) error {
	s.groups = append(s.groups, g)
	return nil
}

func TestRestoreKvsRestoresNodeGroup(t *testing.T) {
	store := &captureGroupStore{}
	value := []byte(`{"id":"g1","name":"Group One","nids":["n1","n2"]}`)
	data := encodeBackupEntry([]byte("g1"), value, uint32(len(value)))
	require.NoError(t, restoreKvs(bytes.NewReader(data), backupKindGroup, &cronsun.Repository{Groups: store}))
	require.Len(t, store.groups, 1)
	assert.Equal(t, "g1", store.groups[0].ID)
	assert.Equal(t, "Group One", store.groups[0].Name)
	assert.Equal(t, []string{"n1", "n2"}, store.groups[0].NodeIDs)
}

func TestRestoreKvsRestoresGroupFromKeyWhenIDMissing(t *testing.T) {
	store := &captureGroupStore{}
	value := []byte(`{"name":"Group Two","nids":["n3"]}`)
	data := encodeBackupEntry([]byte("ng-key"), value, uint32(len(value)))
	require.NoError(t, restoreKvs(bytes.NewReader(data), backupKindGroup, &cronsun.Repository{Groups: store}))
	require.Len(t, store.groups, 1)
	assert.Equal(t, "ng-key", store.groups[0].ID)
}

type failingJobStore struct {
	cronsun.JobStore
	calls int
}

func (s *failingJobStore) Put(ctx context.Context, job *cronsun.Job) error {
	s.calls++
	return errors.New("persist failed")
}

func TestRestoreKvsPropagatesEntryErrors(t *testing.T) {
	store := &failingJobStore{}
	value := []byte("{}")
	data := encodeBackupEntry([]byte("g1/j1"), value, uint32(len(value)))
	err := restoreKvs(bytes.NewReader(data), backupKindJob, &cronsun.Repository{Jobs: store})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "persist failed")
	assert.Contains(t, err.Error(), "g1/j1")
	assert.Equal(t, 3, store.calls)

	// 失败的条目不应阻止后续条目恢复，但整体必须返回错误。
	good := &captureJobStore{}
	failing := &failingJobStore{}
	data = append(encodeBackupEntry([]byte("g1/bad"), value, uint32(len(value))),
		encodeBackupEntry([]byte("g1/good"), value, uint32(len(value)))...)
	repo := &cronsun.Repository{Jobs: &dispatchJobStore{failing: failing, good: good}}
	err = restoreKvs(bytes.NewReader(data), backupKindJob, repo)
	require.Error(t, err)
	require.Len(t, good.jobs, 1)
	assert.Equal(t, "good", good.jobs[0].ID)
}

type dispatchJobStore struct {
	cronsun.JobStore
	failing *failingJobStore
	good    *captureJobStore
}

func (s *dispatchJobStore) Put(ctx context.Context, job *cronsun.Job) error {
	if job.ID == "bad" {
		return s.failing.Put(ctx, job)
	}
	return s.good.Put(ctx, job)
}
