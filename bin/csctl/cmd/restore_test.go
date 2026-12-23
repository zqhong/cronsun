package cmd

import (
	"bytes"
	"context"
	"encoding/binary"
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
