package sqlstore

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

func TestSQLNotifiesControlPlaneHooks(t *testing.T) {
	var configChanges, instructionChanges atomic.Int64
	var killedMu sync.Mutex
	var killedNodes []string
	cronsun.SetConfigChangedHook(func() { configChanges.Add(1) })
	cronsun.SetInstructionsHook(func() { instructionChanges.Add(1) })
	cronsun.SetProcKilledHook(func(nodeID string) {
		killedMu.Lock()
		killedNodes = append(killedNodes, nodeID)
		killedMu.Unlock()
	})
	t.Cleanup(func() {
		cronsun.SetConfigChangedHook(nil)
		cronsun.SetInstructionsHook(nil)
		cronsun.SetProcKilledHook(nil)
	})

	oldProcTTL := conf.Get().ProcTTL
	conf.Get().ProcTTL = 60
	t.Cleanup(func() { conf.Get().ProcTTL = oldProcTTL })

	s := newTestSQLStorage(t)
	ctx := context.Background()
	repo := s.Repository()

	job := &cronsun.Job{ID: "j1", Name: "j1", Group: "g1", Command: "true"}
	require.NoError(t, repo.Jobs.Put(ctx, job))
	assert.Equal(t, int64(1), configChanges.Load())

	job.Name = "j1-updated"
	require.NoError(t, repo.Jobs.Update(ctx, job, job.Version))
	assert.Equal(t, int64(2), configChanges.Load())

	require.NoError(t, repo.Jobs.Delete(ctx, "g1", "j1"))
	assert.Equal(t, int64(3), configChanges.Load())

	group := &cronsun.Group{ID: "g1", Name: "g1", NodeIDs: []string{"n1"}}
	require.NoError(t, repo.Groups.Put(ctx, group))
	assert.Equal(t, int64(4), configChanges.Load())
	require.NoError(t, repo.Groups.Delete(ctx, "g1"))
	assert.Equal(t, int64(5), configChanges.Load())

	coord := s.Coordinator()
	require.NoError(t, coord.PutOnce(ctx, "g1", "j1", "n1"))
	assert.Equal(t, int64(1), instructionChanges.Load())
	require.NoError(t, coord.PutCsctl(ctx, &cronsun.CsctlCmd{Cmd: cronsun.NodeCmdSync}))
	assert.Equal(t, int64(2), instructionChanges.Load())
	require.NoError(t, coord.Notify(ctx, "n1", &cronsun.Message{Subject: "s"}))
	assert.Equal(t, int64(2), instructionChanges.Load(), "notices should not trigger instruction hook")

	p := &cronsun.Process{ID: "101", JobID: "j1", Group: "g1", NodeID: "n1"}
	p.Time = time.Now().UTC()
	require.NoError(t, coord.PutProc(ctx, p))
	require.NoError(t, coord.MarkProcKilled(ctx, p))
	killedMu.Lock()
	assert.Equal(t, []string{"n1"}, killedNodes)
	killedMu.Unlock()
}
