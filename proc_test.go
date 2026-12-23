package cronsun

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun/conf"
)

func TestProcessNilReceiver(t *testing.T) {
	var p *Process
	require.NotPanics(t, func() { p.Start() })
	require.NotPanics(t, func() { p.Stop() })
}

func TestProcessKeyAndVal(t *testing.T) {
	oldProc := conf.Get().Proc
	conf.Get().Proc = "/cronsun/proc/"
	t.Cleanup(func() { conf.Get().Proc = oldProc })

	p := &Process{
		ID:     "1234",
		JobID:  "job1",
		Group:  "g1",
		NodeID: "node1",
		Time:   time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC),
		Killed: true,
	}

	assert.Equal(t, "/cronsun/proc/node1/g1/job1/1234", p.Key())

	val, err := p.Val()
	require.NoError(t, err)
	assert.Equal(t, `{"time":"2024-01-02T03:04:05Z","killed":true}`, val)

	var pv ProcessVal
	require.NoError(t, json.Unmarshal([]byte(val), &pv))
	assert.True(t, p.Time.Equal(pv.Time))
	assert.True(t, pv.Killed)

	parsed, err := GetProcFromKey(p.Key())
	require.NoError(t, err)
	assert.Equal(t, p.NodeID, parsed.NodeID)
	assert.Equal(t, p.Group, parsed.Group)
	assert.Equal(t, p.JobID, parsed.JobID)
	assert.Equal(t, p.ID, parsed.ID)
}

func stopWithTimeout(t *testing.T, p *Process) {
	t.Helper()

	finished := make(chan struct{})
	go func() {
		p.Stop()
		close(finished)
	}()

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()

	select {
	case <-finished:
	case <-timer.C:
		t.Fatal("Stop did not return promptly")
	}
}

func TestProcessStartStop(t *testing.T) {
	oldProcReq := conf.Get().ProcReq
	t.Cleanup(func() { conf.Get().ProcReq = oldProcReq })

	t.Run("stop without start is no-op", func(t *testing.T) {
		p := &Process{ID: "1"}

		require.NotPanics(t, func() { p.Stop() })
		assert.Equal(t, int32(0), p.running.Load())
		assert.Equal(t, int32(0), p.hasPut.Load())
	})

	// ProcReq > 0 时 Start 只启动延迟 put，超时前 Stop 会取消计时，
	// 且 hasPut 仍为 0，del 直接返回，整个流程不会访问 etcd。
	t.Run("stop before ProcReq cancels pending put without etcd", func(t *testing.T) {
		conf.Get().ProcReq = 60
		p := &Process{ID: "1", JobID: "job1", Group: "g1", NodeID: "node1"}
		t.Cleanup(p.Stop)

		p.Start()
		assert.Equal(t, int32(1), p.running.Load())
		require.NotNil(t, p.done)
		done := p.done

		// 重复 Start 不会覆盖 done 或重复计数
		p.Start()
		assert.Equal(t, int32(1), p.running.Load())
		assert.Equal(t, done, p.done)

		stopWithTimeout(t, p)
		assert.Equal(t, int32(0), p.running.Load())
		assert.Equal(t, int32(0), p.hasPut.Load())

		// 再次 Stop 是安全的
		require.NotPanics(t, func() { p.Stop() })
	})

	t.Run("restart after stop", func(t *testing.T) {
		conf.Get().ProcReq = 60
		p := &Process{ID: "1", JobID: "job1", Group: "g1", NodeID: "node1"}
		t.Cleanup(p.Stop)

		p.Start()
		firstDone := p.done
		stopWithTimeout(t, p)

		p.Start()
		assert.Equal(t, int32(1), p.running.Load())
		require.NotNil(t, p.done)
		assert.NotEqual(t, firstDone, p.done)

		stopWithTimeout(t, p)
		assert.Equal(t, int32(0), p.running.Load())
		assert.Equal(t, int32(0), p.hasPut.Load())
	})
}

type fakeProcCoordinator struct {
	Coordinator

	mu      sync.Mutex
	puts    []*Process
	deletes []*Process
}

func (c *fakeProcCoordinator) PutProc(ctx context.Context, p *Process) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.puts = append(c.puts, p)
	return nil
}

func (c *fakeProcCoordinator) DeleteProc(ctx context.Context, p *Process) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deletes = append(c.deletes, p)
	return nil
}

func TestProcessPutAndDelete(t *testing.T) {
	oldProcReq := conf.Get().ProcReq
	conf.Get().ProcReq = 0
	t.Cleanup(func() { conf.Get().ProcReq = oldProcReq })

	oldCoord := DefaultCoordinator()
	coord := &fakeProcCoordinator{}
	SetCoordinator(coord)
	t.Cleanup(func() { SetCoordinator(oldCoord) })

	p := &Process{ID: "1", JobID: "job1", Group: "g1", NodeID: "node1"}
	p.Start()

	coord.mu.Lock()
	puts := len(coord.puts)
	coord.mu.Unlock()
	require.Equal(t, 1, puts)

	p.Stop()
	coord.mu.Lock()
	deletes := len(coord.deletes)
	coord.mu.Unlock()
	require.Equal(t, 1, deletes)
}

func TestHeartbeatInterval(t *testing.T) {
	cases := []struct {
		ttl  int64
		want time.Duration
	}{
		{ttl: 0, want: time.Second},
		{ttl: 1, want: time.Second},
		{ttl: 3, want: time.Second},
		{ttl: 10, want: 3333333333 * time.Nanosecond},
		{ttl: 600, want: 200 * time.Second},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, HeartbeatInterval(tc.ttl), "ttl=%d", tc.ttl)
	}
}
