package web

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/shunfei/cronsun"
)

type blockingJobLogStore struct {
	cronsun.JobLogStore

	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (s *blockingJobLogStore) Cleanup(ctx context.Context, now time.Time, expiration time.Duration) error {
	if s.calls.Add(1) == 1 {
		close(s.started)
	}
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestRunLogCleanerStopsAndWaitsInflight(t *testing.T) {
	store := &blockingJobLogStore{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	installWebRepository(t, &cronsun.Repository{JobLogs: store})

	stop := RunLogCleaner(5*time.Millisecond, time.Hour)

	select {
	case <-store.started:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not start")
	}

	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()

	select {
	case <-stopped:
		t.Fatal("stop returned before in-flight cleanup finished")
	case <-time.After(80 * time.Millisecond):
	}

	close(store.release)
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("stop did not return after cleanup finished")
	}

	// stop 幂等，且停止后不再触发新的清理
	stop()
	calls := store.calls.Load()
	time.Sleep(30 * time.Millisecond)
	assert.Equal(t, calls, store.calls.Load())
}
