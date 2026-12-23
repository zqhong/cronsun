package cronsun

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun/conf"
)

type jobLogRecord struct {
	job     *Job
	at      time.Time
	msg     string
	success bool
}

func stubJobLog(t *testing.T) *[]jobLogRecord {
	t.Helper()

	old := createJobLog
	t.Cleanup(func() { createJobLog = old })

	records := make([]jobLogRecord, 0, 4)
	createJobLog = func(j *Job, tm time.Time, rs string, success bool) {
		records = append(records, jobLogRecord{job: j, at: tm, msg: rs, success: success})
	}
	return &records
}

func setupExecConfig(t *testing.T) {
	t.Helper()

	oldProcReq, oldMail := conf.Get().ProcReq, conf.Get().Mail
	t.Cleanup(func() {
		conf.Get().ProcReq = oldProcReq
		conf.Get().Mail = oldMail
	})

	// ProcReq > 0 时，短命令在延迟 put 前就被 Stop，不会访问 etcd。
	conf.Get().ProcReq = 60
	conf.Get().Mail = &conf.MailConf{Enable: false}
}

func newExecJob(command string) *Job {
	job := &Job{
		ID:      "job1",
		Group:   "default",
		Name:    "job1",
		Command: command,
	}
	job.splitCmd()
	job.Init("node1", "host1", "10.0.0.1")
	return job
}

func TestJobRun(t *testing.T) {
	setupExecConfig(t)

	t.Run("success records output", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("echo cronsun-ok")

		assert.True(t, job.Run())
		require.Len(t, *records, 1)
		rec := (*records)[0]
		assert.Same(t, job, rec.job)
		assert.True(t, rec.success)
		assert.Contains(t, rec.msg, "cronsun-ok")
		assert.False(t, rec.at.IsZero())
	})

	t.Run("non-zero exit records failure and output", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob(`sh -c 'echo boom >&2; exit 3'`)

		assert.False(t, job.Run())
		require.Len(t, *records, 1)
		rec := (*records)[0]
		assert.False(t, rec.success)
		assert.Contains(t, rec.msg, "boom")
		assert.Contains(t, rec.msg, "exit status 3")
	})

	t.Run("start failure records failure", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("/cronsun-test/nonexistent-binary")

		assert.False(t, job.Run())
		require.Len(t, *records, 1)
		rec := (*records)[0]
		assert.False(t, rec.success)
		assert.Contains(t, rec.msg, "nonexistent-binary")
	})

	t.Run("invalid user fails before starting command", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("echo should-not-run")
		job.User = "cronsun-test-no-such-user-9f3a2b"

		assert.False(t, job.Run())
		require.Len(t, *records, 1)
		rec := (*records)[0]
		assert.False(t, rec.success)
		assert.Contains(t, rec.msg, "cronsun-test-no-such-user-9f3a2b")
		assert.NotContains(t, rec.msg, "should-not-run")
	})

	t.Run("timeout kills command", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("sleep 5")
		job.Timeout = 1

		start := time.Now()
		assert.False(t, job.Run())
		assert.Less(t, time.Since(start), 4*time.Second)

		require.Len(t, *records, 1)
		rec := (*records)[0]
		assert.False(t, rec.success)
		assert.Contains(t, rec.msg, "killed")
	})

	t.Run("avg time is updated after execution", func(t *testing.T) {
		_ = stubJobLog(t)
		job := newExecJob("true")
		job.AvgTime = 500

		require.True(t, job.Run())
		assert.LessOrEqual(t, job.AvgTime, int64(500))
	})
}

func TestJobRunBoundedOutput(t *testing.T) {
	setupExecConfig(t)

	t.Run("truncates oversized output", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("sh -c 'yes x | head -c 2000000'")
		job.Timeout = 10

		require.True(t, job.Run())
		require.Len(t, *records, 1)
		rec := (*records)[0]
		assert.True(t, rec.success)
		assert.LessOrEqual(t, len(rec.msg), maxJobOutputBytes+128)
		assert.Contains(t, rec.msg, "truncated")
	})

	t.Run("limited buffer keeps prefix and marks truncation", func(t *testing.T) {
		b := newLimitedBuffer(5)
		n, err := b.Write([]byte("abc"))
		require.NoError(t, err)
		assert.Equal(t, 3, n)
		n, err = b.Write([]byte("defgh"))
		require.NoError(t, err)
		assert.Equal(t, 5, n)
		out := b.String()
		assert.True(t, strings.HasPrefix(out, "abcde"))
		assert.Contains(t, out, "truncated")
	})

	t.Run("limited buffer passes through short output", func(t *testing.T) {
		b := newLimitedBuffer(16)
		_, _ = b.Write([]byte("hello"))
		assert.Equal(t, "hello", b.String())
	})
}

func TestJobRunWithRecovery(t *testing.T) {
	setupExecConfig(t)

	t.Run("runs job normally", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("true")

		require.NotPanics(t, func() { job.RunWithRecovery() })
		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
	})

	t.Run("recovers panic and skips log", func(t *testing.T) {
		records := stubJobLog(t)
		job := &Job{ID: "bad-job", Group: "default", Name: "bad-job"}
		job.Init("node1", "host1", "10.0.0.1")

		// cmd 为空，Job.Run 会在 exec.Command(j.cmd[0], ...) 处 panic。
		require.NotPanics(t, func() { job.RunWithRecovery() })
		assert.Empty(t, *records)
	})
}

type fakeLock struct {
	mu sync.Mutex

	key           string
	ttl           time.Duration
	keepAlives    int
	keepAliveErr  error
	keepAliveErrs []error
	unlockCalls   int
	unlockErr     error
}

func (l *fakeLock) KeepAlive(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.keepAlives++
	if len(l.keepAliveErrs) > 0 {
		err := l.keepAliveErrs[0]
		l.keepAliveErrs = l.keepAliveErrs[1:]
		return err
	}
	return l.keepAliveErr
}

func (l *fakeLock) Unlock(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.unlockCalls++
	return l.unlockErr
}

type fakeLockCoordinator struct {
	Coordinator // 仅覆盖锁相关方法，其余方法在测试中不会调用

	mu sync.Mutex

	acquireKeys  []string
	acquireTTLs  []time.Duration
	acquireErr   error
	lockOK       bool
	keepAliveErr error
	unlockErr    error
	locks        []*fakeLock
}

func newFakeLockCoordinator() *fakeLockCoordinator {
	return &fakeLockCoordinator{lockOK: true}
}

func (c *fakeLockCoordinator) Acquire(ctx context.Context, key string, ttl time.Duration) (Lock, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.acquireKeys = append(c.acquireKeys, key)
	c.acquireTTLs = append(c.acquireTTLs, ttl)
	if c.acquireErr != nil {
		return nil, false, c.acquireErr
	}
	if !c.lockOK {
		return nil, false, nil
	}
	l := &fakeLock{
		key:          key,
		ttl:          ttl,
		keepAliveErr: c.keepAliveErr,
		unlockErr:    c.unlockErr,
	}
	c.locks = append(c.locks, l)
	return l, true, nil
}

func (c *fakeLockCoordinator) firstLock(t *testing.T) *fakeLock {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.Len(t, c.locks, 1)
	return c.locks[0]
}

func installFakeCoordinator(t *testing.T, coord Coordinator) {
	t.Helper()
	old := DefaultCoordinator()
	SetCoordinator(coord)
	t.Cleanup(func() { SetCoordinator(old) })
}

func newLockedCmd(t *testing.T, job *Job, kind int) *Cmd {
	t.Helper()

	job.Kind = kind
	rule := &JobRule{
		ID:       "r1",
		Timer:    "* * * * * *",
		Schedule: mustSchedule(t, "* * * * * *"),
	}
	return &Cmd{Job: job, JobRule: rule}
}

func TestCmdRun(t *testing.T) {
	oldLockTTL := conf.Get().LockTTL
	t.Cleanup(func() { conf.Get().LockTTL = oldLockTTL })
	conf.Get().LockTTL = 300
	setupExecConfig(t)

	t.Run("common job executes without lock", func(t *testing.T) {
		records := stubJobLog(t)
		coord := newFakeLockCoordinator()
		installFakeCoordinator(t, coord)

		job := newExecJob("echo cmd-ok")
		cmd := newLockedCmd(t, job, KindCommon)
		cmd.Run()

		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
		assert.Contains(t, (*records)[0].msg, "cmd-ok")
		assert.Empty(t, coord.acquireKeys)
	})

	t.Run("parallel limit exceeded skips execution", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("echo should-not-run")
		job.Parallels = 1
		*job.Count = 1
		cmd := newLockedCmd(t, job, KindCommon)

		cmd.Run()

		require.Len(t, *records, 1)
		rec := (*records)[0]
		assert.False(t, rec.success)
		assert.Contains(t, rec.msg, "running:[2]")
		assert.NotContains(t, rec.msg, "should-not-run")
		assert.Equal(t, int64(1), *job.Count)
	})

	t.Run("parallel slot is released after run", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("false")
		job.Parallels = 1
		cmd := newLockedCmd(t, job, KindCommon)

		cmd.Run()
		require.Len(t, *records, 1)
		assert.False(t, (*records)[0].success)
		assert.Equal(t, int64(0), *job.Count)

		cmd.Run()
		require.Len(t, *records, 2)
		assert.Equal(t, int64(0), *job.Count)
	})

	t.Run("retries until success", func(t *testing.T) {
		records := stubJobLog(t)
		dir := t.TempDir()
		script := filepath.Join(dir, "retry.sh")
		counter := filepath.Join(dir, "count")
		content := "#!/bin/sh\n" +
			"f=\"" + counter + "\"\n" +
			"n=$(cat \"$f\" 2>/dev/null || echo 0)\n" +
			"n=$((n+1))\n" +
			"echo \"$n\" > \"$f\"\n" +
			"if [ \"$n\" -lt 3 ]; then echo \"fail $n\"; exit 1; fi\n" +
			"echo \"ok $n\"\n" +
			"exit 0\n"
		require.NoError(t, os.WriteFile(script, []byte(content), 0o755))

		job := newExecJob(script + " " + counter)
		job.Retry = 2
		cmd := newLockedCmd(t, job, KindCommon)
		cmd.Run()

		require.Len(t, *records, 3)
		assert.False(t, (*records)[0].success)
		assert.Contains(t, (*records)[0].msg, "fail 1")
		assert.False(t, (*records)[1].success)
		assert.Contains(t, (*records)[1].msg, "fail 2")
		assert.True(t, (*records)[2].success)
		assert.Contains(t, (*records)[2].msg, "ok 3")

		count, err := os.ReadFile(counter)
		require.NoError(t, err)
		assert.Equal(t, "3\n", string(count))
	})

	t.Run("stops retrying after success", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("true")
		job.Retry = 2
		cmd := newLockedCmd(t, job, KindCommon)
		cmd.Run()

		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
	})

	t.Run("all retries fail", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("false")
		job.Retry = 2
		cmd := newLockedCmd(t, job, KindCommon)
		cmd.Run()

		require.Len(t, *records, 3)
		for i := range *records {
			assert.False(t, (*records)[i].success)
		}
	})

	t.Run("waits interval between retries", func(t *testing.T) {
		records := stubJobLog(t)
		job := newExecJob("false")
		job.Retry = 1
		job.Interval = 1
		cmd := newLockedCmd(t, job, KindCommon)

		start := time.Now()
		cmd.Run()
		assert.GreaterOrEqual(t, time.Since(start), 900*time.Millisecond)

		require.Len(t, *records, 2)
		assert.False(t, (*records)[0].success)
		assert.False(t, (*records)[1].success)
	})

	t.Run("invalid schedule skips locked job", func(t *testing.T) {
		records := stubJobLog(t)
		coord := newFakeLockCoordinator()
		installFakeCoordinator(t, coord)

		job := newExecJob("true")
		job.Kind = KindAlone
		cmd := &Cmd{
			Job:     job,
			JobRule: &JobRule{ID: "r1", Timer: "* * * * * *", Schedule: zeroSchedule{}},
		}
		cmd.Run()

		assert.Empty(t, *records)
		assert.Empty(t, coord.acquireKeys)
	})

	t.Run("acquire error skips execution", func(t *testing.T) {
		records := stubJobLog(t)
		coord := newFakeLockCoordinator()
		coord.acquireErr = errors.New("etcd unavailable")
		installFakeCoordinator(t, coord)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindAlone)
		cmd.Run()

		assert.Empty(t, *records)
		assert.Equal(t, []string{"default/job1"}, coord.acquireKeys)
		assert.Empty(t, coord.locks)
	})

	t.Run("lock held elsewhere skips execution", func(t *testing.T) {
		records := stubJobLog(t)
		coord := newFakeLockCoordinator()
		coord.lockOK = false
		installFakeCoordinator(t, coord)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindAlone)
		cmd.Run()

		assert.Empty(t, *records)
		assert.Equal(t, []string{"default/job1"}, coord.acquireKeys)
		assert.Empty(t, coord.locks)
	})

	t.Run("alone job acquires and unlocks lock", func(t *testing.T) {
		records := stubJobLog(t)
		coord := newFakeLockCoordinator()
		installFakeCoordinator(t, coord)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindAlone)
		cmd.Run()

		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
		assert.Equal(t, []string{"default/job1"}, coord.acquireKeys)
		require.Len(t, coord.acquireTTLs, 1)
		assert.Equal(t, 2*time.Second, coord.acquireTTLs[0])

		lock := coord.firstLock(t)
		assert.Equal(t, 1, lock.unlockCalls)
		assert.Equal(t, 0, lock.keepAlives)
	})

	t.Run("lock is held across retries", func(t *testing.T) {
		records := stubJobLog(t)
		coord := newFakeLockCoordinator()
		installFakeCoordinator(t, coord)

		job := newExecJob("false")
		job.Retry = 1
		cmd := newLockedCmd(t, job, KindAlone)
		cmd.Run()

		require.Len(t, *records, 2)
		for i := range *records {
			assert.False(t, (*records)[i].success)
		}
		assert.Len(t, coord.acquireKeys, 1)
		lock := coord.firstLock(t)
		assert.Equal(t, 1, lock.unlockCalls)
	})

	t.Run("interval job does not keep or unlock lock", func(t *testing.T) {
		records := stubJobLog(t)
		coord := newFakeLockCoordinator()
		installFakeCoordinator(t, coord)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindInterval)
		cmd.Run()

		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
		assert.Equal(t, []string{"default/job1"}, coord.acquireKeys)
		require.Len(t, coord.acquireTTLs, 1)
		assert.Equal(t, 1*time.Second, coord.acquireTTLs[0])

		lock := coord.firstLock(t)
		assert.Equal(t, 0, lock.unlockCalls)
		assert.Equal(t, 0, lock.keepAlives)
	})

	t.Run("alone job aborts when lock is lost", func(t *testing.T) {
		records := stubJobLog(t)
		coord := newFakeLockCoordinator()
		coord.keepAliveErr = ErrLockLost
		installFakeCoordinator(t, coord)

		job := newExecJob("sleep 5")
		cmd := newLockedCmd(t, job, KindAlone)

		start := time.Now()
		cmd.Run()
		assert.Less(t, time.Since(start), 4*time.Second)

		require.Len(t, *records, 1)
		assert.False(t, (*records)[0].success)
		assert.Contains(t, (*records)[0].msg, ErrLockLost.Error())
		lock := coord.firstLock(t)
		assert.Equal(t, 1, lock.unlockCalls)
	})

	t.Run("unlock error does not affect job result", func(t *testing.T) {
		records := stubJobLog(t)
		coord := newFakeLockCoordinator()
		coord.unlockErr = errors.New("revoke failed")
		installFakeCoordinator(t, coord)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindAlone)
		require.NotPanics(t, cmd.Run)

		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
		lock := coord.firstLock(t)
		assert.Equal(t, 1, lock.unlockCalls)
	})
}

func TestLockerKeepAlive(t *testing.T) {
	t.Run("refreshes lease periodically until done", func(t *testing.T) {
		lock := &fakeLock{key: "job1"}
		lk := &locker{
			kind:  KindAlone,
			ttl:   1,
			lock:  lock,
			timer: time.NewTimer(500 * time.Millisecond),
			done:  make(chan struct{}),
		}
		finished := make(chan struct{})
		go func() {
			lk.keepAlive()
			close(finished)
		}()

		require.Eventually(t, func() bool {
			lock.mu.Lock()
			defer lock.mu.Unlock()
			return lock.keepAlives >= 2
		}, 3*time.Second, 10*time.Millisecond)

		close(lk.done)
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Fatal("keepAlive did not stop after done closed")
		}
		lk.timer.Stop()
	})

	t.Run("retries transient error instead of giving up", func(t *testing.T) {
		lock := &fakeLock{key: "job1", keepAliveErrs: []error{errors.New("db timeout")}}
		lk := &locker{
			kind:  KindAlone,
			ttl:   1,
			lock:  lock,
			timer: time.NewTimer(500 * time.Millisecond),
			done:  make(chan struct{}),
			lost:  make(chan struct{}),
		}
		finished := make(chan struct{})
		go func() {
			lk.keepAlive()
			close(finished)
		}()

		require.Eventually(t, func() bool {
			lock.mu.Lock()
			defer lock.mu.Unlock()
			return lock.keepAlives >= 2
		}, 3*time.Second, 10*time.Millisecond)

		close(lk.done)
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Fatal("keepAlive did not stop after done closed")
		}
		select {
		case <-lk.lost:
			t.Fatal("transient error should not mark lock lost")
		default:
		}
		lk.timer.Stop()
	})

	t.Run("marks lock lost when the lease is gone", func(t *testing.T) {
		lock := &fakeLock{key: "job1", keepAliveErr: ErrLockLost}
		lk := &locker{
			kind:  KindAlone,
			ttl:   1,
			lock:  lock,
			timer: time.NewTimer(200 * time.Millisecond),
			done:  make(chan struct{}),
			lost:  make(chan struct{}),
		}
		finished := make(chan struct{})
		go func() {
			lk.keepAlive()
			close(finished)
		}()

		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Fatal("keepAlive did not return after lock lost")
		}
		lk.timer.Stop()
		close(lk.done)

		select {
		case <-lk.lost:
		default:
			t.Fatal("lost channel should be closed")
		}
		lock.mu.Lock()
		defer lock.mu.Unlock()
		assert.Equal(t, 1, lock.keepAlives)
	})

	t.Run("gives up once ttl has elapsed without refresh", func(t *testing.T) {
		lock := &fakeLock{key: "job1", keepAliveErr: errors.New("db timeout")}
		lk := &locker{
			kind:  KindAlone,
			ttl:   1,
			lock:  lock,
			timer: time.NewTimer(100 * time.Millisecond),
			done:  make(chan struct{}),
		}
		finished := make(chan struct{})
		go func() {
			lk.keepAlive()
			close(finished)
		}()

		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Fatal("keepAlive did not give up after ttl")
		}
		lk.timer.Stop()
		close(lk.done)

		lock.mu.Lock()
		defer lock.mu.Unlock()
		assert.GreaterOrEqual(t, lock.keepAlives, 2)
	})
}

func TestJobAndNodeString(t *testing.T) {
	job := &Job{ID: "job1", Group: "g1", Name: "demo", Command: "echo hi"}
	data := job.String()

	var decoded Job
	require.NoError(t, json.Unmarshal([]byte(data), &decoded))
	assert.Equal(t, "job1", decoded.ID)
	assert.Equal(t, "g1", decoded.Group)
	assert.Equal(t, "demo", decoded.Name)
	assert.Equal(t, "echo hi", decoded.Command)

	node := &Node{ID: "node1", PID: "1234"}
	assert.Equal(t, "node[node1] pid[1234]", node.String())
}

func TestJobRuntimeConfigConcurrency(t *testing.T) {
	setupExecConfig(t)
	oldCreateLog := createJobLog
	createJobLog = func(j *Job, t time.Time, rs string, success bool) {}
	t.Cleanup(func() { createJobLog = oldCreateLog })

	job := newExecJob("true")
	rule := &JobRule{ID: "r1", Timer: "* * * * * *", Schedule: mustSchedule(t, "* * * * * *")}
	cmd := &Cmd{Job: job, JobRule: rule}

	newSrc := func(name string) *Job {
		j := newExecJob("true")
		j.ID = "job1"
		j.Group = "default"
		j.Name = name
		return j
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range 30 {
			cmd.Run()
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 100 {
			job.ReplaceConfig(newSrc("updated"))
			if i%10 == 0 {
				job.RunWithRecovery()
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			cmd.snapshot()
		}
	}()
	wg.Wait()
}
