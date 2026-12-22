package cronsun

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	client "go.etcd.io/etcd/client/v3"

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

	oldProcReq, oldMail := conf.Config.ProcReq, conf.Config.Mail
	t.Cleanup(func() {
		conf.Config.ProcReq = oldProcReq
		conf.Config.Mail = oldMail
	})

	// ProcReq > 0 时，短命令在延迟 put 前就被 Stop，不会访问 etcd。
	conf.Config.ProcReq = 60
	conf.Config.Mail = &conf.MailConf{Enable: false}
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

type lockRecorder struct {
	mu sync.Mutex

	leaseID      client.LeaseID
	grantTTLs    []int64
	grantErr     error
	lockKeys     []string
	lockOK       bool
	lockErr      error
	revokedIDs   []client.LeaseID
	revokeErr    error
	keepAliveID  []client.LeaseID
	keepAliveErr error
}

func installLockStubs(t *testing.T, rec *lockRecorder) {
	t.Helper()

	oldGrant, oldGetLock, oldRevoke, oldKeepAlive := grantLease, getLock, revokeLease, keepAliveOnce
	t.Cleanup(func() {
		grantLease, getLock, revokeLease, keepAliveOnce = oldGrant, oldGetLock, oldRevoke, oldKeepAlive
	})

	grantLease = func(ttl int64) (*client.LeaseGrantResponse, error) {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		rec.grantTTLs = append(rec.grantTTLs, ttl)
		if rec.grantErr != nil {
			return nil, rec.grantErr
		}
		return &client.LeaseGrantResponse{ID: rec.leaseID, TTL: ttl}, nil
	}

	getLock = func(key string, id client.LeaseID) (bool, error) {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		rec.lockKeys = append(rec.lockKeys, key)
		return rec.lockOK, rec.lockErr
	}

	revokeLease = func(id client.LeaseID) (*client.LeaseRevokeResponse, error) {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		rec.revokedIDs = append(rec.revokedIDs, id)
		return &client.LeaseRevokeResponse{}, rec.revokeErr
	}

	keepAliveOnce = func(id client.LeaseID) (*client.LeaseKeepAliveResponse, error) {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		rec.keepAliveID = append(rec.keepAliveID, id)
		if rec.keepAliveErr != nil {
			return nil, rec.keepAliveErr
		}
		return &client.LeaseKeepAliveResponse{ID: id, TTL: 2}, nil
	}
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
	oldLockTTL := conf.Config.LockTTL
	t.Cleanup(func() { conf.Config.LockTTL = oldLockTTL })
	conf.Config.LockTTL = 300
	setupExecConfig(t)

	t.Run("common job executes without lock", func(t *testing.T) {
		records := stubJobLog(t)
		rec := &lockRecorder{leaseID: 7, lockOK: true}
		installLockStubs(t, rec)

		job := newExecJob("echo cmd-ok")
		cmd := newLockedCmd(t, job, KindCommon)
		cmd.Run()

		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
		assert.Contains(t, (*records)[0].msg, "cmd-ok")
		assert.Empty(t, rec.grantTTLs)
		assert.Empty(t, rec.lockKeys)
		assert.Empty(t, rec.revokedIDs)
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
		rec := &lockRecorder{leaseID: 7, lockOK: true}
		installLockStubs(t, rec)

		job := newExecJob("true")
		job.Kind = KindAlone
		cmd := &Cmd{
			Job:     job,
			JobRule: &JobRule{ID: "r1", Timer: "* * * * * *", Schedule: zeroSchedule{}},
		}
		cmd.Run()

		assert.Empty(t, *records)
		assert.Empty(t, rec.grantTTLs)
		assert.Empty(t, rec.lockKeys)
		assert.Empty(t, rec.revokedIDs)
	})

	t.Run("grant error skips execution", func(t *testing.T) {
		records := stubJobLog(t)
		rec := &lockRecorder{leaseID: 7, grantErr: errors.New("etcd unavailable"), lockOK: true}
		installLockStubs(t, rec)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindAlone)
		cmd.Run()

		assert.Empty(t, *records)
		assert.Len(t, rec.grantTTLs, 1)
		assert.Empty(t, rec.lockKeys)
		assert.Empty(t, rec.revokedIDs)
	})

	t.Run("lock acquisition error skips execution", func(t *testing.T) {
		records := stubJobLog(t)
		rec := &lockRecorder{leaseID: 7, lockErr: errors.New("txn failed")}
		installLockStubs(t, rec)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindAlone)
		cmd.Run()

		assert.Empty(t, *records)
		assert.Len(t, rec.grantTTLs, 1)
		assert.Equal(t, []string{"job1"}, rec.lockKeys)
		assert.Empty(t, rec.revokedIDs)
	})

	t.Run("lock held elsewhere skips execution", func(t *testing.T) {
		records := stubJobLog(t)
		rec := &lockRecorder{leaseID: 7, lockOK: false}
		installLockStubs(t, rec)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindAlone)
		cmd.Run()

		assert.Empty(t, *records)
		assert.Len(t, rec.grantTTLs, 1)
		assert.Equal(t, []string{"job1"}, rec.lockKeys)
		assert.Empty(t, rec.revokedIDs)
	})

	t.Run("alone job acquires and revokes lock", func(t *testing.T) {
		records := stubJobLog(t)
		rec := &lockRecorder{leaseID: 7, lockOK: true}
		installLockStubs(t, rec)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindAlone)
		cmd.Run()

		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
		require.Len(t, rec.grantTTLs, 1)
		assert.Equal(t, int64(2), rec.grantTTLs[0])
		assert.Equal(t, []string{"job1"}, rec.lockKeys)
		assert.Equal(t, []client.LeaseID{7}, rec.revokedIDs)
	})

	t.Run("lock is held across retries", func(t *testing.T) {
		records := stubJobLog(t)
		rec := &lockRecorder{leaseID: 9, lockOK: true}
		installLockStubs(t, rec)

		job := newExecJob("false")
		job.Retry = 1
		cmd := newLockedCmd(t, job, KindAlone)
		cmd.Run()

		require.Len(t, *records, 2)
		for i := range *records {
			assert.False(t, (*records)[i].success)
		}
		assert.Len(t, rec.grantTTLs, 1)
		assert.Equal(t, []client.LeaseID{9}, rec.revokedIDs)
	})

	t.Run("interval job does not keep or revoke lock", func(t *testing.T) {
		records := stubJobLog(t)
		rec := &lockRecorder{leaseID: 11, lockOK: true}
		installLockStubs(t, rec)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindInterval)
		cmd.Run()

		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
		require.Len(t, rec.grantTTLs, 1)
		assert.Equal(t, int64(1), rec.grantTTLs[0])
		assert.Equal(t, []string{"job1"}, rec.lockKeys)
		assert.Empty(t, rec.revokedIDs)
		assert.Empty(t, rec.keepAliveID)
	})

	t.Run("revoke error does not affect job result", func(t *testing.T) {
		records := stubJobLog(t)
		rec := &lockRecorder{leaseID: 13, lockOK: true, revokeErr: errors.New("revoke failed")}
		installLockStubs(t, rec)

		job := newExecJob("true")
		cmd := newLockedCmd(t, job, KindAlone)
		require.NotPanics(t, cmd.Run)

		require.Len(t, *records, 1)
		assert.True(t, (*records)[0].success)
		assert.Equal(t, []client.LeaseID{13}, rec.revokedIDs)
	})
}

func TestLockerKeepAlive(t *testing.T) {
	t.Run("refreshes lease periodically until done", func(t *testing.T) {
		rec := &lockRecorder{leaseID: 5}
		installLockStubs(t, rec)

		lk := &locker{
			kind:  KindAlone,
			ttl:   1,
			lID:   5,
			timer: time.NewTimer(500 * time.Millisecond),
			done:  make(chan struct{}),
		}
		finished := make(chan struct{})
		go func() {
			lk.keepAlive()
			close(finished)
		}()

		require.Eventually(t, func() bool {
			rec.mu.Lock()
			defer rec.mu.Unlock()
			return len(rec.keepAliveID) >= 2
		}, 3*time.Second, 10*time.Millisecond)

		close(lk.done)
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Fatal("keepAlive did not stop after done closed")
		}
		lk.timer.Stop()

		rec.mu.Lock()
		defer rec.mu.Unlock()
		assert.NotEmpty(t, rec.keepAliveID)
		for _, id := range rec.keepAliveID {
			assert.Equal(t, client.LeaseID(5), id)
		}
	})

	t.Run("returns on keep alive error", func(t *testing.T) {
		rec := &lockRecorder{leaseID: 5, keepAliveErr: errors.New("lease expired")}
		installLockStubs(t, rec)

		lk := &locker{
			kind:  KindAlone,
			ttl:   1,
			lID:   5,
			timer: time.NewTimer(500 * time.Millisecond),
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
			t.Fatal("keepAlive did not return after error")
		}
		lk.timer.Stop()
		close(lk.done)

		rec.mu.Lock()
		defer rec.mu.Unlock()
		assert.Equal(t, []client.LeaseID{5}, rec.keepAliveID)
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
