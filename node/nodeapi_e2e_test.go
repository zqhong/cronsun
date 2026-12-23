package node

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/nodeapi"
	"github.com/shunfei/cronsun/storage/sqlstore"
)

func TestNodeRunsAgainstNodeAPIWithPushAndBatchReport(t *testing.T) {
	oldRepo := cronsun.DefaultRepository()
	oldCoord := cronsun.DefaultCoordinator()
	oldLock, oldProcTTL, oldProcReq, oldLockTTL, oldMail := conf.Get().Lock, conf.Get().ProcTTL, conf.Get().ProcReq, conf.Get().LockTTL, conf.Get().Mail
	conf.Get().Lock = "/cronsun/lock/"
	conf.Get().ProcTTL = 60
	conf.Get().ProcReq = 0
	conf.Get().LockTTL = 60
	conf.Get().Mail = &conf.MailConf{Enable: false}
	t.Cleanup(func() {
		conf.Get().Lock = oldLock
		conf.Get().ProcTTL = oldProcTTL
		conf.Get().ProcReq = oldProcReq
		conf.Get().LockTTL = oldLockTTL
		conf.Get().Mail = oldMail
		cronsun.SetRepository(oldRepo)
		cronsun.SetCoordinator(oldCoord)
		cronsun.SetConfigChangedHook(nil)
		cronsun.SetInstructionsHook(nil)
		cronsun.SetProcKilledHook(nil)
	})

	storage, err := sqlstore.OpenSQL(&conf.SQLConfig{Driver: "sqlite3", DSN: ":memory:"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	serverRepo := storage.Repository()
	serverCoord := storage.Coordinator()

	broker := nodeapi.NewBroker()
	srv := httptest.NewServer(nodeapi.NewHandlerWithBroker("tok", serverRepo, serverCoord, broker))
	t.Cleanup(srv.Close)
	cronsun.SetConfigChangedHook(broker.PublishConfigChanged)
	cronsun.SetInstructionsHook(broker.PublishInstructions)
	cronsun.SetProcKilledHook(broker.PublishKill)

	client := nodeapi.NewClientWithOptions(srv.URL, "tok", nodeapi.ClientOptions{
		Batching:      true,
		BatchSize:     2,
		FlushInterval: 20 * time.Millisecond,
		QueueSize:     16,
	})
	t.Cleanup(func() { client.CloseIdleConnections() })
	repo := client.Repository()
	coord := client.Coordinator()
	cronsun.SetRepository(repo)
	cronsun.SetCoordinator(coord)

	rule := &cronsun.JobRule{ID: "r1", Timer: "0 0 0 1 1 *", NodeIDs: []string{"node1"}}
	job := &cronsun.Job{ID: "j1", Name: "j1", Group: "g1", Command: "touch " + filepath.Join(t.TempDir(), "placeholder"), Rules: []*cronsun.JobRule{rule}}
	// 先写入任务（revision=1）
	require.NoError(t, serverRepo.Jobs.Put(context.Background(), job))

	uuidFile := filepath.Join(t.TempDir(), "uuid")
	require.NoError(t, os.WriteFile(uuidFile, []byte("node1"), 0o600))
	cfg := &conf.Conf{
		UUIDFile: uuidFile,
		PIDFile:  filepath.Join(t.TempDir(), "node.pid"),
		TTL:      10,
	}
	n, err := NewNodeWithServices(cfg, repo, coord)
	require.NoError(t, err)
	require.NoError(t, n.Register())
	require.NoError(t, n.Run())
	t.Cleanup(func() { n.Stop(nil) })
	require.Contains(t, n.jobs, "g1/j1")

	// 配置变更通过 SSE 推送触发对账，无需等待兜底轮询
	target := filepath.Join(t.TempDir(), "once-ran")
	onceRule := &cronsun.JobRule{ID: "r1", Timer: "0 0 0 1 1 *", NodeIDs: []string{"node1"}}
	require.NoError(t, serverRepo.Jobs.Put(context.Background(), &cronsun.Job{
		ID: "j2", Name: "j2", Group: "g1", Command: "touch " + target, Rules: []*cronsun.JobRule{onceRule},
	}))
	require.Eventually(t, func() bool {
		n.mu.RLock()
		_, ok := n.jobs["g1/j2"]
		n.mu.RUnlock()
		return ok
	}, 2*time.Second, 10*time.Millisecond, "config change should be pushed and reconciled")

	// 手动执行指令通过 SSE 推送触发 pollInstructions，执行结果经批量队列异步上报
	require.NoError(t, cronsun.PutOnce("g1", "j2", "node1"))
	require.Eventually(t, func() bool {
		_, err := os.Stat(target)
		return err == nil
	}, 3*time.Second, 10*time.Millisecond, "once instruction should be pushed and executed")
	require.Eventually(t, func() bool {
		_, total, err := serverRepo.JobLogs.List(context.Background(), cronsun.JobLogFilter{}, cronsun.LogListOptions{})
		return err == nil && total == 1
	}, 3*time.Second, 10*time.Millisecond, "job log should be batch reported")
	logList, _, err := serverRepo.JobLogs.List(context.Background(), cronsun.JobLogFilter{}, cronsun.LogListOptions{})
	require.NoError(t, err)
	require.Len(t, logList, 1)
	assert.Equal(t, "j2", logList[0].JobID)
	stat, err := serverRepo.Stats.JobStat(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), stat.Total)

	// 心跳经合并 RPC 续期
	alive, err := serverRepo.Nodes.IsAlive(context.Background(), "node1")
	require.NoError(t, err)
	assert.True(t, alive)
}
