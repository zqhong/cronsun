package cronsun

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
)

// HeartbeatInterval 返回租约心跳间隔：TTL 的三分之一，最小 1 秒，
// 使单次心跳丢失仍有足够重试窗口。
func HeartbeatInterval(ttl int64) time.Duration {
	return max(time.Duration(ttl)*time.Second/3, time.Second)
}

// 当前执行中的任务信息
// key: /cronsun/proc/node/group/jobId/pid
// value: 开始执行时间
// key 会自动过期，防止进程意外退出后没有清除相关 key，过期时间可配置
type Process struct {
	// parse from key path
	ID     string `json:"id"` // pid
	JobID  string `json:"jobId"`
	Group  string `json:"group"`
	NodeID string `json:"nodeId"`
	// parse from value
	ProcessVal

	running atomic.Int32
	hasPut  atomic.Int32
	wg      sync.WaitGroup
	done    chan struct{}
}

type ProcessVal struct {
	Time   time.Time `json:"time"`   // 开始执行时间
	Killed bool      `json:"killed"` // 是否强制杀死
}

func GetProcFromKey(key string) (proc *Process, err error) {
	ss := strings.Split(key, "/")
	sslen := len(ss)
	if sslen < 5 {
		err = fmt.Errorf("invalid proc key [%s]", key)
		return
	}

	proc = &Process{
		ID:     ss[sslen-1],
		JobID:  ss[sslen-2],
		Group:  ss[sslen-3],
		NodeID: ss[sslen-4],
	}
	return
}

func (p *Process) Key() string {
	return conf.Get().Proc + p.NodeID + "/" + p.Group + "/" + p.JobID + "/" + p.ID
}

func (p *Process) Val() (string, error) {
	b, err := json.Marshal(&p.ProcessVal)
	if err != nil {
		return "", err
	}

	return string(b), nil
}

// 获取节点正在执行任务的数量
func (j *Job) CountRunning() (int64, error) {
	coord := DefaultCoordinator()
	if coord == nil {
		return 0, ErrNotInitialized
	}
	return coord.CountRunning(context.Background(), j.runOn, j.Group, j.ID)
}

// put 出错也进行 del 操作
// 有可能某种原因，put 命令已经发送到存储层
// 目前已知的 deadline 会出现此情况
func (p *Process) put() (err error) {
	if p.running.Load() != 1 {
		return
	}

	if !p.hasPut.CompareAndSwap(0, 1) {
		return
	}

	coord := DefaultCoordinator()
	if coord == nil {
		return ErrNotInitialized
	}
	ctx, cancel := dbContext()
	defer cancel()
	return coord.PutProc(ctx, p)
}

func (p *Process) del() error {
	if p.hasPut.Load() != 1 {
		return nil
	}

	coord := DefaultCoordinator()
	if coord == nil {
		return ErrNotInitialized
	}
	ctx, cancel := dbContext()
	defer cancel()
	return coord.DeleteProc(ctx, p)
}

func (p *Process) Start() {
	if p == nil {
		return
	}

	if !p.running.CompareAndSwap(0, 1) {
		return
	}

	procReq := conf.Get().ProcReq
	if procReq == 0 {
		if err := p.put(); err != nil {
			log.Warnf("proc put[%s] err: %s", p.Key(), err.Error())
		}
		return
	}

	p.done = make(chan struct{})
	p.wg.Go(func() {
		select {
		case <-p.done:
		case <-time.After(time.Duration(procReq) * time.Second):
			if err := p.put(); err != nil {
				log.Warnf("proc put[%s] err: %s", p.Key(), err.Error())
			}
		}
	})
}

func (p *Process) Stop() {
	if p == nil {
		return
	}

	if !p.running.CompareAndSwap(1, 0) {
		return
	}

	if p.done != nil {
		close(p.done)
	}
	p.wg.Wait()

	if err := p.del(); err != nil {
		log.Warnf("proc del[%s] err: %s", p.Key(), err.Error())
	}
}
