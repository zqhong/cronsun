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

var lID *leaseID

// 维持 lease 服务
func StartProc() error {
	lID = &leaseID{
		ttl:  conf.Config.ProcTTL,
		lk:   new(sync.RWMutex),
		done: make(chan struct{}),
	}

	if lID.ttl == 0 {
		return nil
	}

	err := lID.set()
	go lID.keepAlive()
	return err
}

func Reload(i any) {
	if lID == nil || lID.ttl == conf.Config.ProcTTL {
		return
	}

	close(lID.done)
	lID.done, lID.ttl = make(chan struct{}), conf.Config.ProcTTL
	if conf.Config.ProcTTL == 0 {
		return
	}

	if err := lID.set(); err != nil {
		log.Warnf("proc lease id set err: %s", err.Error())
	}
	go lID.keepAlive()
}

func Exit(i any) {
	if lID != nil && lID.done != nil {
		close(lID.done)
	}
}

type leaseID struct {
	ttl   int64
	lease Lease
	lk    *sync.RWMutex

	done chan struct{}
}

func (l *leaseID) get() Lease {
	if l.ttl == 0 {
		return nil
	}

	l.lk.RLock()
	lease := l.lease
	l.lk.RUnlock()
	return lease
}

func (l *leaseID) setLease(lease Lease) {
	l.lk.Lock()
	l.lease = lease
	l.lk.Unlock()
}

func (l *leaseID) set() error {
	l.setLease(nil)

	coord := DefaultCoordinator()
	if coord == nil {
		return ErrNotInitialized
	}

	lease, err := coord.GrantLease(context.Background(), time.Duration(l.ttl+2)*time.Second)
	if err == nil {
		l.setLease(lease)
	}
	return err
}

func (l *leaseID) keepAlive() {
	duration := time.Duration(l.ttl) * time.Second
	timer := time.NewTimer(duration)
	defer timer.Stop()
	for {
		select {
		case <-l.done:
			return
		case <-timer.C:
			if l.ttl == 0 {
				return
			}

			lease := l.get()
			if lease != nil {
				if err := lease.KeepAlive(context.Background()); err == nil {
					timer.Reset(duration)
					continue
				} else { //nolint:revive // 在错误分支保留 err 以便日志输出
					log.Warnf("proc lease keepAlive err: %s, try to reset...", err.Error())
				}
			}

			if err := l.set(); err != nil {
				log.Warnf("proc lease id set err: %s, try to reset after %d seconds...", err.Error(), l.ttl)
			} else {
				log.Infof("proc set lease success")
			}
			timer.Reset(duration)
		}
	}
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
	return conf.Config.Proc + p.NodeID + "/" + p.Group + "/" + p.JobID + "/" + p.ID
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

	var lease Lease
	if lID != nil {
		lease = lID.get()
	}
	return coord.PutProc(context.Background(), p, lease)
}

func (p *Process) del() error {
	if p.hasPut.Load() != 1 {
		return nil
	}

	coord := DefaultCoordinator()
	if coord == nil {
		return ErrNotInitialized
	}
	return coord.DeleteProc(context.Background(), p)
}

func (p *Process) Start() {
	if p == nil {
		return
	}

	if !p.running.CompareAndSwap(0, 1) {
		return
	}

	if conf.Config.ProcReq == 0 {
		if err := p.put(); err != nil {
			log.Warnf("proc put[%s] err: %s", p.Key(), err.Error())
		}
		return
	}

	p.done = make(chan struct{})
	p.wg.Go(func() {
		select {
		case <-p.done:
		case <-time.After(time.Duration(conf.Config.ProcReq) * time.Second):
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

func WatchProcs(ctx context.Context, nid string) (<-chan ProcEvent, error) {
	coord := DefaultCoordinator()
	if coord == nil {
		return nil, ErrNotInitialized
	}
	return coord.WatchProcs(ctx, nid)
}
