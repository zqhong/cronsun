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

var (
	lIDMu sync.RWMutex
	lID   *leaseID
)

func currentLeaseID() *leaseID {
	lIDMu.RLock()
	l := lID
	lIDMu.RUnlock()
	return l
}

func setLeaseID(l *leaseID) {
	lIDMu.Lock()
	lID = l
	lIDMu.Unlock()
}

// 维持 lease 服务
func StartProc() error {
	l := &leaseID{
		ttl:  conf.Get().ProcTTL,
		lk:   new(sync.RWMutex),
		done: make(chan struct{}),
		gen:  1,
	}
	if old := currentLeaseID(); old != nil {
		old.stop()
	}
	l.lk.Lock()
	done, ttl, gen := l.done, l.ttl, l.gen
	l.lk.Unlock()
	setLeaseID(l)

	if ttl == 0 {
		return nil
	}

	err := l.set(gen)
	go l.keepAlive(done, ttl, gen)
	return err
}

func Reload(i any) {
	l := currentLeaseID()
	if l == nil {
		return
	}

	l.lk.Lock()
	newTTL := conf.Get().ProcTTL
	if l.stopped || l.ttl == newTTL {
		l.lk.Unlock()
		return
	}
	if l.done != nil {
		close(l.done)
		l.done = nil
	}
	l.gen++
	gen := l.gen
	l.ttl = newTTL
	l.lease = nil
	var done chan struct{}
	if newTTL > 0 {
		done = make(chan struct{})
		l.done = done
	}
	l.lk.Unlock()

	if newTTL == 0 {
		return
	}

	if err := l.set(gen); err != nil {
		log.Warnf("proc lease id set err: %s", err.Error())
	}
	go l.keepAlive(done, newTTL, gen)
}

func Exit(i any) {
	if l := currentLeaseID(); l != nil {
		l.stop()
	}
}

type leaseID struct {
	ttl     int64
	gen     uint64
	lease   Lease
	lk      *sync.RWMutex
	stopped bool

	done chan struct{}
}

func (l *leaseID) stop() {
	l.lk.Lock()
	if l.done != nil {
		close(l.done)
		l.done = nil
	}
	l.gen++
	l.lease = nil
	l.ttl = 0
	l.stopped = true
	l.lk.Unlock()
}

func (l *leaseID) get() Lease {
	l.lk.RLock()
	defer l.lk.RUnlock()
	if l.ttl == 0 {
		return nil
	}
	return l.lease
}

func (l *leaseID) getFor(gen uint64) Lease {
	l.lk.RLock()
	defer l.lk.RUnlock()
	if l.ttl == 0 || l.gen != gen {
		return nil
	}
	return l.lease
}

func (l *leaseID) current(gen uint64) bool {
	l.lk.RLock()
	defer l.lk.RUnlock()
	return l.ttl > 0 && l.gen == gen
}

func (l *leaseID) set(gen uint64) error {
	l.lk.Lock()
	if l.gen != gen {
		l.lk.Unlock()
		return nil
	}
	ttl := l.ttl
	l.lease = nil
	l.lk.Unlock()

	if ttl == 0 {
		return nil
	}

	coord := DefaultCoordinator()
	if coord == nil {
		return ErrNotInitialized
	}

	lease, err := coord.GrantLease(context.Background(), time.Duration(ttl+2)*time.Second)
	if err != nil {
		return err
	}

	l.lk.Lock()
	if l.gen == gen && l.ttl > 0 {
		l.lease = lease
		l.lk.Unlock()
		return nil
	}
	l.lk.Unlock()
	_ = lease.Revoke(context.Background())
	return nil
}

// HeartbeatInterval 返回租约心跳间隔：TTL 的三分之一，最小 1 秒，
// 使单次心跳丢失仍有足够重试窗口。
func HeartbeatInterval(ttl int64) time.Duration {
	return max(time.Duration(ttl)*time.Second/3, time.Second)
}

func (l *leaseID) keepAlive(done <-chan struct{}, ttl int64, gen uint64) {
	duration := HeartbeatInterval(ttl)
	timer := time.NewTimer(duration)
	defer timer.Stop()
	for {
		select {
		case <-done:
			return
		case <-timer.C:
			if ttl == 0 {
				return
			}
			select {
			case <-done:
				return
			default:
			}

			lease := l.getFor(gen)
			if lease != nil {
				if err := lease.KeepAlive(context.Background()); err == nil {
					timer.Reset(duration)
					continue
				} else { //nolint:revive // 在错误分支保留 err 以便日志输出
					log.Warnf("proc lease keepAlive err: %s, try to reset...", err.Error())
				}
			}

			if !l.current(gen) {
				return
			}
			if err := l.set(gen); err != nil {
				log.Warnf("proc lease id set err: %s, try to reset after %d seconds...", err.Error(), ttl)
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

	var lease Lease
	if l := currentLeaseID(); l != nil {
		lease = l.get()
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

func WatchProcs(ctx context.Context, nid string) (<-chan ProcEvent, error) {
	coord := DefaultCoordinator()
	if coord == nil {
		return nil, ErrNotInitialized
	}
	return coord.WatchProcs(ctx, nid)
}
