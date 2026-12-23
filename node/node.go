package node

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
	"github.com/shunfei/cronsun/utils"
)

// Node 执行 cron 命令服务的结构体
type Node struct {
	*cronsun.Node
	*cron.Cron

	repo  *cronsun.Repository
	coord cronsun.Coordinator

	// key 为 cmd 的 ID（cmd.GetID），值为 cron 的 entry ID
	// 可通过获取 entry ID，来删除这个 cron 任务
	cronEntryIDIndex map[string]cron.EntryID

	jobs   Jobs // 和结点相关的任务
	groups Groups
	cmds   map[string]*cronsun.Cmd

	link
	// 删除的 job id，用于 group 更新
	delIDs map[string]bool

	ttl      int64
	lease    cronsun.Lease
	done     chan struct{}
	ctx      context.Context //nolint:containedctx // 节点内多个 watcher 共享同一取消信号
	cancel   context.CancelFunc
	stopOnce sync.Once
	aliveWG  sync.WaitGroup

	// mu 保护 jobs/groups/cmds/cronEntryIDIndex/link/delIDs 等内部状态。
	mu sync.RWMutex
}

func (n *Node) repository() *cronsun.Repository {
	if n.repo != nil {
		return n.repo
	}
	return cronsun.DefaultRepository()
}

func (n *Node) coordinator() cronsun.Coordinator {
	if n.coord != nil {
		return n.coord
	}
	return cronsun.DefaultCoordinator()
}

func (n *Node) nodeContext() context.Context {
	if n.ctx != nil {
		return n.ctx
	}
	return context.Background()
}

func NewNode(cfg *conf.Conf) (n *Node, err error) {
	return NewNodeWithServices(cfg, cronsun.DefaultRepository(), cronsun.DefaultCoordinator())
}

// NewNodeWithServices 使用指定的仓储与协调器创建节点，便于测试与替换存储后端。
func NewNodeWithServices(cfg *conf.Conf, repo *cronsun.Repository, coord cronsun.Coordinator) (n *Node, err error) {
	uuid, err := cfg.UUID()
	if err != nil {
		return
	}

	ip, err := utils.LocalIP()
	if err != nil {
		return
	}

	hostname, err := os.Hostname()
	if err != nil {
		hostname = uuid
		err = nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	n = &Node{
		Node: &cronsun.Node{
			ID:       uuid,
			PID:      strconv.Itoa(os.Getpid()),
			PIDFile:  strings.TrimSpace(cfg.PIDFile),
			IP:       ip.String(),
			Hostname: hostname,
		},
		Cron: cron.New(cron.WithSeconds()),

		repo:  repo,
		coord: coord,

		jobs:             make(Jobs, 8),
		groups:           make(Groups),
		cmds:             make(map[string]*cronsun.Cmd),
		cronEntryIDIndex: make(map[string]cron.EntryID),

		link:   newLink(8),
		delIDs: make(map[string]bool, 8),

		ttl:    cfg.TTL,
		done:   make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
	}
	return
}

// 注册到 /cronsun/node/xx
func (n *Node) Register() (err error) {
	pid, err := n.existPresence()
	if err != nil {
		return
	}

	if pid != -1 {
		return fmt.Errorf("node[%s] pid[%d] exist", n.ID, pid)
	}

	return n.set()
}

func (n *Node) existPresence() (int, error) {
	coord := n.coordinator()
	if coord == nil {
		return -1, cronsun.ErrNotInitialized
	}
	pidStr, exists, err := coord.GetNodePresence(n.nodeContext(), n.ID)
	if err != nil {
		return -1, err
	}
	if !exists {
		return -1, nil
	}
	pid, err := strconv.Atoi(pidStr)
	if err != nil {
		if err := coord.DeleteNodePresence(n.nodeContext(), n.ID); err != nil {
			return -1, err
		}
		return -1, nil
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		return -1, err
	}
	if p != nil && p.Signal(syscall.Signal(0)) == nil {
		return pid, nil
	}
	return -1, nil
}

func (n *Node) set() error {
	coord := n.coordinator()
	if coord == nil {
		return cronsun.ErrNotInitialized
	}
	lease, err := coord.GrantLease(n.nodeContext(), time.Duration(n.ttl+2)*time.Second)
	if err != nil {
		return err
	}

	if err = coord.PutNodePresence(n.nodeContext(), n.ID, n.PID, lease); err != nil {
		_ = lease.Revoke(n.nodeContext())
		return err
	}

	n.lease = lease
	n.writePIDFile()

	return nil
}

func (n *Node) writePIDFile() {
	if n.PIDFile == "" {
		return
	}

	filename := "cronnode_pid"
	if !strings.HasSuffix(n.PIDFile, "/") {
		filename = path.Base(n.PIDFile)
	}

	dir := path.Dir(n.PIDFile)
	err := os.MkdirAll(dir, 0o750)
	if err != nil {
		log.Errorf("Failed to write pid file: %s. you can change PIDFile config in base.json", err)
		return
	}

	n.PIDFile = path.Join(dir, filename)
	err = os.WriteFile(n.PIDFile, []byte(n.PID), 0o600)
	if err != nil {
		log.Errorf("Failed to write pid file: %s. you can change PIDFile config in base.json", err)
		return
	}
}

func (n *Node) removePIDFile() {
	if n.PIDFile == "" {
		return
	}

	if err := os.Remove(n.PIDFile); err != nil {
		log.Warnf("Failed to remove pid file: %s", err)
	}
}

func (n *Node) stopped() bool {
	if n.done == nil {
		return false
	}
	select {
	case <-n.done:
		return true
	default:
		return false
	}
}

// 断网掉线重新注册
func (n *Node) keepAlive() {
	duration := cronsun.HeartbeatInterval(n.ttl)
	timer := time.NewTimer(duration)
	defer timer.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-timer.C:
			if n.stopped() {
				return
			}
			if n.lease != nil {
				if err := n.lease.KeepAlive(n.nodeContext()); err == nil {
					timer.Reset(duration)
					continue
				} else { //nolint:revive // 在错误分支保留 err 以便日志输出
					log.Warnf("%s lease keepAlive err: %s, try to reset...", n.String(), err.Error())
					n.lease = nil
				}
			}

			if n.stopped() {
				return
			}
			if err := n.set(); err != nil {
				log.Warnf("%s set lease err: %s, try to reset after %d seconds...", n.String(), err.Error(), n.ttl)
			} else {
				log.Infof("%s set lease success", n.String())
			}
			timer.Reset(duration)
		}
	}
}

func (n *Node) loadJobs() (err error) {
	repo := n.repository()
	if repo == nil || repo.Groups == nil || repo.Jobs == nil {
		return cronsun.ErrNotInitialized
	}

	groupList, err := repo.Groups.List(n.nodeContext())
	if err != nil {
		return
	}
	n.groups = make(Groups, len(groupList))
	for _, g := range groupList {
		n.groups[g.ID] = g
	}

	jobs, err := repo.Jobs.List(n.nodeContext(), "")
	if err != nil {
		return
	}

	for _, job := range jobs {
		if err := job.Valid(); err != nil {
			log.Warnf("job[%s/%s] is invalid: %s", job.Group, job.ID, err.Error())
			continue
		}
		job.Normalize()
		job.Init(n.ID, n.Hostname, n.IP)
		n.addJob(job, false)
	}

	return nil
}

func (n *Node) addJob(job *cronsun.Job, notice bool) {
	delete(n.delIDs, job.ID)
	n.link.addJob(job)

	if job.IsRunOn(n.ID, n.groups) {
		n.jobs[job.ID] = job
	}

	cmds := job.Cmds(n.ID, n.groups)
	if len(cmds) == 0 {
		return
	}

	for _, cmd := range cmds {
		n.addCmd(cmd, notice)
	}
}

func (n *Node) delJob(id string) {
	n.delIDs[id] = true
	if job, ok := n.jobs[id]; ok {
		delete(n.jobs, id)
		n.delCmdsForJob(id)
		n.link.delJob(job)
	}
	// 清理任务未在本节点执行时遗留的链接，避免分组变更时出现脏数据。
	n.delJobID(id)
}

func (n *Node) delCmdsForJob(id string) {
	var stale []*cronsun.Cmd
	for _, cmd := range n.cmds {
		if cmd.Job != nil && cmd.Job.ID == id {
			stale = append(stale, cmd)
		}
	}
	for _, cmd := range stale {
		n.delCmd(cmd)
	}
}

func (n *Node) removeJobRuntime(id string, job *cronsun.Job) {
	delete(n.jobs, id)
	n.delCmdsForJob(id)
	if job != nil {
		n.link.delJob(job)
	}
}

func (n *Node) modJob(job *cronsun.Job) {
	delete(n.delIDs, job.ID)
	oJob, ok := n.jobs[job.ID]
	// 之前此任务没有在当前结点执行，直接增加任务
	if !ok {
		n.addJob(job, true)
		return
	}

	n.link.delJob(oJob)
	prevCmds := oJob.Cmds(n.ID, n.groups)

	job.Count = oJob.Count
	oJob.ReplaceConfig(job)
	cmds := oJob.Cmds(n.ID, n.groups)

	for id, cmd := range cmds {
		n.modCmd(cmd, true)
		delete(prevCmds, id)
	}

	for _, cmd := range prevCmds {
		n.delCmd(cmd)
	}

	n.link.addJob(oJob)
}

func (n *Node) addCmd(cmd *cronsun.Cmd, notice bool) {
	cmdID := cmd.GetID()

	// 检查命令是否已存在，防止重复添加
	if _, exists := n.cmds[cmdID]; exists {
		log.Warnf("命令 ID %s 已存在，跳过添加", cmdID)
		return
	}

	cronEntryID := n.Schedule(cmd.Schedule, cmd)

	// 添加到内部映射中
	n.cronEntryIDIndex[cmdID] = cronEntryID
	n.cmds[cmdID] = cmd

	if notice {
		log.Infof("job[%s] group[%s] rule[%s] timer[%s] has added", cmd.Job.ID, cmd.Group, cmd.JobRule.ID, cmd.Timer)
	}
}

// modCmd 修改节点中的命令信息
func (n *Node) modCmd(cmd *cronsun.Cmd, notice bool) {
	cmdID := cmd.GetID()

	// 检查节点的命令映射中是否已存在该命令ID
	c, ok := n.cmds[cmd.GetID()]
	if !ok {
		// 如果不存在，则调用addCmd函数添加新命令
		n.addCmd(cmd, notice)
		return
	}

	cronsun.LockJobRuntime()
	oldSchedule := c.Timer
	*c = *cmd
	timerChanged := c.Timer != oldSchedule
	schedule := c.Schedule
	cronsun.UnlockJobRuntime()

	// 只有节点的执行时间改变，才更新 cron
	if timerChanged {
		cronEntryID := n.cronEntryIDIndex[cmdID]

		// 更新 cron 调度规则
		n.Remove(cronEntryID)
		newCronEntryID := n.Schedule(schedule, c)
		n.cronEntryIDIndex[cmdID] = newCronEntryID
	}

	if notice {
		log.Infof("job[%s] group[%s] rule[%s] timer[%s] has updated", c.Job.ID, c.Group, c.JobRule.ID, c.Timer)
	}
}

// delCmd 删除一个命令（cmd）和其相关的定时任务（cron）。
func (n *Node) delCmd(cmd *cronsun.Cmd) {
	cmdID := cmd.GetID()
	if _, ok := n.cmds[cmdID]; !ok {
		log.Warnf("cmd with ID %s does not exist", cmdID)
		return
	}

	delete(n.cmds, cmdID)

	cronEntryID, ok := n.cronEntryIDIndex[cmdID]
	if !ok {
		log.Warnf("cron entry ID for cmd %s does not exist", cmdID)
		return
	}

	n.Remove(cronEntryID)

	delete(n.cronEntryIDIndex, cmdID)

	log.Infof("job[%s] group[%s] rule[%s] timer[%s] has deleted",
		cmd.Job.ID, cmd.Group, cmd.JobRule.ID, cmd.Timer)
}

func (n *Node) addGroup(g *cronsun.Group) {
	n.groups[g.ID] = g
}

func (n *Node) delGroup(id string) {
	// delete job first
	defer n.link.delGroup(id)

	jobLinks := n.link[id]
	if len(jobLinks) == 0 {
		delete(n.groups, id)
		return
	}

	prevGroups := maps.Clone(n.groups)
	delete(n.groups, id)

	for jID := range jobLinks {
		job, ok := n.jobs[jID]
		// 之前此任务没有在当前结点执行
		if !ok {
			continue
		}

		prevCmds := job.Cmds(n.ID, prevGroups)
		cmds := job.Cmds(n.ID, n.groups)
		for cmdID := range cmds {
			delete(prevCmds, cmdID)
		}

		for _, cmd := range prevCmds {
			n.delCmd(cmd)
		}
	}
}

func (n *Node) modGroup(g *cronsun.Group) {
	oGroup, ok := n.groups[g.ID]
	if !ok {
		n.addGroup(g)
		return
	}

	// 都包含/都不包含当前节点，对当前节点任务无影响
	if (oGroup.Included(n.ID) && g.Included(n.ID)) || (!oGroup.Included(n.ID) && !g.Included(n.ID)) {
		*oGroup = *g
		return
	}

	// 增加当前节点
	if !oGroup.Included(n.ID) && g.Included(n.ID) {
		n.groupAddNode(g)
		return
	}

	// 移除当前节点
	n.groupRmNode(g, oGroup)
}

func (n *Node) delGroupJob(gid, jid string) {
	n.link.delGroupJob(gid, jid)
	if !n.hasJob(jid) {
		delete(n.delIDs, jid)
	}
}

func (n *Node) groupAddNode(g *cronsun.Group) {
	n.groups[g.ID] = g
	jls := n.link[g.ID]
	if len(jls) == 0 {
		return
	}

	var err error
	for jid, jl := range jls {
		job, ok := n.jobs[jid]
		if !ok {
			// job 已删除
			if n.delIDs[jid] {
				n.delGroupJob(g.ID, jid)
				continue
			}

			if job, err = n.repository().Jobs.Get(n.nodeContext(), jl.gname, jid); err != nil {
				log.Warnf("get job[%s][%s] err: %s", jl.gname, jid, err.Error())
				n.delGroupJob(g.ID, jid)
				continue
			}

			if err = job.Valid(); err != nil {
				log.Warnf("invalid job[%s][%s]: %s", jl.gname, jid, err.Error())
				n.delGroupJob(g.ID, jid)
				continue
			}

			job.Normalize()
			delete(n.delIDs, jid)
			job.Init(n.ID, n.Hostname, n.IP)
			n.jobs[jid] = job
		}

		cmds := job.Cmds(n.ID, n.groups)
		for _, cmd := range cmds {
			n.addCmd(cmd, true)
		}
	}
}

func (n *Node) groupRmNode(g, og *cronsun.Group) {
	jls := n.link[g.ID]
	if len(jls) == 0 {
		n.groups[g.ID] = g
		return
	}

	for jid := range jls {
		job, ok := n.jobs[jid]
		// 之前此任务没有在当前结点执行
		if !ok {
			n.delGroupJob(g.ID, jid)
			continue
		}

		n.groups[og.ID] = og
		prevCmds := job.Cmds(n.ID, n.groups)
		n.groups[g.ID] = g
		cmds := job.Cmds(n.ID, n.groups)

		for id, cmd := range cmds {
			n.addCmd(cmd, true)
			delete(prevCmds, id)
		}

		for _, cmd := range prevCmds {
			n.delCmd(cmd)
		}
	}

	n.groups[g.ID] = g
}

func parseKillPID(id string) (int, error) {
	pid, err := strconv.Atoi(id)
	if err != nil || pid <= 1 {
		return 0, fmt.Errorf("invalid pid %q", id)
	}
	return pid, nil
}

func (n *Node) KillExcutingProc(process *cronsun.Process) {
	if process == nil {
		return
	}
	pid, err := parseKillPID(process.ID)
	if err != nil {
		log.Warnf("refuse to kill process: %s", err.Error())
		return
	}
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil {
		log.Warnf("process:[%d] force kill failed, error:[%s]\n", pid, err)
		return
	}
}

type nodeWatchers struct {
	jobs   <-chan cronsun.JobEvent
	procs  <-chan cronsun.ProcEvent
	groups <-chan cronsun.GroupEvent
	once   <-chan cronsun.OnceEvent
	csctl  <-chan cronsun.CsctlEvent
}

// openWatchers 在加载全量任务前建立各监听通道并记录起始 revision，
// 之后加载全量数据再消费事件，避免启动窗口内变更丢失。
func (n *Node) openWatchers() *nodeWatchers {
	coord := n.coordinator()
	if coord == nil {
		log.Warnf("open watchers err: %s", cronsun.ErrNotInitialized.Error())
		return &nodeWatchers{}
	}
	w := &nodeWatchers{}
	var err error
	if w.jobs, err = coord.WatchJobs(n.nodeContext()); err != nil {
		log.Warnf("watch jobs err: %s", err.Error())
	}
	if w.procs, err = coord.WatchProcs(n.nodeContext(), n.ID); err != nil {
		log.Warnf("watch procs err: %s", err.Error())
	}
	if w.groups, err = coord.WatchGroups(n.nodeContext()); err != nil {
		log.Warnf("watch groups err: %s", err.Error())
	}
	if w.once, err = coord.WatchOnce(n.nodeContext()); err != nil {
		log.Warnf("watch once err: %s", err.Error())
	}
	if w.csctl, err = coord.WatchCsctl(n.nodeContext()); err != nil {
		log.Warnf("watch csctl err: %s", err.Error())
	}
	return w
}

func (n *Node) startWatchers(w *nodeWatchers) {
	if w == nil {
		return
	}
	if w.jobs != nil {
		go n.consumeJobs(w.jobs)
	}
	if w.procs != nil {
		go n.consumeProcs(w.procs)
	}
	if w.groups != nil {
		go n.consumeGroups(w.groups)
	}
	if w.once != nil {
		go n.consumeOnce(w.once)
	}
	if w.csctl != nil {
		go n.consumeCsctl(w.csctl)
	}
}

func (n *Node) watchJobs() {
	coord := n.coordinator()
	if coord == nil {
		log.Warnf("watch jobs err: %s", cronsun.ErrNotInitialized.Error())
		return
	}
	rch, err := coord.WatchJobs(n.nodeContext())
	if err != nil {
		log.Warnf("watch jobs err: %s", err.Error())
		return
	}
	n.consumeJobs(rch)
}

func (n *Node) consumeJobs(rch <-chan cronsun.JobEvent) {
	for ev := range rch {
		switch ev.Type {
		case cronsun.EventCreate:
			if ev.Job == nil {
				continue
			}
			ev.Job.Init(n.ID, n.Hostname, n.IP)
			n.mu.Lock()
			if _, exists := n.jobs[ev.Job.ID]; exists {
				// 启动加载与事件重放可能重复投递同一任务，按更新处理以复用并发计数。
				n.modJob(ev.Job)
			} else {
				n.addJob(ev.Job, true)
			}
			n.mu.Unlock()
		case cronsun.EventModify:
			if ev.Job == nil {
				continue
			}
			ev.Job.Init(n.ID, n.Hostname, n.IP)
			n.mu.Lock()
			n.modJob(ev.Job)
			n.mu.Unlock()
		case cronsun.EventDelete:
			n.mu.Lock()
			n.delJob(ev.ID)
			n.mu.Unlock()
		default:
			log.Warnf("unknown event type[%v] for job[%s]", ev.Type, ev.ID)
		}
	}
}

func (n *Node) consumeProcs(rch <-chan cronsun.ProcEvent) {
	for ev := range rch {
		if ev.Process == nil {
			continue
		}
		if ev.Type == cronsun.EventDelete {
			continue
		}
		if ev.Process.Killed {
			n.KillExcutingProc(ev.Process)
		}
	}
}

func (n *Node) watchGroups() {
	coord := n.coordinator()
	if coord == nil {
		log.Warnf("watch groups err: %s", cronsun.ErrNotInitialized.Error())
		return
	}
	rch, err := coord.WatchGroups(n.nodeContext())
	if err != nil {
		log.Warnf("watch groups err: %s", err.Error())
		return
	}
	n.consumeGroups(rch)
}

func (n *Node) consumeGroups(rch <-chan cronsun.GroupEvent) {
	for ev := range rch {
		switch ev.Type {
		case cronsun.EventCreate:
			if ev.Group == nil {
				continue
			}
			n.mu.Lock()
			n.addGroup(ev.Group)
			n.mu.Unlock()
		case cronsun.EventModify:
			if ev.Group == nil {
				continue
			}
			n.mu.Lock()
			n.modGroup(ev.Group)
			n.mu.Unlock()
		case cronsun.EventDelete:
			n.mu.Lock()
			n.delGroup(ev.ID)
			n.mu.Unlock()
		default:
			log.Warnf("unknown event type[%v] for group[%s]", ev.Type, ev.ID)
		}
	}
}

func (n *Node) consumeOnce(rch <-chan cronsun.OnceEvent) {
	for ev := range rch {
		if ev.NodeID != "" && ev.NodeID != n.ID {
			continue
		}

		n.mu.RLock()
		job, ok := n.jobs[ev.JobID]
		runnable := ok && job.IsRunOn(n.ID, n.groups)
		n.mu.RUnlock()
		if !runnable {
			continue
		}

		go job.RunWithRecovery()
	}
}

func (n *Node) watchCsctl() {
	coord := n.coordinator()
	if coord == nil {
		log.Warnf("watch csctl err: %s", cronsun.ErrNotInitialized.Error())
		return
	}
	rch, err := coord.WatchCsctl(n.nodeContext())
	if err != nil {
		log.Warnf("watch csctl err: %s", err.Error())
		return
	}
	n.consumeCsctl(rch)
}

func (n *Node) consumeCsctl(rch <-chan cronsun.CsctlEvent) {
	for ev := range rch {
		if ev.Cmd == nil {
			continue
		}
		_ = n.executCsctl(ev.Cmd)
	}
}

var (
	nodeReconcileInterval = 60 * time.Second
	nodeStopTimeout       = 30 * time.Second
)

func (n *Node) reconcileLoop() {
	ticker := time.NewTicker(nodeReconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-n.nodeContext().Done():
			return
		case <-ticker.C:
			if err := n.reconcile(); err != nil {
				log.Warnf("%s reconcile err: %s", n.String(), err.Error())
			}
		}
	}
}

// reconcile 以数据库为准全量对账本节点的分组、任务与定时命令，
// 修复 watcher 漏事件或事件过期后内存调度表与存储不一致的问题。
func (n *Node) reconcile() error {
	repo := n.repository()
	if repo == nil || repo.Groups == nil || repo.Jobs == nil {
		return cronsun.ErrNotInitialized
	}

	// 持锁读取并应用快照，避免与 watcher 事件交错导致旧快照覆盖新状态；
	// 期间 watcher 事件在通道中排队，释放锁后按顺序应用。
	n.mu.Lock()
	defer n.mu.Unlock()

	groupList, err := repo.Groups.List(n.nodeContext())
	if err != nil {
		return err
	}
	rawJobs, err := repo.Jobs.List(n.nodeContext(), "")
	if err != nil {
		return err
	}

	desiredGroups := make(map[string]*cronsun.Group, len(groupList))
	for _, g := range groupList {
		if g != nil {
			desiredGroups[g.ID] = g
		}
	}
	desiredJobs := make(map[string]*cronsun.Job, len(rawJobs))
	for _, job := range rawJobs {
		if job == nil {
			continue
		}
		if err := job.Valid(); err != nil {
			log.Warnf("job[%s/%s] is invalid: %s", job.Group, job.ID, err.Error())
			continue
		}
		job.Normalize()
		desiredJobs[job.ID] = job
	}

	// 1. 同步分组
	for id := range n.groups {
		if _, ok := desiredGroups[id]; !ok {
			n.delGroup(id)
		}
	}
	for id, g := range desiredGroups {
		old, ok := n.groups[id]
		if !ok {
			n.groupAddNode(g)
			continue
		}
		if old.Version != g.Version || !sameGroup(old, g) {
			n.modGroup(g)
		}
	}

	// 2. 移除本地已删除或不再调度到本节点的任务
	for id, existing := range n.jobs {
		job, ok := desiredJobs[id]
		if !ok {
			n.delJob(id)
			continue
		}
		if !job.IsRunOn(n.ID, n.groups) {
			n.removeJobRuntime(id, existing)
		}
	}

	// 3. 补齐新增或版本变化的任务
	for id, job := range desiredJobs {
		if existing, ok := n.jobs[id]; ok {
			if !job.IsRunOn(n.ID, n.groups) {
				continue
			}
			if existing.Version == job.Version {
				continue
			}
			job.Init(n.ID, n.Hostname, n.IP)
			n.modJob(job)
			continue
		}
		job.Init(n.ID, n.Hostname, n.IP)
		n.addJob(job, false)
	}

	// 4. 以全量任务重建分组链接，清理陈旧条目
	rebuilt := newLink(len(desiredJobs))
	for _, job := range desiredJobs {
		rebuilt.addJob(job)
	}
	n.link = rebuilt
	return nil
}

func sameGroup(a, b *cronsun.Group) bool {
	return a.ID == b.ID && a.Name == b.Name && slices.Equal(a.NodeIDs, b.NodeIDs)
}

// Run 启动服务
func (n *Node) Run() (err error) {
	n.aliveWG.Go(n.keepAlive)
	defer func() {
		if err != nil {
			n.Stop(nil)
		}
	}()

	// 先建立 watcher 记录起始 revision，再加载全量数据，最后消费期间累积的事件。
	watchers := n.openWatchers()

	if err = n.loadJobs(); err != nil {
		return
	}

	n.Start()

	n.startWatchers(watchers)

	n.Alived, n.Version, n.UpTime = true, cronsun.Version, time.Now()
	n.syncNode()
	n.aliveWG.Go(n.reconcileLoop)
	return
}

// 停止服务
func (n *Node) Stop(i any) {
	n.stopOnce.Do(func() {
		// 先停止调度新任务，并在有限时间内等待已启动的任务收尾。
		if n.Cron != nil {
			stopCtx := n.Cron.Stop()
			select {
			case <-stopCtx.Done():
			case <-time.After(nodeStopTimeout):
				log.Warnf("%s stop timeout after %s, running jobs remain", n.String(), nodeStopTimeout)
			}
		}

		n.Alived, n.DownTime = false, time.Now()
		n.syncNode()

		if n.done != nil {
			close(n.done)
		}
		if n.cancel != nil {
			n.cancel()
		}
		// 等待 keepAlive 与对账协程退出，避免停止过程中被重新写回在线状态。
		n.aliveWG.Wait()

		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if coord := n.coordinator(); coord != nil {
			_ = coord.DeleteNodePresence(cleanupCtx, n.ID)
		}
		n.removePIDFile()
	})
}
