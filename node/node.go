package node

import (
	"context"
	"encoding/json"
	"errors"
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
	done     chan struct{}
	loopDone chan struct{}
	ctx      context.Context //nolint:containedctx // 节点内多个后台循环共享同一取消信号
	cancel   context.CancelFunc
	stopOnce sync.Once
	aliveWG  sync.WaitGroup
	loopWG   sync.WaitGroup

	onceMu   sync.Mutex
	stopping bool
	onceWG   sync.WaitGroup

	// metaMu 保护 Node 元数据与 ExpireAt 的并发读写。
	metaMu sync.Mutex

	// 以下字段仅由各自的轮询循环读写。
	instrCursor    int64
	instrReady     bool
	killedProcs    map[string]bool
	configRev      int64
	configRevKnown bool

	// 控制面推送触发信号（容量 1，事件可合并）。
	reconcileCh chan struct{}
	instrCh     chan struct{}
	procCh      chan struct{}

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

		link:        newLink(8),
		delIDs:      make(map[string]bool, 8),
		killedProcs: make(map[string]bool),

		ttl:         cfg.TTL,
		done:        make(chan struct{}),
		loopDone:    make(chan struct{}),
		ctx:         ctx,
		cancel:      cancel,
		reconcileCh: make(chan struct{}, 1),
		instrCh:     make(chan struct{}, 1),
		procCh:      make(chan struct{}, 1),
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

const nodeDBTimeout = 5 * time.Second

// dbContext 为节点侧单次数据库调用附加超时，避免慢查询阻塞对账/心跳/指令轮询。
func (n *Node) dbContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(n.nodeContext(), nodeDBTimeout)
}

func (n *Node) existPresence() (int, error) {
	repo := n.repository()
	if repo == nil || repo.Nodes == nil {
		return -1, cronsun.ErrNotInitialized
	}
	ctx, cancel := n.dbContext()
	defer cancel()
	node, err := repo.Nodes.Get(ctx, n.ID)
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			return -1, nil
		}
		return -1, err
	}
	alive, err := repo.Nodes.IsAlive(ctx, n.ID)
	if err != nil {
		return -1, err
	}
	if !alive {
		return -1, nil
	}
	if node.IP != "" && n.IP != "" && node.IP != n.IP || node.Hostname != "" && n.Hostname != "" && node.Hostname != n.Hostname {
		log.Warnf("node[%s] 可能被多台机器共享 UUIDFile：记录为 ip=%s hostname=%s，当前为 ip=%s hostname=%s",
			n.ID, node.IP, node.Hostname, n.IP, n.Hostname)
	}
	pid, err := strconv.Atoi(node.PID)
	if err != nil {
		return -1, nil // 历史脏 PID 视为未注册
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		return -1, nil // 无法查询本机进程时视为未注册
	}
	if p != nil && p.Signal(syscall.Signal(0)) == nil {
		return pid, nil
	}
	return -1, nil
}

func (n *Node) set() error {
	repo := n.repository()
	if repo == nil || repo.Nodes == nil {
		return cronsun.ErrNotInitialized
	}
	lease := n.lease()
	n.metaMu.Lock()
	// 本地 ExpireAt 仅作展示参考，真正的过期时间由存储层按数据库时间计算。
	n.ExpireAt = time.Now().UTC().Add(lease)
	cp := *n.Node
	n.metaMu.Unlock()
	ctx, cancel := n.dbContext()
	defer cancel()
	if err := repo.Nodes.Upsert(ctx, &cp); err != nil {
		return err
	}
	if _, err := repo.Nodes.Touch(ctx, n.ID, lease); err != nil {
		return err
	}
	n.writePIDFile()
	return nil
}

// lease 返回节点心跳租约时长；额外预留 2 秒宽限，避免心跳抖动导致误判离线。
func (n *Node) lease() time.Duration {
	return time.Duration(n.ttl+2) * time.Second
}

func (n *Node) writePIDFile() {
	n.metaMu.Lock()
	defer n.metaMu.Unlock()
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
	n.metaMu.Lock()
	pidFile := n.PIDFile
	n.metaMu.Unlock()
	if pidFile == "" {
		return
	}

	if err := os.Remove(pidFile); err != nil {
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

// 节点心跳：刷新 nodes.expire_at、同步刷新本节点执行中任务的过期时间；
// 记录不存在或更新失败时重新注册。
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
			ok := false
			repo := n.repository()
			if repo != nil && repo.Nodes != nil {
				lease := n.lease()
				ctx, cancel := n.dbContext()
				var (
					touched bool
					err     error
				)
				if hb, canMerge := repo.Nodes.(cronsun.NodeHeartbeater); canMerge {
					// 控制面 RPC 客户端支持将续期与刷新执行中任务合并为一次调用。
					touched, err = hb.Heartbeat(ctx, n.ID, lease)
				} else {
					touched, err = repo.Nodes.Touch(ctx, n.ID, lease)
					if err == nil && touched {
						if coord := n.coordinator(); coord != nil {
							if refreshErr := coord.RefreshProcs(ctx, n.ID); refreshErr != nil {
								log.Warnf("%s refresh procs err: %s", n.String(), refreshErr.Error())
							}
						}
					}
				}
				if err != nil {
					log.Warnf("%s touch node err: %s, try to reset...", n.String(), err.Error())
				} else if touched {
					n.metaMu.Lock()
					n.ExpireAt = time.Now().UTC().Add(lease)
					n.metaMu.Unlock()
					ok = true
				}
				cancel()
			}
			if ok {
				timer.Reset(duration)
				continue
			}

			if n.stopped() {
				return
			}
			if err := n.set(); err != nil {
				log.Warnf("%s set presence err: %s, try to reset after %d seconds...", n.String(), err.Error(), n.ttl)
			} else {
				log.Infof("%s set presence success", n.String())
			}
			timer.Reset(duration)
		}
	}
}

func (n *Node) addJob(job *cronsun.Job, notice bool) {
	key := jobRuntimeKey(job)
	delete(n.delIDs, key)
	n.link.addJob(job)

	if job.IsRunOn(n.ID, n.groups) {
		n.jobs[key] = job
	}

	cmds := job.Cmds(n.ID, n.groups)
	if len(cmds) == 0 {
		return
	}

	for _, cmd := range cmds {
		n.addCmd(cmd, notice)
	}
}

func (n *Node) delJob(key string) {
	n.delIDs[key] = true
	if job, ok := n.jobs[key]; ok {
		delete(n.jobs, key)
		n.delCmdsForJob(key)
		n.link.delJob(job)
	}
	// 清理任务未在本节点执行时遗留的链接，避免分组变更时出现脏数据。
	n.delJobID(key)
}

func (n *Node) delCmdsForJob(key string) {
	var stale []*cronsun.Cmd
	for _, cmd := range n.cmds {
		if cmd.Job != nil && jobRuntimeKey(cmd.Job) == key {
			stale = append(stale, cmd)
		}
	}
	for _, cmd := range stale {
		n.delCmd(cmd)
	}
}

func (n *Node) removeJobRuntime(key string, job *cronsun.Job) {
	delete(n.jobs, key)
	n.delCmdsForJob(key)
	if job != nil {
		n.link.delJob(job)
	}
}

func (n *Node) modJob(job *cronsun.Job) {
	key := jobRuntimeKey(job)
	delete(n.delIDs, key)
	oJob, ok := n.jobs[key]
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
	n.modGroupWithJobs(g, nil)
}

// modGroupWithJobs 在 reconcile 中优先使用本轮对账快照解析新增到本节点的任务，
// 避免持锁期间再次访问数据库。
func (n *Node) modGroupWithJobs(g *cronsun.Group, desiredJobs map[string]*cronsun.Job) {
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
		n.groupAddNodeWithJobs(g, desiredJobs)
		return
	}

	// 移除当前节点
	n.groupRmNode(g, oGroup)
}

func (n *Node) delGroupJob(gid, jkey string) {
	n.link.delGroupJob(gid, jkey)
	if !n.hasJob(jkey) {
		delete(n.delIDs, jkey)
	}
}

func (n *Node) groupAddNode(g *cronsun.Group) {
	n.groupAddNodeWithJobs(g, nil)
}

// groupAddNodeWithJobs 处理节点加入分组后需要补建的命令。
// desiredJobs 非 nil 时只从快照中取任务，不访问数据库；nil 时保留旧调用方的查询回退。
func (n *Node) groupAddNodeWithJobs(g *cronsun.Group, desiredJobs map[string]*cronsun.Job) {
	if g == nil {
		return
	}
	n.groups[g.ID] = g
	jls := n.link[g.ID]
	if len(jls) == 0 {
		return
	}

	var err error
	for jkey, jl := range jls {
		job, ok := n.jobs[jkey]
		if !ok {
			// job 已删除
			if n.delIDs[jkey] {
				n.delGroupJob(g.ID, jkey)
				continue
			}

			if desiredJobs != nil {
				snap, found := desiredJobs[jkey]
				if !found {
					n.delGroupJob(g.ID, jkey)
					continue
				}
				if err = snap.Valid(); err != nil {
					log.Warnf("invalid job[%s][%s]: %s", jl.gname, jl.jobID, err.Error())
					n.delGroupJob(g.ID, jkey)
					continue
				}
				snap.Normalize()
				job = snap
			} else {
				repo := n.repository()
				if repo == nil || repo.Jobs == nil {
					log.Warnf("get job[%s][%s] err: %s", jl.gname, jl.jobID, cronsun.ErrNotInitialized.Error())
					n.delGroupJob(g.ID, jkey)
					continue
				}
				ctx, cancel := n.dbContext()
				job, err = repo.Jobs.Get(ctx, jl.gname, jl.jobID)
				cancel()
				if err != nil {
					log.Warnf("get job[%s][%s] err: %s", jl.gname, jl.jobID, err.Error())
					n.delGroupJob(g.ID, jkey)
					continue
				}

				if err = job.Valid(); err != nil {
					log.Warnf("invalid job[%s][%s]: %s", jl.gname, jl.jobID, err.Error())
					n.delGroupJob(g.ID, jkey)
					continue
				}

				job.Normalize()
			}

			delete(n.delIDs, jkey)
			job.Init(n.ID, n.Hostname, n.IP)
			n.jobs[jkey] = job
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

	for jkey := range jls {
		job, ok := n.jobs[jkey]
		// 之前此任务没有在当前结点执行
		if !ok {
			n.delGroupJob(g.ID, jkey)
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

var (
	// 以下轮询间隔作为控制面推送不可用时的兜底；正常情况下由 SSE 事件即时唤醒。
	nodeReconcileInterval       = 15 * time.Second
	nodeInstructionPollInterval = 10 * time.Second
	nodeProcPollInterval        = 10 * time.Second
	nodeStopTimeout             = 30 * time.Second
)

// instructionLoop 轮询 instructions 表中的 once / csctl 指令。
func (n *Node) instructionLoop() {
	ticker := time.NewTicker(nodeInstructionPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-n.loopDone:
			return
		case <-n.nodeContext().Done():
			return
		case <-n.instrCh:
			n.pollInstructions()
		case <-ticker.C:
			n.pollInstructions()
		}
	}
}

func (n *Node) pollInstructions() {
	coord := n.coordinator()
	if coord == nil {
		log.Warnf("%s poll instructions err: %s", n.String(), cronsun.ErrNotInitialized.Error())
		return
	}
	if !n.instrReady {
		ctx, cancel := n.dbContext()
		id, err := coord.LatestInstructionID(ctx)
		cancel()
		if err != nil {
			log.Warnf("%s get instruction cursor err: %s", n.String(), err.Error())
			return
		}
		n.instrCursor = id
		n.instrReady = true
		return
	}
	for {
		ctx, cancel := n.dbContext()
		list, err := coord.PollInstructions(ctx, n.instrCursor, 200)
		cancel()
		if err != nil {
			log.Warnf("%s poll instructions err: %s", n.String(), err.Error())
			return
		}
		if len(list) == 0 {
			return
		}
		for _, ins := range list {
			n.instrCursor = ins.ID
			n.handleInstruction(ins)
		}
		if len(list) < 200 {
			return
		}
	}
}

func (n *Node) handleInstruction(ins cronsun.Instruction) {
	switch ins.Kind {
	case cronsun.InstructionOnce:
		ev := cronsun.OnceEvent{}
		if err := json.Unmarshal([]byte(ins.Payload), &ev); err != nil {
			log.Warnf("%s invalid once event[%d]: %s", n.String(), ins.ID, err.Error())
			return
		}
		n.handleOnce(ev)
	case cronsun.InstructionCsctl:
		cmd := &cronsun.CsctlCmd{}
		if err := json.Unmarshal([]byte(ins.Payload), cmd); err != nil {
			log.Warnf("%s invalid csctl command[%d]: %s", n.String(), ins.ID, err.Error())
			return
		}
		_ = n.executCsctl(cmd)
	}
}

func (n *Node) handleOnce(ev cronsun.OnceEvent) {
	if ev.NodeID != "" && ev.NodeID != n.ID {
		return
	}

	key := jobKey(ev.Group, ev.JobID)
	n.mu.RLock()
	job, ok := n.jobs[key]
	if !ok && ev.Group == "" {
		for _, candidate := range n.jobs {
			if candidate.ID == ev.JobID {
				job, ok = candidate, true
				break
			}
		}
	}
	runnable := ok && job.IsRunOn(n.ID, n.groups)
	n.mu.RUnlock()
	if !runnable {
		return
	}

	n.onceMu.Lock()
	if n.stopping {
		n.onceMu.Unlock()
		return
	}
	n.onceWG.Add(1)
	n.onceMu.Unlock()
	go func() {
		defer n.onceWG.Done()
		job.RunWithRecovery()
	}()
}

// procLoop 轮询本节点执行中任务，发现标记为 Killed 的进程后终止它。
func (n *Node) procLoop() {
	ticker := time.NewTicker(nodeProcPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-n.loopDone:
			return
		case <-n.nodeContext().Done():
			return
		case <-n.procCh:
			n.pollKilledProcs()
		case <-ticker.C:
			n.pollKilledProcs()
		}
	}
}

func (n *Node) pollKilledProcs() {
	coord := n.coordinator()
	if coord == nil {
		return
	}
	ctx, cancel := n.dbContext()
	procs, err := coord.ListProcs(ctx, n.ID)
	cancel()
	if err != nil {
		log.Warnf("%s list procs err: %s", n.String(), err.Error())
		return
	}
	if n.killedProcs == nil {
		n.killedProcs = make(map[string]bool)
	}
	current := make(map[string]struct{}, len(procs))
	for _, p := range procs {
		if p == nil {
			continue
		}
		key := p.NodeID + "/" + p.Group + "/" + p.JobID + "/" + p.ID
		current[key] = struct{}{}
		if !p.Killed || n.killedProcs[key] {
			continue
		}
		n.killedProcs[key] = true
		n.KillExcutingProc(p)
	}
	for key := range n.killedProcs {
		if _, ok := current[key]; !ok {
			delete(n.killedProcs, key)
		}
	}
}

func (n *Node) runReconcile() {
	start := time.Now()
	reconcileErr := n.reconcile()
	cronsun.RecordReconcile(time.Since(start), reconcileErr)
	if reconcileErr != nil {
		log.Warnf("%s reconcile err: %s", n.String(), reconcileErr.Error())
	}
}

func (n *Node) reconcileLoop() {
	ticker := time.NewTicker(nodeReconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-n.loopDone:
			return
		case <-n.nodeContext().Done():
			return
		case <-n.reconcileCh:
			n.runReconcile()
		case <-ticker.C:
			n.runReconcile()
		}
	}
}

func (n *Node) eventWatcher() cronsun.EventWatcher {
	repo := n.repository()
	if repo == nil {
		return nil
	}
	return repo.Events
}

func (n *Node) signalEvent(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

// handleEvent 把控制面推送的轻量事件转换为对应后台循环的唤醒信号。
func (n *Node) handleEvent(ev cronsun.Event) {
	switch ev.Type {
	case cronsun.EventConfigChanged:
		n.signalEvent(n.reconcileCh)
	case cronsun.EventInstructions:
		n.signalEvent(n.instrCh)
	case cronsun.EventProcKilled:
		n.signalEvent(n.procCh)
	}
}

// watchEvents 维护与控制面的 SSE 长连接：连接或重连成功后立即触发一次全量同步以补拉遗漏，
// 之后按事件唤醒对应循环；ctx 取消（节点停止）后退出。
func (n *Node) watchEvents() {
	watcher := n.eventWatcher()
	if watcher == nil {
		return
	}
	ctx, cancel := context.WithCancel(n.nodeContext())
	defer cancel()
	go func() {
		select {
		case <-n.loopDone:
			cancel()
		case <-ctx.Done():
		}
	}()
	onConnect := func() {
		n.signalEvent(n.reconcileCh)
		n.signalEvent(n.instrCh)
		n.signalEvent(n.procCh)
	}
	onEvent := n.handleEvent
	_ = watcher.WatchEvents(ctx, n.ID, onConnect, onEvent)
}

// sameJobConfig 比较节点的任务配置内容（忽略运行期平均值/版本号等易变字段），
// 用于识别“删除后以相同 Version 重建”等版本号未变化但内容已变的场景。
func sameJobConfig(a, b *cronsun.Job) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.ID != b.ID || a.Group != b.Group || a.Name != b.Name ||
		a.Command != b.Command || a.User != b.User || a.Pause != b.Pause ||
		a.Timeout != b.Timeout || a.Parallels != b.Parallels ||
		a.Retry != b.Retry || a.Interval != b.Interval || a.Kind != b.Kind ||
		a.FailNotify != b.FailNotify || a.LogExpiration != b.LogExpiration {
		return false
	}
	if !slices.Equal(a.To, b.To) || len(a.Rules) != len(b.Rules) {
		return false
	}
	for i := range a.Rules {
		ra, rb := a.Rules[i], b.Rules[i]
		if ra == nil || rb == nil {
			if ra != rb {
				return false
			}
			continue
		}
		if ra.ID != rb.ID || ra.Timer != rb.Timer ||
			!slices.Equal(ra.NodeIDs, rb.NodeIDs) ||
			!slices.Equal(ra.GroupIDs, rb.GroupIDs) ||
			!slices.Equal(ra.ExcludeNodeIDs, rb.ExcludeNodeIDs) {
			return false
		}
	}
	return true
}

func (n *Node) reconcileSnapshot(repo *cronsun.Repository) ([]*cronsun.Group, []*cronsun.Job, error) {
	ctx, cancel := n.dbContext()
	defer cancel()
	groupList, err := repo.Groups.List(ctx)
	if err != nil {
		return nil, nil, err
	}
	rawJobs, err := repo.Jobs.List(ctx, "")
	if err != nil {
		return nil, nil, err
	}
	return groupList, rawJobs, nil
}

// configRevision 读取当前配置全局版本号；未配置版本存储或版本行尚未初始化时返回 unknown。
func (n *Node) configRevision(repo *cronsun.Repository) (rev int64, ok bool, err error) {
	if repo.Revision == nil {
		return 0, false, nil
	}
	ctx, cancel := n.dbContext()
	defer cancel()
	rev, err = repo.Revision.Revision(ctx)
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return rev, true, nil
}

// reconcile 以数据库为准全量对账本节点的分组、任务与定时命令。
// node 不再消费任务/分组变更事件，而是按 nodeReconcileInterval 周期对账，
// 天然具备自愈能力。数据库读取在锁外完成，避免慢查询阻塞指令处理。
// 配置版本号未变化时直接跳过快照拉取，降低全表查询压力。
func (n *Node) reconcile() error {
	repo := n.repository()
	if repo == nil || repo.Groups == nil || repo.Jobs == nil {
		return cronsun.ErrNotInitialized
	}

	var (
		groupList           []*cronsun.Group
		rawJobs             []*cronsun.Job
		revBefore, revAfter int64
		hasRev, hasRevAfter bool
		err                 error
	)
	if repo.Snapshot != nil {
		ctx, cancel := n.dbContext()
		snap, snapErr := repo.Snapshot.FetchSnapshot(ctx, n.ID, n.configRev, n.configRevKnown)
		cancel()
		if snapErr != nil {
			return snapErr
		}
		if snap == nil || snap.NotModified {
			return nil
		}
		groupList, rawJobs = snap.Groups, snap.Jobs
		revBefore, revAfter = snap.Revision, snap.Revision
		hasRev = snap.Revision > 0
		hasRevAfter = hasRev
	} else {
		revBefore, hasRev, err = n.configRevision(repo)
		if err != nil {
			return err
		}
		if n.configRevKnown && hasRev && revBefore == n.configRev {
			return nil
		}

		groupList, rawJobs, err = n.reconcileSnapshot(repo)
		if err != nil {
			return err
		}
		var revErr error
		revAfter, hasRevAfter, revErr = n.configRevision(repo)
		if revErr != nil {
			hasRevAfter = false
		}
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
		desiredJobs[jobRuntimeKey(job)] = job
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// 1. 同步分组
	for id := range n.groups {
		if _, ok := desiredGroups[id]; !ok {
			n.delGroup(id)
		}
	}
	for id, g := range desiredGroups {
		old, ok := n.groups[id]
		if !ok {
			if g.Included(n.ID) {
				n.groupAddNodeWithJobs(g, desiredJobs)
			} else {
				n.addGroup(g)
			}
			continue
		}
		if old.Version != g.Version || !sameGroup(old, g) {
			n.modGroupWithJobs(g, desiredJobs)
		}
	}

	// 2. 移除本地已删除或不再调度到本节点的任务
	for key, existing := range n.jobs {
		job, ok := desiredJobs[key]
		if !ok {
			n.delJob(key)
			continue
		}
		if !job.IsRunOn(n.ID, n.groups) {
			n.removeJobRuntime(key, existing)
		}
	}

	// 3. 补齐新增或配置变化的任务；非本节点任务只保留在 link 中，不初始化运行态。
	for key, job := range desiredJobs {
		if !job.IsRunOn(n.ID, n.groups) {
			continue
		}
		if existing, ok := n.jobs[key]; ok {
			if existing.Version == job.Version && sameJobConfig(existing, job) {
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

	// 仅当快照读取前后版本一致时才记录版本号，避免误把半途快照当成最新状态。
	if hasRev && hasRevAfter && revBefore == revAfter {
		n.configRev = revBefore
		n.configRevKnown = true
	}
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

	if err = n.reconcile(); err != nil {
		return
	}
	// 启动时同步初始化指令游标，避免启动窗口内遗漏手动执行/运维指令。
	n.pollInstructions()

	n.Start()

	n.metaMu.Lock()
	n.Alived, n.Version, n.UpTime = true, cronsun.Version, time.Now().UTC()
	n.metaMu.Unlock()
	n.syncNode()

	if n.eventWatcher() != nil {
		n.loopWG.Go(n.watchEvents)
	}
	n.loopWG.Go(n.reconcileLoop)
	n.loopWG.Go(n.instructionLoop)
	n.loopWG.Go(n.procLoop)
	return
}

func waitGroupTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// 停止服务
func (n *Node) Stop(i any) {
	n.stopOnce.Do(func() {
		// 1. 先停止指令/对账轮询，避免停止期间再拉取 once 任务或写入状态。
		if n.loopDone != nil {
			close(n.loopDone)
		}
		n.loopWG.Wait()

		// 2. 禁止启动新的手动任务。
		n.onceMu.Lock()
		n.stopping = true
		n.onceMu.Unlock()

		// 3. 停止调度新任务，并在有限时间内等待已启动的 cron 任务收尾。
		if n.Cron != nil {
			stopCtx := n.Cron.Stop()
			select {
			case <-stopCtx.Done():
			case <-time.After(nodeStopTimeout):
				log.Warnf("%s stop timeout after %s, running jobs remain", n.String(), nodeStopTimeout)
			}
		}
		// 4. 等待手动执行（once）任务收尾。
		if !waitGroupTimeout(&n.onceWG, nodeStopTimeout) {
			log.Warnf("%s wait once jobs timeout after %s", n.String(), nodeStopTimeout)
		}

		// 5. 停止心跳并等待其退出，最后写回离线状态。
		if n.done != nil {
			close(n.done)
		}
		if n.cancel != nil {
			n.cancel()
		}
		n.aliveWG.Wait()

		n.metaMu.Lock()
		n.Alived, n.DownTime = false, time.Now().UTC()
		n.ExpireAt = time.Time{}
		n.metaMu.Unlock()
		n.syncNode()
		n.removePIDFile()
	})
}
