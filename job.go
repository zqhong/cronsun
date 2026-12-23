package cronsun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"os/user"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
	"github.com/shunfei/cronsun/utils"
)

const (
	DefaultJobGroup = "default"

	// maxJobOutputBytes 限制单次任务收集的 stdout/stderr 大小，避免异常输出拖垮节点进程或写库失败。
	maxJobOutputBytes = 1 << 20
)

// limitedBuffer 只保留前 limit 字节输出，超长部分丢弃并追加截断标记。
type limitedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func newLimitedBuffer(limit int) *limitedBuffer {
	return &limitedBuffer{limit: limit}
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if b.limit > 0 {
		rem := b.limit - b.buf.Len()
		if rem > 0 {
			if len(p) > rem {
				b.buf.Write(p[:rem])
				b.truncated = true
			} else {
				b.buf.Write(p)
			}
		} else if len(p) > 0 {
			b.truncated = true
		}
	} else {
		b.buf.Write(p)
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string {
	if !b.truncated {
		return b.buf.String()
	}
	return b.buf.String() + "\n...[output truncated, exceeded " + strconv.Itoa(b.limit) + " bytes]"
}

const (
	KindCommon   = iota
	KindAlone    // 任何时间段只允许单机执行
	KindInterval // 一个任务执行间隔内允许执行一次
)

// createJobLog 便于测试隔离日志写入。
var createJobLog = CreateJobLog

var jobRuleParser = cron.NewParser(
	cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

// Job 需要执行的 cron cmd 命令
// 注册到 /cronsun/cmd/groupName/<id>
type Job struct {
	ID      string     `json:"id"`
	Name    string     `json:"name"`
	Group   string     `json:"group"` // 分组名称，比如 default、系统维护
	Command string     `json:"cmd"`
	User    string     `json:"user"`
	Rules   []*JobRule `json:"rules"`
	Pause   bool       `json:"pause"`   // 可手工控制的状态
	Timeout int64      `json:"timeout"` // 任务执行时间超时设置，大于 0 时有效
	// 设置任务在单个节点上可以同时允许多少个
	// 针对两次任务执行间隔比任务执行时间要长的任务启用
	Parallels int64 `json:"parallels"`
	// 执行任务失败重试次数
	// 默认为 0，不重试
	Retry int `json:"retry"`
	// 执行任务失败重试时间间隔
	// 单位秒，如果不大于 0 则马上重试
	Interval int `json:"interval"`
	// 任务类型
	// 0: 普通任务
	// 1: 单机任务
	// 如果为单机任务，node 加载任务的时候 Parallels 设置 1
	Kind int `json:"kind"`
	// 平均执行时间，单位 ms
	AvgTime int64 `json:"avg_time"`
	// 执行失败发送通知
	FailNotify bool `json:"fail_notify"`
	// 发送通知地址
	To []string `json:"to"`
	// 单独对任务指定日志清除时间
	LogExpiration int `json:"log_expiration"`
	// 任务版本号，用于乐观锁更新（对应原 etcd ModRevision 语义）
	Version int64 `json:"version,omitempty"`

	// 执行任务的结点，用于记录 job log
	runOn    string
	hostname string
	ip       string
	// 用于存储分隔后的任务
	cmd []string
	// 控制同时执行任务数
	Count *int64 `json:"-"`

	// origin 指向快照所属的运行时任务，用于把执行过程中的平均耗时写回。
	origin *Job
}

// jobRuntimeMu 保护运行时任务的配置字段与平均耗时：
// 观察线程更新任务配置时整段替换，执行线程在开始时取一致性快照。
var jobRuntimeMu sync.RWMutex

// LockJobRuntime / UnlockJobRuntime 供 node 层在整体替换 Cmd 字段时持有运行时锁。
func LockJobRuntime() {
	jobRuntimeMu.Lock()
}

func UnlockJobRuntime() {
	jobRuntimeMu.Unlock()
}

// ReplaceConfig 用新配置替换任务字段，保留并发计数指针与执行期平均耗时更新。
func (j *Job) ReplaceConfig(src *Job) {
	if j == nil || src == nil {
		return
	}
	jobRuntimeMu.Lock()
	count := j.Count
	*j = *src
	j.Count = count
	j.origin = nil
	jobRuntimeMu.Unlock()
}

// snapshot 生成用于本次执行的一致性副本；Avg 的更新会写回原任务。
func (j *Job) snapshot() *Job {
	jobRuntimeMu.RLock()
	cp := *j
	jobRuntimeMu.RUnlock()
	cp.origin = j
	return &cp
}

// JobRule 定时器规则
type JobRule struct {
	ID             string   `json:"id"`
	Timer          string   `json:"timer"`
	GroupIDs       []string `json:"gids"`
	NodeIDs        []string `json:"nids"`
	ExcludeNodeIDs []string `json:"exclude_nids"`

	Schedule cron.Schedule `json:"-"`
}

// 任务锁
type locker struct {
	kind     int
	ttl      int64
	lock     Lock
	timer    *time.Timer
	done     chan struct{}
	lost     chan struct{}
	lostOnce sync.Once
	wg       sync.WaitGroup
}

func (l *locker) markLost() {
	if l.lost == nil {
		return
	}
	l.lostOnce.Do(func() {
		close(l.lost)
	})
}

func (l *locker) keepAlive() {
	ttl := time.Duration(l.ttl) * time.Second
	interval := max(ttl/2, 100*time.Millisecond)
	retry := max(interval/4, 50*time.Millisecond)
	deadline := time.Now().Add(ttl)
	callTimeout := min(ttl, 5*time.Second)
	for {
		select {
		case <-l.done:
			return
		case <-l.timer.C:
			if l.lock == nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
			err := l.lock.KeepAlive(ctx)
			cancel()
			if err == nil {
				deadline = time.Now().Add(ttl)
				l.timer.Reset(interval)
				continue
			}
			log.Warnf("lock keep alive err: %s", err.Error())
			metrics.lockKeepAliveFailed.Add(1)
			if errors.Is(err, ErrLockLost) {
				l.markLost()
				return
			}
			now := time.Now()
			if !now.Before(deadline) {
				log.Warnf("job lock expired after keep alive failures, ttl=%s", ttl)
				l.markLost()
				return
			}
			wait := retry
			if rem := deadline.Sub(now); rem < wait {
				wait = rem
			}
			l.timer.Reset(wait)
		}
	}
}

func (l *locker) unlock() {
	if l.kind != KindAlone {
		return
	}

	close(l.done)
	if l.timer != nil {
		l.timer.Stop()
	}
	l.wg.Wait()
	if l.lock != nil {
		ctx, cancel := dbContext()
		err := l.lock.Unlock(ctx)
		cancel()
		if err != nil {
			log.Warnf("unlock err: %s", err.Error())
		}
	}
}

type Cmd struct {
	*Job
	*JobRule
}

// GetID 方法用于获取当前命令的唯一标识符，包含分组与任务/规则 ID，避免跨组同 ID 碰撞。
func (c *Cmd) GetID() string {
	var group, jobID, ruleID string
	if c.Job != nil {
		group, jobID = c.Group, c.Job.ID
	}
	if c.JobRule != nil {
		ruleID = c.JobRule.ID
	}
	return group + "/" + jobID + "/" + ruleID
}

func (c *Cmd) snapshot() *Cmd {
	jobRuntimeMu.RLock()
	cmdCopy := *c
	var jobCopy Job
	if cmdCopy.Job != nil {
		jobCopy = *cmdCopy.Job
		jobCopy.origin = cmdCopy.Job
	}
	jobRuntimeMu.RUnlock()
	snap := &Cmd{JobRule: cmdCopy.JobRule}
	if cmdCopy.Job != nil {
		snap.Job = &jobCopy
	}
	return snap
}

func (c *Cmd) Run() {
	c.snapshot().run()
}

func (c *Cmd) run() {
	// 同时执行任务数限制
	if c.limit() {
		return
	}
	defer c.unlimit()

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	if c.Kind != KindCommon {
		lk := c.lock()
		if lk == nil {
			return
		}
		if lk.lost != nil {
			go func() {
				select {
				case <-lk.lost:
					// 单机任务锁丢失后中止当前执行，避免与其他节点双跑。
					cancel(ErrLockLost)
				case <-lk.done:
				}
			}()
		}
		defer lk.unlock()
	}

	if c.Retry <= 0 {
		c.Job.run(ctx)
		return
	}

	for i := 0; i <= c.Retry; i++ {
		if ctx.Err() != nil {
			return
		}
		if c.Job.run(ctx) {
			return
		}
		if ctx.Err() != nil {
			return
		}
		if c.Interval > 0 {
			select {
			case <-time.After(time.Duration(c.Interval) * time.Second):
			case <-ctx.Done():
				return
			}
		}
	}
}

func (j *Job) limit() bool {
	if j.Parallels == 0 {
		return false
	}

	count := atomic.AddInt64(j.Count, 1)
	if j.Parallels < count {
		atomic.AddInt64(j.Count, -1)
		j.Fail(time.Now(), fmt.Sprintf("job[%s] running on[%s] running:[%d]", j.Key(), j.runOn, count))
		return true
	}

	return false
}

func (j *Job) unlimit() {
	if j.Parallels == 0 {
		return
	}
	atomic.AddInt64(j.Count, -1)
}

func (j *Job) Init(nodeID, hostname, ip string) {
	var c int64
	j.Count, j.runOn, j.hostname, j.ip = &c, nodeID, hostname, ip
}

func (c *Cmd) lockTTL() int64 {
	now := time.Now()
	lockTTL := conf.Get().LockTTL
	prev := c.Schedule.Next(now)
	ttl := int64(c.JobRule.Schedule.Next(prev).Sub(prev) / time.Second)
	if ttl == 0 {
		return 0
	}

	if c.Kind == KindInterval {
		ttl -= 2
		if ttl > lockTTL {
			ttl = lockTTL
		}
		if ttl < 1 {
			ttl = 1
		}
		return ttl
	}

	avgTime := c.AvgTime
	cost := avgTime / 1000
	if avgTime%1000 > 0 {
		cost++
	}
	// 如果执行间隔时间不大于执行时间，把过期时间设置为执行时间的下限-1
	// 以便下次执行的时候，能获取到 lock
	if ttl >= cost {
		ttl -= cost
	}

	if ttl > lockTTL {
		ttl = lockTTL
	}

	// 支持的最小时间间隔 2s
	if ttl < 2 {
		ttl = 2
	}

	return ttl
}

func (c *Cmd) newLock() *locker {
	l := &locker{
		kind: c.Kind,
		ttl:  c.lockTTL(),
		done: make(chan struct{}),
	}
	if l.kind == KindAlone {
		l.lost = make(chan struct{})
	}
	return l
}

func (c *Cmd) lock() *locker {
	lk := c.newLock()
	// 非法的 rule
	if lk.ttl == 0 {
		return nil
	}

	coord := DefaultCoordinator()
	if coord == nil {
		log.Infof("job[%s] didn't get a lock, err: %s", c.Key(), ErrNotInitialized.Error())
		return nil
	}

	ctx, cancel := dbContext()
	lock, ok, err := coord.Acquire(ctx, jobLockKey(c.Group, c.Job.ID), time.Duration(lk.ttl)*time.Second)
	cancel()
	if err != nil {
		metrics.lockAcquireFailures.Add(1)
		log.Infof("job[%s] didn't get a lock, err: %s", c.Key(), err.Error())
		return nil
	}
	if !ok {
		metrics.lockAcquireFailures.Add(1)
		return nil
	}

	lk.lock = lock
	if lk.kind == KindAlone {
		// 同步创建 timer，避免 unlock 与 keepAlive 并发访问 timer 产生竞态。
		interval := max(time.Duration(lk.ttl)*time.Second/2, 100*time.Millisecond)
		lk.timer = time.NewTimer(interval)
		lk.wg.Go(lk.keepAlive)
	}
	return lk
}

// 优先取结点里的值，更新 group 时可用 gid 判断是否对 job 进行处理
func (rule *JobRule) included(nid string, gs map[string]*Group) bool {
	for i, count := 0, len(rule.NodeIDs); i < count; i++ {
		if nid == rule.NodeIDs[i] {
			return true
		}
	}

	for _, gid := range rule.GroupIDs {
		if g, ok := gs[gid]; ok && g.Included(nid) {
			return true
		}
	}

	return false
}

// Valid 验证 timer 字段
func (rule *JobRule) Valid() error {
	// 注意 interface nil 的比较
	if rule.Schedule != nil {
		return nil
	}

	if rule.Timer == "" {
		return ErrNilRule
	}

	sch, err := jobRuleParser.Parse(rule.Timer)
	if err != nil {
		return fmt.Errorf("invalid JobRule[%s], parse err: %s", rule.Timer, err.Error())
	}

	rule.Schedule = sch
	return nil
}

// GetJob 获取任务
func GetJob(group, id string) (job *Job, err error) {
	job, _, err = GetJobAndRev(group, id)
	return
}

// GetJobAndRev 通过 groupName 和 jobID 获取 Job 对象及其版本
func GetJobAndRev(groupName, jobID string) (job *Job, rev int64, err error) {
	repo := DefaultRepository()
	if repo == nil {
		err = ErrNotInitialized
		return
	}
	job, err = repo.Jobs.Get(context.Background(), groupName, jobID)
	if err != nil {
		return
	}
	rev = job.Version
	return
}

func DeleteJob(group, id string) error {
	repo := DefaultRepository()
	if repo == nil {
		return ErrNotInitialized
	}
	return repo.Jobs.Delete(context.Background(), group, id)
}

func GetJobs() (jobs map[string]*Job, err error) {
	repo := DefaultRepository()
	if repo == nil {
		return nil, ErrNotInitialized
	}
	list, err := repo.Jobs.List(context.Background(), "")
	if err != nil {
		return nil, err
	}
	jobs = make(map[string]*Job, len(list))
	for _, job := range list {
		if err := job.Valid(); err != nil {
			log.Warnf("job[%s/%s] is invalid: %s", job.Group, job.ID, err.Error())
			continue
		}
		job.alone()
		jobs[job.ID] = job
	}
	return jobs, nil
}

// decodeJobValue 仅做反序列化，不校验规则，供存储查询与 Web 列表使用。
func decodeJobValue(key, value []byte, version int64) (*Job, error) {
	job := new(Job)
	if err := json.Unmarshal(value, job); err != nil {
		return nil, fmt.Errorf("job[%s] umarshal err: %s", string(key), err.Error())
	}
	job.Version = version
	job.splitCmd()
	return job, nil
}

func parseJobValue(key, value []byte, version int64) (*Job, error) {
	job, err := decodeJobValue(key, value, version)
	if err != nil {
		return nil, err
	}
	if err := job.Valid(); err != nil {
		return nil, err
	}
	job.alone()
	return job, nil
}

func GetJobFromKv(key, value []byte) (job *Job, err error) {
	return parseJobValue(key, value, 0)
}

func (j *Job) alone() {
	if j.Kind == KindAlone {
		j.Parallels = 1
	}
}

// Normalize 修正任务派生字段（例如单机任务并行度固定为 1）。
func (j *Job) Normalize() {
	j.alone()
}

// SplitCmd 解析命令参数，供存储层从实体还原任务时复用。
func (j *Job) SplitCmd() {
	j.splitCmd()
}

func (j *Job) splitCmd() {
	command := strings.TrimSpace(j.Command)
	if command == "" {
		j.cmd = []string{""}
		return
	}

	cmd := utils.ParseCmdArguments(command)
	if len(cmd) == 0 {
		cmd = []string{command}
	}
	j.cmd = cmd
}

func (j *Job) String() string {
	data, err := json.Marshal(j)
	if err != nil {
		return err.Error()
	}
	return string(data)
}

// GetNextRunTime return the job's next run time by now,
// will return zero time if job will not run.
func (j *Job) GetNextRunTime() time.Time {
	nextTime := time.Time{}
	if len(j.Rules) < 1 {
		return nextTime
	}
	for i, r := range j.Rules {
		sch, err := jobRuleParser.Parse(r.Timer)
		if err != nil {
			return nextTime
		}
		t := sch.Next(time.Now())
		if i == 0 || t.UnixNano() < nextTime.UnixNano() {
			nextTime = t
		}
	}
	return nextTime
}

// Run 执行任务
func (j *Job) Run() bool {
	return j.run(context.Background())
}

//nolint:contextcheck // 失败通知与进程状态默认使用后台上下文持久化，不能随任务取消而丢失
func (j *Job) run(parent context.Context) bool {
	var (
		cmd         *exec.Cmd
		proc        *Process
		sysProcAttr *syscall.SysProcAttr
		err         error
	)

	ctx := parent
	if j.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(j.Timeout)*time.Second)
		defer cancel()
	}

	t := time.Now()

	sysProcAttr, err = j.CreateCmdAttr()
	if err != nil {
		j.Fail(t, err.Error())
		return false
	}

	cmd = exec.CommandContext(ctx, j.cmd[0], j.cmd[1:]...) //nolint:gosec // 执行定时任务命令是该服务的核心功能
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		// 任务以独立进程组启动，超时或取消时需杀死整个进程组避免遗留子进程。
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	cmd.WaitDelay = 2 * time.Second

	cmd.SysProcAttr = sysProcAttr
	out := newLimitedBuffer(maxJobOutputBytes)
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		j.Fail(t, fmt.Sprintf("%s\n%s", out.String(), err.Error()))
		return false
	}

	proc = &Process{
		ID:     strconv.Itoa(cmd.Process.Pid),
		JobID:  j.ID,
		Group:  j.Group,
		NodeID: j.runOn,
		Time:   t,
	}
	proc.Start()
	defer proc.Stop()

	if err := cmd.Wait(); err != nil {
		msg := fmt.Sprintf("%s\n%s", out.String(), err.Error())
		if errors.Is(context.Cause(ctx), ErrLockLost) {
			msg += ": " + ErrLockLost.Error()
		}
		j.Fail(t, msg)
		return false
	}

	j.Success(t, out.String())
	return true
}

func (j *Job) RunWithRecovery() {
	defer func() {
		if r := recover(); r != nil {
			const size = 64 << 10
			buf := make([]byte, size)
			buf = buf[:runtime.Stack(buf, false)]
			log.Warnf("panic running job: %v\n%s", r, buf)
		}
	}()
	j.snapshot().Run()
}

// 从路径 key 中取 id
func GetIDFromKey(key string) string {
	_, after, ok := strings.CutLast(key, "/")
	if !ok {
		return ""
	}

	return after
}

func JobKey(group, id string) string {
	return conf.Get().Cmd + group + "/" + id
}

func (j *Job) Key() string {
	return JobKey(j.Group, j.ID)
}

// Check 检查Job对象的各个字段是否合法并进行必要的修正。
func (j *Job) Check() error {
	j.ID = strings.TrimSpace(j.ID)

	// 检查Job ID是否合法
	if !IsValidAsKeyPath(j.ID) {
		return ErrIllegalJobID
	}
	if len(j.ID) > maxEntityKeyLen {
		return ErrJobIDTooLong
	}

	j.Name = strings.TrimSpace(j.Name)
	if j.Name == "" {
		return ErrEmptyJobName
	}

	j.Group = strings.TrimSpace(j.Group)
	// 如果Job组名为空，则设置为默认组名
	if j.Group == "" {
		j.Group = DefaultJobGroup
	}

	// 检查Job组名是否合法
	if !IsValidAsKeyPath(j.Group) {
		return ErrIllegalJobGroupName
	}
	if len(j.Group) > maxEntityKeyLen {
		return ErrJobGroupTooLong
	}

	if j.Timeout < 0 {
		return ErrJobTimeoutNegative
	}
	if j.Parallels < 0 {
		return ErrJobParallelsNegative
	}
	j.Normalize()

	if len(conf.Get().Lock+jobLockKey(j.Group, j.ID)) > maxJobLockKeyLen {
		return ErrLockKeyTooLong
	}

	// 如果日志过期时间小于0，则设置为0，表示不删除日志
	if j.LogExpiration < 0 {
		j.LogExpiration = 0
	}

	j.User = strings.TrimSpace(j.User)

	for i := range j.Rules {
		id := strings.TrimSpace(j.Rules[i].ID)
		if id == "" || strings.HasPrefix(id, "NEW") {
			j.Rules[i].ID = NextID()
		}
	}

	j.Command = strings.TrimSpace(j.Command)
	if j.Command == "" {
		return ErrEmptyJobCommand
	}

	// 调用 j.Valid 方法进行进一步的验证
	return j.Valid()
}

// 执行结果写入日志仓储
func (j *Job) Success(t time.Time, out string) {
	metrics.jobRuns.Add(1)
	createJobLog(j, t, out, true)
}

func (j *Job) Fail(t time.Time, msg string) {
	metrics.jobRuns.Add(1)
	metrics.jobFailures.Add(1)
	j.Notify(t, msg)
	createJobLog(j, t, msg, false)
}

func (j *Job) Notify(t time.Time, msg string) {
	mailCfg := conf.Get().Mail
	if mailCfg == nil || !mailCfg.Enable || !j.FailNotify {
		return
	}

	ts := t.Format(time.RFC3339)
	body := "Job: " + j.Key() + "\n" +
		"Job name: " + j.Name + "\n" +
		"Job cmd: " + j.Command + "\n" +
		"Node: " + j.hostname + "|" + j.ip + "[" + j.runOn + "]\n" +
		"Time: " + ts + "\n" +
		"Error: " + msg

	m := Message{
		Subject: "[Cronsun] node[" + j.hostname + "|" + j.ip + "] job[" + j.ShortName() + "] time[" + ts + "] exec failed",
		Body:    body,
		To:      j.To,
	}

	coord := DefaultCoordinator()
	if coord == nil {
		log.Warnf("job[%s] send notice fail, err: %s", j.Key(), ErrNotInitialized.Error())
		return
	}

	ctx, cancel := dbContext()
	err := coord.Notify(ctx, j.runOn, &m)
	cancel()
	if err != nil {
		log.Warnf("job[%s] send notice fail, err: %s", j.Key(), err.Error())
		return
	}
}

func (j *Job) Avg(t, et time.Time) {
	execTime := int64(et.Sub(t) / time.Millisecond)
	jobRuntimeMu.Lock()
	target := j
	if j.origin != nil {
		target = j.origin
	}
	if target.AvgTime == 0 {
		target.AvgTime = execTime
	} else {
		target.AvgTime = (target.AvgTime + execTime) / 2
	}
	if target != j {
		j.AvgTime = target.AvgTime
	}
	jobRuntimeMu.Unlock()
}

func (j *Job) Cmds(nodeID string, gs map[string]*Group) (cmds map[string]*Cmd) {
	cmds = make(map[string]*Cmd)
	if j.Pause {
		return
	}

LoopTimerCmd:
	for _, r := range j.Rules {
		for _, id := range r.ExcludeNodeIDs {
			if nodeID == id {
				// 在当前定时器规则中，任务不会在该节点执行（节点被排除）
				// 但是任务可以在其它定时器中，在该节点被执行
				// 比如，一个定时器设置在凌晨 1 点执行，但是此时不想在这个节点执行，然后，
				// 同时又设置一个定时器在凌晨 2 点执行，这次这个任务由于某些原因，必须在当前节点执行
				// 下面的 LOOP_TIMER 标签，原因同上
				continue LoopTimerCmd
			}
		}

		if r.included(nodeID, gs) {
			cmd := &Cmd{
				Job:     j,
				JobRule: r,
			}
			cmds[cmd.GetID()] = cmd
		}
	}

	return
}

func (j *Job) IsRunOn(nid string, gs map[string]*Group) bool {
LoopTimer:
	for _, r := range j.Rules {
		for _, id := range r.ExcludeNodeIDs {
			if nid == id {
				continue LoopTimer
			}
		}

		if r.included(nid, gs) {
			return true
		}
	}

	return false
}

// Valid 安全选项验证
func (j *Job) Valid() error {
	if len(j.cmd) == 0 {
		j.splitCmd()
	}

	if err := j.ValidRules(); err != nil {
		return err
	}

	security := conf.Get().Security
	if security == nil || !security.Open {
		return nil
	}

	if !j.validUser(security) {
		return ErrSecurityInvalidUser
	}

	if !j.validCmd(security) {
		return ErrSecurityInvalidCmd
	}

	return nil
}

func (j *Job) validUser(security *conf.Security) bool {
	if security == nil || len(security.Users) == 0 {
		return true
	}

	return slices.Contains(security.Users, j.User)
}

func (j *Job) validCmd(security *conf.Security) bool {
	if security == nil || len(security.Ext) == 0 {
		return true
	}
	for _, ext := range security.Ext {
		if strings.HasSuffix(j.cmd[0], ext) {
			return true
		}
	}
	return false
}

func (j *Job) ValidRules() error {
	for _, r := range j.Rules {
		if err := r.Valid(); err != nil {
			return err
		}
	}
	return nil
}

func (j *Job) ShortName() string {
	if len(j.Name) <= 10 {
		return j.Name
	}

	names := []rune(j.Name)
	if len(names) <= 10 {
		return j.Name
	}

	return string(names[:10]) + "..."
}

func (j *Job) CreateCmdAttr() (*syscall.SysProcAttr, error) {
	sysProcAttr := &syscall.SysProcAttr{
		Setpgid: true,
	}

	if j.User == "" {
		return sysProcAttr, nil
	}

	u, err := user.Lookup(j.User)
	if err != nil {
		return nil, err
	}

	uid, err := strconv.Atoi(u.Uid)
	if err != nil {
		return nil, errors.New("not support run with user on windows")
	}

	if uid != _Uid {
		gid, _ := strconv.Atoi(u.Gid)
		sysProcAttr.Credential = &syscall.Credential{
			Uid: uint32(uid), //nolint:gosec // uid 来自系统账户数据库，取值范围符合 uint32
			Gid: uint32(gid), //nolint:gosec // gid 来自系统账户数据库，取值范围符合 uint32
		}
	}

	return sysProcAttr, nil
}
