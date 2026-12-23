package cronsun

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
)

const (
	CollJobLog       = "job_log"
	CollJobLatestLog = "job_latest_log"
	CollStat         = "stat"
)

// 任务执行记录
type JobLog struct {
	ID        string    `json:"id"`
	JobID     string    `json:"jobId"`             // 任务 Id，索引
	JobGroup  string    `json:"jobGroup"`          // 任务分组，配合 Id 跳转用
	User      string    `json:"user"`              // 执行此次任务的用户
	Name      string    `json:"name"`              // 任务名称
	Node      string    `json:"node"`              // 运行此次任务的节点 id，索引
	Hostname  string    `json:"hostname"`          // 运行此次任务的节点主机名称，索引
	IP        string    `json:"ip"`                // 运行此次任务的节点主机IP，索引
	Command   string    `json:"command,omitempty"` // 执行的命令，包括参数
	Output    string    `json:"output,omitempty"`  // 任务输出的所有内容
	Success   bool      `json:"success"`           // 是否执行成功
	BeginTime time.Time `json:"beginTime"`         // 任务开始执行时间，精确到毫秒，索引
	EndTime   time.Time `json:"endTime"`           // 任务执行完毕时间，精确到毫秒
	Cleanup   time.Time `json:"cleanup,omitzero"`  // 日志清除时间标志
}

type JobLatestLog struct {
	JobLog
	RefLogID string `json:"refLogId"`
}

func defaultJobLogStore() (JobLogStore, error) {
	repo := DefaultRepository()
	if repo == nil || repo.JobLogs == nil {
		return nil, ErrNotInitialized
	}
	return repo.JobLogs, nil
}

func GetJobLogByID(id string) (l *JobLog, err error) {
	store, err := defaultJobLogStore()
	if err != nil {
		return nil, err
	}
	return store.Get(context.Background(), id)
}

func GetJobLogList(filter JobLogFilter, opts LogListOptions) (list []*JobLog, total int, err error) {
	store, err := defaultJobLogStore()
	if err != nil {
		return nil, 0, err
	}
	return store.List(context.Background(), filter, opts)
}

func GetJobLatestLogList(filter JobLogFilter, opts LogListOptions) (list []*JobLatestLog, total int, err error) {
	store, err := defaultJobLogStore()
	if err != nil {
		return nil, 0, err
	}
	return store.ListLatest(context.Background(), filter, opts)
}

func GetJobLatestLogListByJobs(jobs []JobRef) (m map[string]*JobLatestLog, err error) {
	store, err := defaultJobLogStore()
	if err != nil {
		return nil, err
	}
	return store.LatestByJobs(context.Background(), jobs)
}

func CreateJobLog(j *Job, t time.Time, rs string, success bool) {
	et := time.Now()
	j.Avg(t, et)

	jl := &JobLog{
		ID:    newJobLogID(),
		JobID: j.ID,

		JobGroup: j.Group,
		Name:     j.Name,
		User:     j.User,

		Node:     j.runOn,
		Hostname: j.hostname,
		IP:       j.ip,

		Command: j.Command,
		Output:  rs,
		Success: success,

		BeginTime: t,
		EndTime:   et,
	}

	if webCfg := conf.Get().Web; webCfg != nil && webCfg.LogCleaner.EveryMinute > 0 {
		var expiration int
		if j.LogExpiration > 0 {
			expiration = j.LogExpiration
		} else {
			expiration = webCfg.LogCleaner.ExpirationDays
		}
		jl.Cleanup = jl.EndTime.Add(time.Duration(expiration) * time.Hour * 24)
	}

	repo := DefaultRepository()
	if repo == nil {
		log.Errorf("create job log err: %s", ErrNotInitialized.Error())
		return
	}

	date := time.Now().Format("2006-01-02")
	if reporter, ok := repo.JobLogs.(JobLogReporter); ok {
		// 支持合并上报的存储（如节点 RPC）将日志与统计合并为一次调用。
		ctx, cancel := dbContext()
		err := reporter.Report(ctx, jl, date, success)
		cancel()
		if err != nil {
			log.Errorf("%s", err.Error())
		}
		return
	}

	if repo.JobLogs != nil {
		ctx, cancel := dbContext()
		err := repo.JobLogs.Create(ctx, jl)
		cancel()
		if err != nil {
			log.Errorf("%s", err.Error())
		}
	}

	if repo.Stats != nil {
		ctx, cancel := dbContext()
		err := repo.Stats.IncrJobStat(ctx, date, success)
		cancel()
		if err != nil {
			log.Errorf("increase stat.job %s", err.Error())
		}
	}
}

type StatExecuted struct {
	Total     int64  `json:"total"`
	Successed int64  `json:"successed"`
	Failed    int64  `json:"failed"`
	Date      string `json:"date"`
}

func defaultStatStore() (StatStore, error) {
	repo := DefaultRepository()
	if repo == nil || repo.Stats == nil {
		return nil, ErrNotInitialized
	}
	return repo.Stats, nil
}

func JobLogStat() (s *StatExecuted, err error) {
	store, err := defaultStatStore()
	if err != nil {
		return nil, err
	}
	return store.JobStat(context.Background())
}

func JobLogDailyStat(begin, end time.Time) (ls []*StatExecuted, err error) {
	store, err := defaultStatStore()
	if err != nil {
		return nil, err
	}
	return store.JobDailyStats(context.Background(), begin, end)
}

func CleanupJobLogs(now time.Time, expiration time.Duration) error {
	store, err := defaultJobLogStore()
	if err != nil {
		return err
	}
	ctx, cancel := dbContext()
	defer cancel()
	return store.Cleanup(ctx, now, expiration)
}

func EnsureJobLogIndex() error {
	store, err := defaultJobLogStore()
	if err != nil {
		return err
	}
	return store.EnsureIndex(context.Background())
}

// newJobLogID 为执行日志生成稳定的唯一 ID，便于批量上报重试时在控制面做幂等去重。
func newJobLogID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return hex.EncodeToString(b[:])
}
