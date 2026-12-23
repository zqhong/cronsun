package nodeapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

// Client 是 node 侧访问控制面内部 API 的 HTTP 客户端。
// 它实现 node 需要的 Repository 与 Coordinator 子集，不依赖任何数据库驱动。
type Client struct {
	baseURL string
	token   string
	http    *http.Client
	batcher *logBatcher
}

// ClientOptions 控制客户端可选行为。
type ClientOptions struct {
	// Batching 开启日志/统计异步批量上报（有界队列 + 定时/满批 flush）。
	Batching bool
	// BatchSize 为单次上报的最多条目数，默认 64。
	BatchSize int
	// FlushInterval 为定时 flush 间隔，默认 1 秒。
	FlushInterval time.Duration
	// QueueSize 为有界队列容量，默认 1024。
	QueueSize int
}

// NewClient 创建控制面 API 客户端；addr 缺省协议时按 http 处理。
func NewClient(addr, token string) *Client {
	return NewClientWithOptions(addr, token, ClientOptions{})
}

// NewClientWithOptions 创建带可选批处理能力的客户端。
func NewClientWithOptions(addr, token string, opts ClientOptions) *Client {
	addr = strings.TrimRight(strings.TrimSpace(addr), "/")
	if addr != "" && !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	c := &Client{
		baseURL: addr + APIBase,
		token:   strings.TrimSpace(token),
		http: &http.Client{
			Timeout: 15 * time.Second,
		},
	}
	if opts.Batching {
		c.batcher = newLogBatcher(c, opts)
	}
	return c
}

// Close 刷新批处理队列并关闭空闲连接，供进程退出时调用。
func (c *Client) Close(ctx context.Context) {
	if c.batcher != nil {
		c.batcher.close(ctx)
	}
	c.http.CloseIdleConnections()
}

// DroppedReports 返回因队列满或持续失败而丢弃的日志条数。
func (c *Client) DroppedReports() int64 {
	if c.batcher == nil {
		return 0
	}
	return c.batcher.dropped.Load()
}

// CloseIdleConnections 关闭客户端空闲连接。
func (c *Client) CloseIdleConnections() {
	c.http.CloseIdleConnections()
}

func (c *Client) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	u := c.baseURL + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, payload) //nolint:gosec // 目标地址来自可信控制面配置
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set(AuthHeader, "Bearer "+c.token)

	resp, err := c.http.Do(req) //nolint:gosec // 目标地址来自可信控制面配置
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		if out == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
			return nil
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxRequestBody+1))
		if err != nil {
			return err
		}
		if len(data) > maxRequestBody {
			return errors.New("nodeapi: response body too large")
		}
		if len(bytes.TrimSpace(data)) == 0 {
			return nil
		}
		return json.Unmarshal(data, out)
	}

	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var er ErrorResponse
	if err := json.Unmarshal(data, &er); err == nil && (er.Code != "" || er.Error != "") {
		return mapServerError(er)
	}
	msg := strings.TrimSpace(string(data))
	if msg == "" {
		msg = resp.Status
	}
	return fmt.Errorf("nodeapi: %s %s: %s", method, path, msg)
}

func mapServerError(er ErrorResponse) error {
	var base error
	switch er.Code {
	case CodeNotFound:
		base = cronsun.ErrNotFound
	case CodeLockLost:
		base = cronsun.ErrLockLost
	case CodeInvalidNodeCmd:
		base = cronsun.ErrInvalidNodeCmd
	case CodeInvalidID:
		base = cronsun.ErrInvalidID
	case CodeValueMayChanged:
		base = cronsun.ErrValueMayChanged
	case CodeNotInitialized:
		base = cronsun.ErrNotInitialized
	}
	if base != nil {
		if er.Error == "" || er.Error == base.Error() {
			return base
		}
		return fmt.Errorf("%w: %s", base, er.Error)
	}
	if er.Error != "" {
		return errors.New(er.Error)
	}
	return fmt.Errorf("nodeapi: server error (code=%s)", er.Code)
}

func unsupported(op string) error {
	return fmt.Errorf("nodeapi: %s is not supported on node", op)
}

// Repository 返回基于控制面 API 的仓储集合。
func (c *Client) Repository() *cronsun.Repository {
	return &cronsun.Repository{
		Jobs:     &jobStore{client: c},
		Groups:   &groupStore{client: c},
		Nodes:    &nodeStore{client: c},
		JobLogs:  &jobLogStore{client: c},
		Stats:    &statStore{client: c},
		Snapshot: &snapshotFetcher{client: c},
		Events:   c,
	}
}

// Coordinator 返回基于控制面 API 的协调器。
func (c *Client) Coordinator() cronsun.Coordinator {
	return &coordinator{client: c}
}

// ---- JobStore ----

type jobStore struct {
	client *Client
}

func (s *jobStore) Get(ctx context.Context, group, id string) (*cronsun.Job, error) {
	q := url.Values{}
	q.Set("group", group)
	q.Set("id", id)
	var resp JobResponse
	if err := s.client.do(ctx, http.MethodGet, "/job", q, nil, &resp); err != nil {
		return nil, err
	}
	if resp.Job == nil {
		return nil, cronsun.ErrNotFound
	}
	return resp.Job, nil
}

func (s *jobStore) List(ctx context.Context, group string) ([]*cronsun.Job, error) {
	q := url.Values{}
	if group != "" {
		q.Set("group", group)
	}
	var resp JobsResponse
	if err := s.client.do(ctx, http.MethodGet, "/jobs", q, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Jobs, nil
}

func (s *jobStore) Put(ctx context.Context, job *cronsun.Job) error {
	return unsupported("JobStore.Put")
}

func (s *jobStore) Update(ctx context.Context, job *cronsun.Job, version int64) error {
	return unsupported("JobStore.Update")
}

func (s *jobStore) Delete(ctx context.Context, group, id string) error {
	return unsupported("JobStore.Delete")
}

func (s *jobStore) Move(ctx context.Context, job *cronsun.Job, oldGroup string, version int64) error {
	return unsupported("JobStore.Move")
}

func (s *jobStore) Count(ctx context.Context) (int64, error) {
	return 0, unsupported("JobStore.Count")
}

func (s *jobStore) ListGroups(ctx context.Context) ([]string, error) {
	return nil, unsupported("JobStore.ListGroups")
}

// ---- GroupStore ----

type groupStore struct {
	client *Client
}

func (s *groupStore) Get(ctx context.Context, id string) (*cronsun.Group, error) {
	return nil, unsupported("GroupStore.Get")
}

func (s *groupStore) List(ctx context.Context) ([]*cronsun.Group, error) {
	var resp GroupsResponse
	if err := s.client.do(ctx, http.MethodGet, "/groups", nil, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Groups, nil
}

func (s *groupStore) Put(ctx context.Context, group *cronsun.Group) error {
	return unsupported("GroupStore.Put")
}

func (s *groupStore) Update(ctx context.Context, group *cronsun.Group, version int64) error {
	return unsupported("GroupStore.Update")
}

func (s *groupStore) Delete(ctx context.Context, id string) error {
	return unsupported("GroupStore.Delete")
}

func (s *groupStore) Count(ctx context.Context) (int64, error) {
	return 0, unsupported("GroupStore.Count")
}

// ---- NodeStore ----

type nodeStore struct {
	client *Client
}

func (s *nodeStore) Get(ctx context.Context, id string) (*cronsun.Node, error) {
	q := url.Values{}
	q.Set("id", id)
	var resp NodeResponse
	if err := s.client.do(ctx, http.MethodGet, "/nodes/get", q, nil, &resp); err != nil {
		return nil, err
	}
	if resp.Node == nil {
		return nil, cronsun.ErrNotFound
	}
	return resp.Node, nil
}

func (s *nodeStore) List(ctx context.Context) ([]*cronsun.Node, error) {
	var resp NodesResponse
	if err := s.client.do(ctx, http.MethodGet, "/nodes/list", nil, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Nodes, nil
}

func (s *nodeStore) Upsert(ctx context.Context, node *cronsun.Node) error {
	return s.client.do(ctx, http.MethodPost, "/nodes/upsert", nil, UpsertNodeRequest{Node: node}, nil)
}

func (s *nodeStore) Delete(ctx context.Context, id string) error {
	return s.client.do(ctx, http.MethodPost, "/nodes/delete", nil, DeleteNodeRequest{ID: id}, nil)
}

func (s *nodeStore) IsAlive(ctx context.Context, id string) (bool, error) {
	q := url.Values{}
	q.Set("id", id)
	var resp AliveResponse
	if err := s.client.do(ctx, http.MethodGet, "/nodes/is_alive", q, nil, &resp); err != nil {
		return false, err
	}
	return resp.Alive, nil
}

func (s *nodeStore) Touch(ctx context.Context, id string, ttl time.Duration) (bool, error) {
	var resp TouchNodeResponse
	err := s.client.do(ctx, http.MethodPost, "/nodes/touch", nil, TouchNodeRequest{ID: id, TTL: ttl}, &resp)
	if err != nil {
		return false, err
	}
	return resp.Touched, nil
}

// Heartbeat 合并节点续期与执行中任务刷新为一次控制面调用。
func (s *nodeStore) Heartbeat(ctx context.Context, id string, ttl time.Duration) (bool, error) {
	var resp TouchNodeResponse
	err := s.client.do(ctx, http.MethodPost, "/nodes/heartbeat", nil, TouchNodeRequest{ID: id, TTL: ttl}, &resp)
	if err != nil {
		return false, err
	}
	return resp.Touched, nil
}

func (s *nodeStore) MarkOffline(ctx context.Context, id string) (bool, error) {
	var resp ClaimedResponse
	err := s.client.do(ctx, http.MethodPost, "/nodes/mark_offline", nil, DeleteNodeRequest{ID: id}, &resp)
	if err != nil {
		return false, err
	}
	return resp.Claimed, nil
}

func (s *nodeStore) ListExpired(ctx context.Context) ([]*cronsun.Node, error) {
	var resp NodesResponse
	if err := s.client.do(ctx, http.MethodGet, "/nodes/list_expired", nil, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Nodes, nil
}

// ---- JobLogStore ----

type jobLogStore struct {
	client *Client
}

func (s *jobLogStore) Get(ctx context.Context, id string) (*cronsun.JobLog, error) {
	return nil, unsupported("JobLogStore.Get")
}

func (s *jobLogStore) List(ctx context.Context, filter cronsun.JobLogFilter, opts cronsun.LogListOptions) ([]*cronsun.JobLog, int, error) {
	return nil, 0, unsupported("JobLogStore.List")
}

func (s *jobLogStore) ListLatest(ctx context.Context, filter cronsun.JobLogFilter, opts cronsun.LogListOptions) ([]*cronsun.JobLatestLog, int, error) {
	return nil, 0, unsupported("JobLogStore.ListLatest")
}

func (s *jobLogStore) LatestByJobs(ctx context.Context, jobs []cronsun.JobRef) (map[string]*cronsun.JobLatestLog, error) {
	return nil, unsupported("JobLogStore.LatestByJobs")
}

func (s *jobLogStore) Create(ctx context.Context, logEntry *cronsun.JobLog) error {
	return s.client.do(ctx, http.MethodPost, "/job_logs/create", nil, CreateJobLogRequest{Log: logEntry}, nil)
}

// Report 合并上报执行日志与统计累计。
func (s *jobLogStore) Report(ctx context.Context, logEntry *cronsun.JobLog, date string, success bool) error {
	if s.client.batcher != nil {
		return s.client.batcher.enqueue(cronsun.JobLogReport{Log: logEntry, Date: date, Success: success})
	}
	return s.client.do(ctx, http.MethodPost, "/job_logs/report", nil, ReportJobLogRequest{
		Log:     logEntry,
		Date:    date,
		Success: success,
	}, nil)
}

// ReportBatch 将多条日志与统计合并为一次请求上报。
func (s *jobLogStore) ReportBatch(ctx context.Context, entries []cronsun.JobLogReport) error {
	return s.client.do(ctx, http.MethodPost, "/job_logs/report_batch", nil, buildReportBatch(entries), nil)
}

func (s *jobLogStore) Cleanup(ctx context.Context, now time.Time, expiration time.Duration) error {
	return unsupported("JobLogStore.Cleanup")
}

func (s *jobLogStore) UpdateNodeRefs(ctx context.Context, update cronsun.LogNodeRefUpdate) error {
	return unsupported("JobLogStore.UpdateNodeRefs")
}

func (s *jobLogStore) EnsureIndex(ctx context.Context) error {
	return nil
}

// ---- StatStore ----

type statStore struct {
	client *Client
}

func (s *statStore) JobStat(ctx context.Context) (*cronsun.StatExecuted, error) {
	return nil, unsupported("StatStore.JobStat")
}

func (s *statStore) JobDailyStats(ctx context.Context, begin, end time.Time) ([]*cronsun.StatExecuted, error) {
	return nil, unsupported("StatStore.JobDailyStats")
}

func (s *statStore) IncrJobStat(ctx context.Context, date string, success bool) error {
	return s.client.do(ctx, http.MethodPost, "/stats/incr", nil, IncrStatRequest{Date: date, Success: success}, nil)
}

// ---- SnapshotFetcher ----

type snapshotFetcher struct {
	client *Client
}

func (s *snapshotFetcher) FetchSnapshot(ctx context.Context, nodeID string, revision int64, revisionKnown bool) (*cronsun.NodeSnapshot, error) {
	var resp SnapshotResponse
	err := s.client.do(ctx, http.MethodPost, "/snapshot", nil, SnapshotRequest{
		NodeID:        nodeID,
		Revision:      revision,
		RevisionKnown: revisionKnown,
	}, &resp)
	if err != nil {
		return nil, err
	}
	if resp.NotModified {
		return &cronsun.NodeSnapshot{Revision: resp.Revision, NotModified: true}, nil
	}
	return &cronsun.NodeSnapshot{
		Revision: resp.Revision,
		Groups:   resp.Groups,
		Jobs:     resp.Jobs,
	}, nil
}

// ---- Coordinator ----

type coordinator struct {
	client *Client
}

type remoteLock struct {
	client *Client
	key    string
	token  string
	ttl    time.Duration

	mu       sync.Mutex
	released bool
}

func (l *remoteLock) KeepAlive(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return errors.New("lock has been released")
	}
	return l.client.do(ctx, http.MethodPost, "/locks/keepalive", nil, LockKeepAliveRequest{
		Key:   l.key,
		Token: l.token,
		TTL:   l.ttl,
	}, nil)
}

func (l *remoteLock) Unlock(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	l.released = true
	return l.client.do(ctx, http.MethodPost, "/locks/unlock", nil, LockUnlockRequest{
		Key:   l.key,
		Token: l.token,
	}, nil)
}

func (c *coordinator) Acquire(ctx context.Context, key string, ttl time.Duration) (cronsun.Lock, bool, error) {
	var resp LockAcquireResponse
	err := c.client.do(ctx, http.MethodPost, "/locks/acquire", nil, LockAcquireRequest{Key: key, TTL: ttl}, &resp)
	if err != nil {
		return nil, false, err
	}
	if !resp.OK {
		return nil, false, nil
	}
	return &remoteLock{client: c.client, key: key, token: resp.Token, ttl: ttl}, true, nil
}

func (c *coordinator) PutOnce(ctx context.Context, group, jobID, nodeID string) error {
	return c.client.do(ctx, http.MethodPost, "/instructions/once", nil, OnceRequest{
		Group:  group,
		JobID:  jobID,
		NodeID: nodeID,
	}, nil)
}

func (c *coordinator) PutCsctl(ctx context.Context, cmd *cronsun.CsctlCmd) error {
	return c.client.do(ctx, http.MethodPost, "/instructions/csctl", nil, CsctlRequest{Cmd: cmd}, nil)
}

func (c *coordinator) Notify(ctx context.Context, nodeID string, msg *cronsun.Message) error {
	return c.client.do(ctx, http.MethodPost, "/notices", nil, NotifyRequest{NodeID: nodeID, Message: msg}, nil)
}

func (c *coordinator) LatestInstructionID(ctx context.Context) (int64, error) {
	var resp IDResponse
	if err := c.client.do(ctx, http.MethodGet, "/instructions/latest", nil, nil, &resp); err != nil {
		return 0, err
	}
	return resp.ID, nil
}

func (c *coordinator) PollInstructions(ctx context.Context, afterID int64, limit int) ([]cronsun.Instruction, error) {
	q := url.Values{}
	q.Set("after_id", strconv.FormatInt(afterID, 10))
	q.Set("limit", strconv.Itoa(limit))
	var resp InstructionsResponse
	if err := c.client.do(ctx, http.MethodGet, "/instructions", q, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Instructions, nil
}

func (c *coordinator) LatestNoticeID(ctx context.Context) (int64, error) {
	var resp IDResponse
	if err := c.client.do(ctx, http.MethodGet, "/notices/latest", nil, nil, &resp); err != nil {
		return 0, err
	}
	return resp.ID, nil
}

func (c *coordinator) PollNotices(ctx context.Context, afterID int64, limit int) ([]cronsun.Notice, error) {
	q := url.Values{}
	q.Set("after_id", strconv.FormatInt(afterID, 10))
	q.Set("limit", strconv.Itoa(limit))
	var resp NoticesResponse
	if err := c.client.do(ctx, http.MethodGet, "/notices", q, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Notices, nil
}

func (c *coordinator) GetProc(ctx context.Context, proc *cronsun.Process) (*cronsun.Process, error) {
	return nil, unsupported("Coordinator.GetProc")
}

func (c *coordinator) ListProcs(ctx context.Context, nodeID string) ([]*cronsun.Process, error) {
	q := url.Values{}
	if nodeID != "" {
		q.Set("node_id", nodeID)
	}
	var resp ProcsResponse
	if err := c.client.do(ctx, http.MethodGet, "/procs/list", q, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Procs, nil
}

func (c *coordinator) PutProc(ctx context.Context, proc *cronsun.Process) error {
	return c.client.do(ctx, http.MethodPost, "/procs/put", nil, ProcRequest{Proc: proc}, nil)
}

func (c *coordinator) MarkProcKilled(ctx context.Context, proc *cronsun.Process) error {
	return c.client.do(ctx, http.MethodPost, "/procs/mark_killed", nil, ProcRequest{Proc: proc}, nil)
}

func (c *coordinator) DeleteProc(ctx context.Context, proc *cronsun.Process) error {
	return c.client.do(ctx, http.MethodPost, "/procs/delete", nil, ProcRequest{Proc: proc}, nil)
}

func (c *coordinator) CountRunning(ctx context.Context, nodeID, group, jobID string) (int64, error) {
	q := url.Values{}
	q.Set("node_id", nodeID)
	q.Set("group", group)
	q.Set("job_id", jobID)
	var resp CountRunningResponse
	if err := c.client.do(ctx, http.MethodGet, "/procs/count", q, nil, &resp); err != nil {
		return 0, err
	}
	return resp.Count, nil
}

func (c *coordinator) RefreshProcs(ctx context.Context, nodeID string) error {
	return c.client.do(ctx, http.MethodPost, "/procs/refresh", nil, RefreshProcsRequest{NodeID: nodeID}, nil)
}

// WatchEvents 阻塞监听控制面 SSE 推送，断线后按指数退避重连，直到 ctx 取消。
func (c *Client) WatchEvents(ctx context.Context, nodeID string, onConnect func(), onEvent func(cronsun.Event)) error {
	const (
		initialBackoff = time.Second
		maxBackoff     = 30 * time.Second
	)
	backoff := initialBackoff
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		connected, err := c.watchEventsOnce(ctx, nodeID, onConnect, onEvent)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			log.Warnf("nodeapi: event stream err: %s", err.Error())
		}
		if connected {
			backoff = initialBackoff
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func (c *Client) watchEventsOnce(ctx context.Context, nodeID string, onConnect func(), onEvent func(cronsun.Event)) (bool, error) {
	u := c.baseURL + "/events?node_id=" + url.QueryEscape(nodeID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody)
	if err != nil {
		return false, err
	}
	req.Header.Set(AuthHeader, "Bearer "+c.token)
	streamClient := &http.Client{Transport: c.http.Transport}
	resp, err := streamClient.Do(req)
	if err != nil {
		return false, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return false, fmt.Errorf("nodeapi: event stream status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if onConnect != nil {
		onConnect()
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 4096), 64*1024)
	var dataLines []string
	dispatch := func() {
		if len(dataLines) == 0 {
			return
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		var ev cronsun.Event
		if err := json.Unmarshal([]byte(payload), &ev); err != nil {
			return
		}
		if onEvent != nil && ev.Type != "" {
			onEvent(ev)
		}
	}
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			dispatch()
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if rest, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(rest))
		}
	}
	if err := scanner.Err(); err != nil {
		return true, err
	}
	return true, io.EOF
}
