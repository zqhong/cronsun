package nodeapi

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

const maxRequestBody = 8 << 20

// ssePingInterval 为 SSE 长连接的保活注释发送间隔，测试可覆盖。
var ssePingInterval = 25 * time.Second

// Handler 实现控制面提供给 node 的内部 API。
type Handler struct {
	token  string
	repo   *cronsun.Repository
	coord  cronsun.Coordinator
	broker *Broker
}

// NewHandler 创建 node 内部 API 处理器；token 为空时拒绝所有请求。
func NewHandler(token string, repo *cronsun.Repository, coord cronsun.Coordinator) http.Handler {
	return NewHandlerWithBroker(token, repo, coord, NewBroker())
}

// NewHandlerWithBroker 使用指定事件分发器创建处理器，便于控制面共享同一 broker 推送事件。
func NewHandlerWithBroker(token string, repo *cronsun.Repository, coord cronsun.Coordinator, broker *Broker) http.Handler {
	if broker == nil {
		broker = NewBroker()
	}
	h := &Handler{
		token:  strings.TrimSpace(token),
		repo:   repo,
		coord:  coord,
		broker: broker,
	}
	mux := http.NewServeMux()

	mux.HandleFunc("GET "+APIBase+"/events", h.handleEvents)
	mux.HandleFunc("POST "+APIBase+"/nodes/heartbeat", h.handleHeartbeatNode)
	mux.HandleFunc("POST "+APIBase+"/nodes/upsert", h.handleUpsertNode)
	mux.HandleFunc("POST "+APIBase+"/nodes/touch", h.handleTouchNode)
	mux.HandleFunc("POST "+APIBase+"/nodes/delete", h.handleDeleteNode)
	mux.HandleFunc("GET "+APIBase+"/nodes/get", h.handleGetNode)
	mux.HandleFunc("GET "+APIBase+"/nodes/is_alive", h.handleIsAlive)
	mux.HandleFunc("GET "+APIBase+"/nodes/list", h.handleListNodes)
	mux.HandleFunc("GET "+APIBase+"/nodes/list_expired", h.handleListExpiredNodes)
	mux.HandleFunc("POST "+APIBase+"/nodes/mark_offline", h.handleMarkOffline)

	mux.HandleFunc("GET "+APIBase+"/groups", h.handleListGroups)
	mux.HandleFunc("GET "+APIBase+"/jobs", h.handleListJobs)
	mux.HandleFunc("GET "+APIBase+"/job", h.handleGetJob)
	mux.HandleFunc("POST "+APIBase+"/snapshot", h.handleSnapshot)

	mux.HandleFunc("GET "+APIBase+"/instructions/latest", h.handleLatestInstructionID)
	mux.HandleFunc("GET "+APIBase+"/instructions", h.handlePollInstructions)
	mux.HandleFunc("POST "+APIBase+"/instructions/once", h.handlePutOnce)
	mux.HandleFunc("POST "+APIBase+"/instructions/csctl", h.handlePutCsctl)
	mux.HandleFunc("GET "+APIBase+"/notices/latest", h.handleLatestNoticeID)
	mux.HandleFunc("GET "+APIBase+"/notices", h.handlePollNotices)
	mux.HandleFunc("POST "+APIBase+"/notices", h.handleNotify)

	mux.HandleFunc("POST "+APIBase+"/procs/put", h.handlePutProc)
	mux.HandleFunc("POST "+APIBase+"/procs/delete", h.handleDeleteProc)
	mux.HandleFunc("POST "+APIBase+"/procs/mark_killed", h.handleMarkProcKilled)
	mux.HandleFunc("POST "+APIBase+"/procs/refresh", h.handleRefreshProcs)
	mux.HandleFunc("GET "+APIBase+"/procs/list", h.handleListProcs)
	mux.HandleFunc("GET "+APIBase+"/procs/count", h.handleCountRunning)

	mux.HandleFunc("POST "+APIBase+"/locks/acquire", h.handleAcquireLock)
	mux.HandleFunc("POST "+APIBase+"/locks/keepalive", h.handleKeepAliveLock)
	mux.HandleFunc("POST "+APIBase+"/locks/unlock", h.handleUnlockLock)

	mux.HandleFunc("POST "+APIBase+"/job_logs/create", h.handleCreateJobLog)
	mux.HandleFunc("POST "+APIBase+"/job_logs/report", h.handleReportJobLog)
	mux.HandleFunc("POST "+APIBase+"/job_logs/report_batch", h.handleReportJobLogBatch)
	mux.HandleFunc("POST "+APIBase+"/stats/incr", h.handleIncrJobStat)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !h.authorized(r) {
			writeError(w, http.StatusUnauthorized, CodeUnauthorized, errors.New("unauthorized"))
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// Broker 返回处理器使用的内部事件分发器。
func (h *Handler) Broker() *Broker {
	return h.broker
}

func (h *Handler) handleEvents(w http.ResponseWriter, r *http.Request) {
	nodeID := strings.TrimSpace(r.URL.Query().Get("node_id"))
	if nodeID == "" {
		writeError(w, http.StatusBadRequest, CodeInvalidRequest, errors.New("node_id is required"))
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, CodeInternal, errors.New("streaming not supported"))
		return
	}
	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream")
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("Connection", "keep-alive")
	hdr.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(": connected\n\n"))
	flusher.Flush()

	ch, unsubscribe := h.Broker().Subscribe(nodeID)
	defer unsubscribe()
	ticker := time.NewTicker(ssePingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if _, err := w.Write([]byte(": ping\n\n")); err != nil {
				return
			}
			flusher.Flush()
		case ev := <-ch:
			data, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (h *Handler) handleHeartbeatNode(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[TouchNodeRequest](w, r)
	if !ok {
		return
	}
	store, err := h.nodesOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	touched, err := store.Touch(r.Context(), req.ID, req.TTL)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if touched && h.coord != nil {
		if err := h.coord.RefreshProcs(r.Context(), req.ID); err != nil {
			log.Warnf("refresh procs for node[%s] err: %s", req.ID, err.Error())
		}
	}
	writeJSON(w, http.StatusOK, TouchNodeResponse{Touched: touched})
}

func (h *Handler) authorized(r *http.Request) bool {
	if h.token == "" {
		return false
	}
	header := strings.TrimSpace(r.Header.Get(AuthHeader))
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return false
	}
	got := strings.TrimSpace(strings.TrimPrefix(header, prefix))
	if len(got) != len(h.token) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(h.token)) == 1
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	if v == nil {
		w.WriteHeader(status)
		return
	}
	data, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func writeError(w http.ResponseWriter, status int, code string, err error) {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	writeJSON(w, status, ErrorResponse{Error: msg, Code: code})
}

func errorInfo(err error) (status int, code string) {
	switch {
	case errors.Is(err, cronsun.ErrNotFound):
		return http.StatusNotFound, CodeNotFound
	case errors.Is(err, cronsun.ErrLockLost):
		return http.StatusGone, CodeLockLost
	case errors.Is(err, cronsun.ErrInvalidNodeCmd):
		return http.StatusBadRequest, CodeInvalidNodeCmd
	case errors.Is(err, cronsun.ErrInvalidID):
		return http.StatusBadRequest, CodeInvalidID
	case errors.Is(err, cronsun.ErrValueMayChanged):
		return http.StatusConflict, CodeValueMayChanged
	case errors.Is(err, cronsun.ErrNotInitialized):
		return http.StatusServiceUnavailable, CodeNotInitialized
	default:
		return http.StatusInternalServerError, CodeInternal
	}
}

func writeServiceError(w http.ResponseWriter, err error) {
	if err == nil {
		return
	}
	status, code := errorInfo(err)
	writeError(w, status, code, err)
}

func decodeJSON[T any](w http.ResponseWriter, r *http.Request) (T, bool) {
	var v T
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&v); err != nil {
		writeError(w, http.StatusBadRequest, CodeInvalidRequest, err)
		return v, false
	}
	return v, true
}

func queryInt64(r *http.Request, key string, def int64) int64 {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return def
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return def
	}
	return n
}

func (h *Handler) repoOrErr() (*cronsun.Repository, error) {
	if h.repo == nil {
		return nil, cronsun.ErrNotInitialized
	}
	return h.repo, nil
}

func (h *Handler) coordOrErr() (cronsun.Coordinator, error) {
	if h.coord == nil {
		return nil, cronsun.ErrNotInitialized
	}
	return h.coord, nil
}

func (h *Handler) nodesOrErr() (cronsun.NodeStore, error) {
	repo, err := h.repoOrErr()
	if err != nil {
		return nil, err
	}
	if repo.Nodes == nil {
		return nil, cronsun.ErrNotInitialized
	}
	return repo.Nodes, nil
}

func (h *Handler) jobsOrErr() (cronsun.JobStore, error) {
	repo, err := h.repoOrErr()
	if err != nil {
		return nil, err
	}
	if repo.Jobs == nil {
		return nil, cronsun.ErrNotInitialized
	}
	return repo.Jobs, nil
}

func (h *Handler) groupsOrErr() (cronsun.GroupStore, error) {
	repo, err := h.repoOrErr()
	if err != nil {
		return nil, err
	}
	if repo.Groups == nil {
		return nil, cronsun.ErrNotInitialized
	}
	return repo.Groups, nil
}

func (h *Handler) handleUpsertNode(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[UpsertNodeRequest](w, r)
	if !ok {
		return
	}
	if req.Node == nil {
		writeError(w, http.StatusBadRequest, CodeInvalidRequest, errors.New("node is required"))
		return
	}
	store, err := h.nodesOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if err := store.Upsert(r.Context(), req.Node); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleTouchNode(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[TouchNodeRequest](w, r)
	if !ok {
		return
	}
	store, err := h.nodesOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	touched, err := store.Touch(r.Context(), req.ID, req.TTL)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, TouchNodeResponse{Touched: touched})
}

func (h *Handler) handleDeleteNode(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[DeleteNodeRequest](w, r)
	if !ok {
		return
	}
	store, err := h.nodesOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if err := store.Delete(r.Context(), req.ID); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleGetNode(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	store, err := h.nodesOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	node, err := store.Get(r.Context(), id)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, NodeResponse{Node: node})
}

func (h *Handler) handleIsAlive(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	store, err := h.nodesOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	alive, err := store.IsAlive(r.Context(), id)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, AliveResponse{Alive: alive})
}

func (h *Handler) handleListNodes(w http.ResponseWriter, r *http.Request) {
	store, err := h.nodesOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	nodes, err := store.List(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, NodesResponse{Nodes: nodes})
}

func (h *Handler) handleListExpiredNodes(w http.ResponseWriter, r *http.Request) {
	store, err := h.nodesOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	nodes, err := store.ListExpired(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, NodesResponse{Nodes: nodes})
}

func (h *Handler) handleMarkOffline(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[DeleteNodeRequest](w, r)
	if !ok {
		return
	}
	store, err := h.nodesOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	claimed, err := store.MarkOffline(r.Context(), req.ID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ClaimedResponse{Claimed: claimed})
}

func (h *Handler) handleListGroups(w http.ResponseWriter, r *http.Request) {
	store, err := h.groupsOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	groups, err := store.List(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, GroupsResponse{Groups: groups})
}

func (h *Handler) handleListJobs(w http.ResponseWriter, r *http.Request) {
	group := strings.TrimSpace(r.URL.Query().Get("group"))
	store, err := h.jobsOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	jobs, err := store.List(r.Context(), group)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, JobsResponse{Jobs: jobs})
}

func (h *Handler) handleGetJob(w http.ResponseWriter, r *http.Request) {
	group := strings.TrimSpace(r.URL.Query().Get("group"))
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	store, err := h.jobsOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	job, err := store.Get(r.Context(), group, id)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, JobResponse{Job: job})
}

func filterRunnableJobs(jobs []*cronsun.Job, groups []*cronsun.Group, nodeID string) []*cronsun.Job {
	groupMap := make(map[string]*cronsun.Group, len(groups))
	for _, g := range groups {
		if g != nil {
			groupMap[g.ID] = g
		}
	}
	out := make([]*cronsun.Job, 0, len(jobs))
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if job.IsRunOn(nodeID, groupMap) {
			out = append(out, job)
		}
	}
	return out
}

func (h *Handler) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[SnapshotRequest](w, r)
	if !ok {
		return
	}
	repo, err := h.repoOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if repo.Groups == nil || repo.Jobs == nil {
		writeServiceError(w, cronsun.ErrNotInitialized)
		return
	}
	ctx := r.Context()
	readRevision := func() (int64, bool) {
		if repo.Revision == nil {
			return 0, false
		}
		rev, err := repo.Revision.Revision(ctx)
		if err != nil {
			return 0, false
		}
		return rev, true
	}
	rev, hasRev := readRevision()
	if hasRev && req.RevisionKnown && req.Revision == rev {
		writeJSON(w, http.StatusOK, SnapshotResponse{NotModified: true, Revision: rev})
		return
	}

	var groups []*cronsun.Group
	var jobs []*cronsun.Job
	const maxAttempts = 3
	for attempt := range maxAttempts {
		groups, err = repo.Groups.List(ctx)
		if err != nil {
			writeServiceError(w, err)
			return
		}
		jobs, err = repo.Jobs.List(ctx, "")
		if err != nil {
			writeServiceError(w, err)
			return
		}
		revAfter, hasAfter := readRevision()
		if !hasRev && !hasAfter {
			// 版本信息不可用（未初始化/未实现），直接返回快照且 revision=0，
			// 节点不会据此跳过后续拉取。
			writeJSON(w, http.StatusOK, SnapshotResponse{
				Revision: 0,
				Groups:   groups,
				Jobs:     filterRunnableJobs(jobs, groups, req.NodeID),
			})
			return
		}
		if hasRev && hasAfter && revAfter == rev {
			writeJSON(w, http.StatusOK, SnapshotResponse{
				Revision: rev,
				Groups:   groups,
				Jobs:     filterRunnableJobs(jobs, groups, req.NodeID),
			})
			return
		}
		rev, hasRev = revAfter, hasAfter
		if attempt == maxAttempts-1 {
			break
		}
	}
	// 多次重试版本仍变化：返回当前快照但 revision 置 0，节点下轮会重新拉取。
	writeJSON(w, http.StatusOK, SnapshotResponse{
		Revision: 0,
		Groups:   groups,
		Jobs:     filterRunnableJobs(jobs, groups, req.NodeID),
	})
}

func (h *Handler) handleLatestInstructionID(w http.ResponseWriter, r *http.Request) {
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	id, err := coord.LatestInstructionID(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, IDResponse{ID: id})
}

func (h *Handler) handlePollInstructions(w http.ResponseWriter, r *http.Request) {
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	afterID := queryInt64(r, "after_id", 0)
	limit := int(queryInt64(r, "limit", 200))
	list, err := coord.PollInstructions(r.Context(), afterID, limit)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, InstructionsResponse{Instructions: list})
}

func (h *Handler) handlePutOnce(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[OnceRequest](w, r)
	if !ok {
		return
	}
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if err := coord.PutOnce(r.Context(), req.Group, req.JobID, req.NodeID); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handlePutCsctl(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[CsctlRequest](w, r)
	if !ok {
		return
	}
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if err := coord.PutCsctl(r.Context(), req.Cmd); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleLatestNoticeID(w http.ResponseWriter, r *http.Request) {
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	id, err := coord.LatestNoticeID(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, IDResponse{ID: id})
}

func (h *Handler) handlePollNotices(w http.ResponseWriter, r *http.Request) {
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	afterID := queryInt64(r, "after_id", 0)
	limit := int(queryInt64(r, "limit", 200))
	list, err := coord.PollNotices(r.Context(), afterID, limit)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, NoticesResponse{Notices: list})
}

func (h *Handler) handleNotify(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[NotifyRequest](w, r)
	if !ok {
		return
	}
	if req.Message == nil {
		writeError(w, http.StatusBadRequest, CodeInvalidRequest, errors.New("message is required"))
		return
	}
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if err := coord.Notify(r.Context(), req.NodeID, req.Message); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handlePutProc(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[ProcRequest](w, r)
	if !ok {
		return
	}
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if err := coord.PutProc(r.Context(), req.Proc); err != nil {
		if errors.Is(err, cronsun.ErrNotInitialized) {
			writeServiceError(w, err)
			return
		}
		writeError(w, http.StatusBadRequest, CodeInvalidRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleDeleteProc(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[ProcRequest](w, r)
	if !ok {
		return
	}
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if err := coord.DeleteProc(r.Context(), req.Proc); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleMarkProcKilled(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[ProcRequest](w, r)
	if !ok {
		return
	}
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if err := coord.MarkProcKilled(r.Context(), req.Proc); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleRefreshProcs(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[RefreshProcsRequest](w, r)
	if !ok {
		return
	}
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if err := coord.RefreshProcs(r.Context(), req.NodeID); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleListProcs(w http.ResponseWriter, r *http.Request) {
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	nodeID := strings.TrimSpace(r.URL.Query().Get("node_id"))
	procs, err := coord.ListProcs(r.Context(), nodeID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ProcsResponse{Procs: procs})
}

func (h *Handler) handleCountRunning(w http.ResponseWriter, r *http.Request) {
	coord, err := h.coordOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	q := r.URL.Query()
	n, err := coord.CountRunning(r.Context(), q.Get("node_id"), q.Get("group"), q.Get("job_id"))
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, CountRunningResponse{Count: n})
}

var errLockTokenUnsupported = errors.New("lock token operations unsupported")

func (h *Handler) tokenLocker() (cronsun.LockTokenLocker, error) {
	coord, err := h.coordOrErr()
	if err != nil {
		return nil, err
	}
	locker, ok := coord.(cronsun.LockTokenLocker)
	if !ok {
		return nil, errLockTokenUnsupported
	}
	return locker, nil
}

func (h *Handler) handleAcquireLock(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[LockAcquireRequest](w, r)
	if !ok {
		return
	}
	locker, err := h.tokenLocker()
	if err != nil {
		if errors.Is(err, errLockTokenUnsupported) {
			writeError(w, http.StatusNotImplemented, CodeUnsupported, err)
			return
		}
		writeServiceError(w, err)
		return
	}
	token, acquired, err := locker.AcquireToken(r.Context(), req.Key, req.TTL)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, LockAcquireResponse{OK: acquired, Token: token})
}

func (h *Handler) handleKeepAliveLock(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[LockKeepAliveRequest](w, r)
	if !ok {
		return
	}
	locker, err := h.tokenLocker()
	if err != nil {
		if errors.Is(err, errLockTokenUnsupported) {
			writeError(w, http.StatusNotImplemented, CodeUnsupported, err)
			return
		}
		writeServiceError(w, err)
		return
	}
	if err := locker.KeepAliveToken(r.Context(), req.Key, req.Token, req.TTL); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleUnlockLock(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[LockUnlockRequest](w, r)
	if !ok {
		return
	}
	locker, err := h.tokenLocker()
	if err != nil {
		if errors.Is(err, errLockTokenUnsupported) {
			writeError(w, http.StatusNotImplemented, CodeUnsupported, err)
			return
		}
		writeServiceError(w, err)
		return
	}
	if err := locker.UnlockToken(r.Context(), req.Key, req.Token); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleCreateJobLog(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[CreateJobLogRequest](w, r)
	if !ok {
		return
	}
	if req.Log == nil {
		writeError(w, http.StatusBadRequest, CodeInvalidRequest, errors.New("log is required"))
		return
	}
	repo, err := h.repoOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if repo.JobLogs == nil {
		writeServiceError(w, cronsun.ErrNotInitialized)
		return
	}
	if err := repo.JobLogs.Create(r.Context(), req.Log); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleReportJobLog(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[ReportJobLogRequest](w, r)
	if !ok {
		return
	}
	if req.Log == nil {
		writeError(w, http.StatusBadRequest, CodeInvalidRequest, errors.New("log is required"))
		return
	}
	repo, err := h.repoOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if repo.JobLogs == nil {
		writeServiceError(w, cronsun.ErrNotInitialized)
		return
	}
	ctx := r.Context()
	if err := repo.JobLogs.Create(ctx, req.Log); err != nil {
		writeServiceError(w, err)
		return
	}
	if repo.Stats != nil {
		if err := repo.Stats.IncrJobStat(ctx, req.Date, req.Success); err != nil {
			writeServiceError(w, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleReportJobLogBatch(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[ReportBatchRequest](w, r)
	if !ok {
		return
	}
	repo, err := h.repoOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if repo.JobLogs == nil {
		writeServiceError(w, cronsun.ErrNotInitialized)
		return
	}
	ctx := r.Context()
	for _, entry := range req.Entries {
		if entry.Log == nil {
			continue
		}
		if err := repo.JobLogs.Create(ctx, entry.Log); err != nil {
			if cronsun.IsUniqueViolation(err) {
				// 重试导致的重复日志：说明此前已落库（含统计），跳过以保持幂等。
				continue
			}
			writeServiceError(w, err)
			return
		}
		if repo.Stats != nil {
			if err := repo.Stats.IncrJobStat(ctx, entry.Date, entry.Success); err != nil {
				writeServiceError(w, err)
				return
			}
		}
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *Handler) handleIncrJobStat(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSON[IncrStatRequest](w, r)
	if !ok {
		return
	}
	repo, err := h.repoOrErr()
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if repo.Stats == nil {
		writeServiceError(w, cronsun.ErrNotInitialized)
		return
	}
	if err := repo.Stats.IncrJobStat(r.Context(), req.Date, req.Success); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}
