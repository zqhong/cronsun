// Package nodeapi 提供 node 与控制面之间的内部 HTTP/JSON API。
// 控制面（web）暴露最小能力集合，node 通过该 API 完成注册、心跳、配置快照、指令、锁、进程与日志上报，
// 从而不再直连数据库。包本身不引入任何数据库驱动或 ORM 依赖，可安全地编入 node 二进制。
package nodeapi

import (
	"time"

	"github.com/shunfei/cronsun"
)

const (
	// APIBase 为内部节点 API 路径前缀。
	APIBase = "/api/node"
	// AuthHeader 为认证请求头，格式为 Bearer <token>。
	AuthHeader = "Authorization"
)

// 错误码，用于客户端把服务端错误还原为对应的 sentinel error。
const (
	CodeNotFound        = "not_found"
	CodeLockLost        = "lock_lost"
	CodeInvalidNodeCmd  = "invalid_node_cmd"
	CodeInvalidID       = "invalid_id"
	CodeValueMayChanged = "value_may_changed"
	CodeNotInitialized  = "not_initialized"
	CodeUnauthorized    = "unauthorized"
	CodeUnsupported     = "unsupported"
	CodeInvalidRequest  = "invalid_request"
	CodeInternal        = "internal"
)

type ErrorResponse struct {
	Error string `json:"error"`
	Code  string `json:"code,omitempty"`
}

type SnapshotRequest struct {
	NodeID        string `json:"node_id"`
	Revision      int64  `json:"revision"`
	RevisionKnown bool   `json:"revision_known"`
}

type SnapshotResponse struct {
	NotModified bool             `json:"not_modified,omitempty"`
	Revision    int64            `json:"revision"`
	Groups      []*cronsun.Group `json:"groups,omitempty"`
	Jobs        []*cronsun.Job   `json:"jobs,omitempty"`
}

type UpsertNodeRequest struct {
	Node *cronsun.Node `json:"node"`
}

type DeleteNodeRequest struct {
	ID string `json:"id"`
}

type TouchNodeRequest struct {
	ID  string        `json:"id"`
	TTL time.Duration `json:"ttl"`
}

type TouchNodeResponse struct {
	Touched bool `json:"touched"`
}

type NodeResponse struct {
	Node *cronsun.Node `json:"node,omitempty"`
}

type NodesResponse struct {
	Nodes []*cronsun.Node `json:"nodes"`
}

type AliveResponse struct {
	Alive bool `json:"alive"`
}

type ClaimedResponse struct {
	Claimed bool `json:"claimed"`
}

type GroupsResponse struct {
	Groups []*cronsun.Group `json:"groups"`
}

type JobsResponse struct {
	Jobs []*cronsun.Job `json:"jobs"`
}

type JobResponse struct {
	Job *cronsun.Job `json:"job,omitempty"`
}

type IDResponse struct {
	ID int64 `json:"id"`
}

type InstructionsResponse struct {
	Instructions []cronsun.Instruction `json:"instructions"`
}

type NoticesResponse struct {
	Notices []cronsun.Notice `json:"notices"`
}

type NotifyRequest struct {
	NodeID  string           `json:"node_id,omitempty"`
	Message *cronsun.Message `json:"message"`
}

type OnceRequest struct {
	Group  string `json:"group"`
	JobID  string `json:"job_id"`
	NodeID string `json:"node_id"`
}

type CsctlRequest struct {
	Cmd *cronsun.CsctlCmd `json:"cmd"`
}

type ProcRequest struct {
	Proc *cronsun.Process `json:"proc"`
}

type ProcsResponse struct {
	Procs []*cronsun.Process `json:"procs"`
}

type RefreshProcsRequest struct {
	NodeID string `json:"node_id"`
}

type CountRunningResponse struct {
	Count int64 `json:"count"`
}

type LockAcquireRequest struct {
	Key string        `json:"key"`
	TTL time.Duration `json:"ttl"`
}

type LockAcquireResponse struct {
	OK    bool   `json:"ok"`
	Token string `json:"token,omitempty"`
}

type LockKeepAliveRequest struct {
	Key   string        `json:"key"`
	Token string        `json:"token"`
	TTL   time.Duration `json:"ttl"`
}

type LockUnlockRequest struct {
	Key   string `json:"key"`
	Token string `json:"token"`
}

type ReportJobLogRequest struct {
	Log     *cronsun.JobLog `json:"log"`
	Date    string          `json:"date"`
	Success bool            `json:"success"`
}

type ReportBatchRequest struct {
	Entries []ReportJobLogRequest `json:"entries"`
}

type CreateJobLogRequest struct {
	Log *cronsun.JobLog `json:"log"`
}

type IncrStatRequest struct {
	Date    string `json:"date"`
	Success bool   `json:"success"`
}
