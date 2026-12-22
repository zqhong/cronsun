package cronsun

import (
	"context"
	"time"
)

// EventType 描述协调层 Watch 事件的类型。
type EventType int

const (
	EventCreate EventType = iota + 1
	EventModify
	EventDelete
)

// String 返回事件类型的可读名称。
func (t EventType) String() string {
	switch t {
	case EventCreate:
		return "create"
	case EventModify:
		return "modify"
	case EventDelete:
		return "delete"
	default:
		return unknownName
	}
}

// JobEvent 是任务变更事件。Create/Modify 时 Job 非空，Delete 时 ID 非空。
type JobEvent struct {
	Type EventType
	Job  *Job
	ID   string
}

// GroupEvent 是节点分组变更事件。Create/Modify 时 Group 非空，Delete 时 ID 非空。
type GroupEvent struct {
	Type  EventType
	Group *Group
	ID    string
}

// OnceEvent 表示一次马上执行任务的请求。
type OnceEvent struct {
	Group  string `json:"group"`
	JobID  string `json:"jobId"`
	NodeID string `json:"nodeId"` // 为空表示任务所在的所有节点都执行
}

// CsctlEvent 表示一条下发给节点的运维命令。
type CsctlEvent struct {
	Cmd *CsctlCmd
}

// ProcEvent 表示执行中任务信息的变更。
type ProcEvent struct {
	Type    EventType
	Process *Process
}

// NodeEvent 表示节点在线状态变更。PID 在 Create/Modify 时有效。
type NodeEvent struct {
	Type EventType
	ID   string
	PID  string
}

// Lease 是对租约的抽象，负责心跳与释放。
type Lease interface {
	// KeepAlive 续约一次。
	KeepAlive(ctx context.Context) error
	// Revoke 主动释放租约，关联的数据会被清理。
	Revoke(ctx context.Context) error
}

// LeaseManager 负责申请租约。
type LeaseManager interface {
	GrantLease(ctx context.Context, ttl time.Duration) (Lease, error)
}

// Lock 是分布式锁句柄。
type Lock interface {
	// KeepAlive 为锁关联的租约续期。
	KeepAlive(ctx context.Context) error
	// Unlock 释放锁及其租约。
	Unlock(ctx context.Context) error
}

// Locker 封装分布式锁的获取语义。
type Locker interface {
	// Acquire 尝试获取 key 对应的锁，ttl 为租约时长。
	// 获取成功返回锁句柄与 true；已被占用返回 nil, false, nil。
	Acquire(ctx context.Context, key string, ttl time.Duration) (Lock, bool, error)
}

// NodeOfflineAlertClaimer 是可选接口，用于多 Web 实例下节点掉线告警去重。
type NodeOfflineAlertClaimer interface {
	// ClaimNodeOffline 原子认领某节点的掉线告警，只有首次调用返回 true。
	ClaimNodeOffline(ctx context.Context, nodeID string) (bool, error)
}

// Coordinator 聚合分布式协调语义：Watch、通知、分布式锁、租约及在线状态。
type Coordinator interface {
	LeaseManager
	Locker

	WatchJobs(ctx context.Context) (<-chan JobEvent, error)
	WatchGroups(ctx context.Context) (<-chan GroupEvent, error)
	WatchOnce(ctx context.Context) (<-chan OnceEvent, error)
	WatchCsctl(ctx context.Context) (<-chan CsctlEvent, error)
	WatchProcs(ctx context.Context, nodeID string) (<-chan ProcEvent, error)
	WatchNode(ctx context.Context) (<-chan NodeEvent, error)
	WatchNotices(ctx context.Context) (<-chan *Message, error)

	PutOnce(ctx context.Context, group, jobID, nodeID string) error
	PutCsctl(ctx context.Context, cmd *CsctlCmd) error
	Notify(ctx context.Context, nodeID string, msg *Message) error

	// 节点在线状态（租约心跳驱动，类似原 etcd 临时 key）。
	PutNodePresence(ctx context.Context, nodeID, pid string, lease Lease) error
	GetNodePresence(ctx context.Context, nodeID string) (pid string, exists bool, err error)
	DeleteNodePresence(ctx context.Context, nodeID string) error
	ListConnectedNodes(ctx context.Context) ([]string, error)

	// 执行中任务信息（短生命周期状态）。
	GetProc(ctx context.Context, proc *Process) (*Process, error)
	// ListProcs 列出执行中的任务；nodeID 为空时列出所有节点。
	ListProcs(ctx context.Context, nodeID string) ([]*Process, error)
	PutProc(ctx context.Context, proc *Process, lease Lease) error
	DeleteProc(ctx context.Context, proc *Process) error
	CountRunning(ctx context.Context, nodeID, group, jobID string) (int64, error)
}
