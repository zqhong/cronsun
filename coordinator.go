package cronsun

import (
	"context"
	"time"
)

// 指令/通知类型，对应 instructions.kind。
const (
	InstructionOnce   = "once"
	InstructionCsctl  = "csctl"
	InstructionNotice = "notice"
)

// Instruction 是落库的待消费控制指令，自增 ID 用作轮询游标。
type Instruction struct {
	ID        int64
	Kind      string
	Payload   string
	CreatedAt time.Time
}

// Notice 是落库的待消费通知消息（如任务失败告警），与控制指令分表存储。
type Notice struct {
	ID        int64
	Payload   string
	CreatedAt time.Time
}

// OnceEvent 表示一次马上执行任务的请求。
type OnceEvent struct {
	Group  string `json:"group"`
	JobID  string `json:"jobId"`
	NodeID string `json:"nodeId"` // 为空表示任务所在的所有节点都执行
}

// Lock 是分布式锁句柄。
type Lock interface {
	// KeepAlive 为锁续期。
	KeepAlive(ctx context.Context) error
	// Unlock 释放锁。
	Unlock(ctx context.Context) error
}

// Locker 封装分布式锁的获取语义。
type Locker interface {
	// Acquire 尝试获取 key 对应的锁，ttl 为租约时长。
	// 获取成功返回锁句柄与 true；已被占用返回 nil, false, nil。
	Acquire(ctx context.Context, key string, ttl time.Duration) (Lock, bool, error)
}

// LockTokenLocker 暴露无状态的 token 锁操作，供控制面代理节点加锁请求。
type LockTokenLocker interface {
	// AcquireToken 尝试加锁并返回持有者 token。
	AcquireToken(ctx context.Context, key string, ttl time.Duration) (token string, ok bool, err error)
	// KeepAliveToken 为指定 token 持有的锁续期。
	KeepAliveToken(ctx context.Context, key, token string, ttl time.Duration) error
	// UnlockToken 释放指定 token 持有的锁。
	UnlockToken(ctx context.Context, key, token string) error
}

// Coordinator 聚合分布式协调语义：分布式锁、低频指令轮询与执行中任务状态。
type Coordinator interface {
	Locker

	PutOnce(ctx context.Context, group, jobID, nodeID string) error
	PutCsctl(ctx context.Context, cmd *CsctlCmd) error
	Notify(ctx context.Context, nodeID string, msg *Message) error

	// LatestInstructionID 返回当前最大指令 ID，消费者启动时以此作为起始游标。
	LatestInstructionID(ctx context.Context) (int64, error)
	// PollInstructions 返回 ID 大于 afterID 的控制指令（once/csctl），按 ID 升序，最多 limit 条。
	PollInstructions(ctx context.Context, afterID int64, limit int) ([]Instruction, error)

	// LatestNoticeID 返回当前最大通知 ID，通知消费者启动时以此作为起始游标。
	LatestNoticeID(ctx context.Context) (int64, error)
	// PollNotices 返回 ID 大于 afterID 的通知，按 ID 升序，最多 limit 条。
	PollNotices(ctx context.Context, afterID int64, limit int) ([]Notice, error)

	// 执行中任务信息（短生命周期状态）。
	GetProc(ctx context.Context, proc *Process) (*Process, error)
	// ListProcs 列出执行中的任务；nodeID 为空时列出所有节点。
	ListProcs(ctx context.Context, nodeID string) ([]*Process, error)
	PutProc(ctx context.Context, proc *Process) error
	// MarkProcKilled 仅把仍存在的执行中记录标记为已强杀，记录不存在或已过期时返回 ErrNotFound，
	// 避免任务刚结束时用 Upsert 重新插入幽灵记录。
	MarkProcKilled(ctx context.Context, proc *Process) error
	DeleteProc(ctx context.Context, proc *Process) error
	CountRunning(ctx context.Context, nodeID, group, jobID string) (int64, error)
	// RefreshProcs 刷新指定节点执行中任务的过期时间，由节点心跳调用。
	RefreshProcs(ctx context.Context, nodeID string) error
}
