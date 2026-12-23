package cronsun

import (
	"context"
	"sync"
	"time"
)

// 服务端推送给 node 的事件类型（仅作为轻量唤醒信号，节点收到后按本地游标/版本拉取或同步状态）。
const (
	EventConfigChanged = "config_changed"
	EventInstructions  = "instructions"
	EventProcKilled    = "kill"
)

// Event 是控制面推送给节点的轻量事件。
type Event struct {
	Type string `json:"type"`
}

// EventWatcher 由控制面 RPC 客户端实现，提供长连接事件推送。
// WatchEvents 应在连接建立/重连后调用 onConnect（用于补拉遗漏状态），并把服务端事件逐个交给 onEvent。
// 返回 error 时调用方会在退避后重试，ctx 取消时返回。
type EventWatcher interface {
	WatchEvents(ctx context.Context, nodeID string, onConnect func(), onEvent func(Event)) error
}

// NodeHeartbeater 可选地合并节点续期与执行中任务刷新为一次调用。
type NodeHeartbeater interface {
	Heartbeat(ctx context.Context, id string, ttl time.Duration) (bool, error)
}

// JobLogReport 是批量日志上报的单条记录，包含日志与统计信息。
type JobLogReport struct {
	Log     *JobLog
	Date    string
	Success bool
}

// JobLogBatchReporter 可选地支持批量上报执行日志与统计。
type JobLogBatchReporter interface {
	ReportBatch(ctx context.Context, entries []JobLogReport) error
}

var (
	hookMu            sync.RWMutex
	configChangedHook func()
	instructionsHook  func()
	procKilledHook    func(nodeID string)
)

// SetConfigChangedHook 注册任务/分组配置变更后的回调（由控制面进程设置，用于推送事件）。
func SetConfigChangedHook(fn func()) {
	hookMu.Lock()
	configChangedHook = fn
	hookMu.Unlock()
}

// SetInstructionsHook 注册控制指令写入后的回调（由控制面进程设置，用于推送事件）。
func SetInstructionsHook(fn func()) {
	hookMu.Lock()
	instructionsHook = fn
	hookMu.Unlock()
}

// SetProcKilledHook 注册执行中任务被标记强杀后的回调（由控制面进程设置，用于推送事件）。
func SetProcKilledHook(fn func(nodeID string)) {
	hookMu.Lock()
	procKilledHook = fn
	hookMu.Unlock()
}

// NotifyConfigChanged 通知配置已变更；未注册钩子时为空操作。
func NotifyConfigChanged() {
	hookMu.RLock()
	fn := configChangedHook
	hookMu.RUnlock()
	if fn != nil {
		fn()
	}
}

// NotifyInstructionsAvailable 通知有新的控制指令可消费；未注册钩子时为空操作。
func NotifyInstructionsAvailable() {
	hookMu.RLock()
	fn := instructionsHook
	hookMu.RUnlock()
	if fn != nil {
		fn()
	}
}

// NotifyProcKilled 通知指定节点有任务被标记强杀；未注册钩子时为空操作。
func NotifyProcKilled(nodeID string) {
	hookMu.RLock()
	fn := procKilledHook
	hookMu.RUnlock()
	if fn != nil {
		fn(nodeID)
	}
}
