package nodeapi

import (
	"sync"

	"github.com/shunfei/cronsun"
)

// Broker 维护按节点划分的 SSE 订阅者，用于把控制面事件推送给 node。
// 事件只是轻量唤醒信号：节点收到后按本地 revision/游标拉取快照或指令，或同步 kill 状态。
type Broker struct {
	mu   sync.RWMutex
	subs map[string]map[chan cronsun.Event]struct{}
}

// NewBroker 创建事件分发器。
func NewBroker() *Broker {
	return &Broker{subs: make(map[string]map[chan cronsun.Event]struct{})}
}

// Subscribe 订阅指定节点的事件；返回取消函数用于断开时清理。
func (b *Broker) Subscribe(nodeID string) (ch <-chan cronsun.Event, cancel func()) {
	events := make(chan cronsun.Event, 16)
	ch = events
	b.mu.Lock()
	set := b.subs[nodeID]
	if set == nil {
		set = make(map[chan cronsun.Event]struct{})
		b.subs[nodeID] = set
	}
	set[events] = struct{}{}
	b.mu.Unlock()

	var once sync.Once
	cancel = func() {
		once.Do(func() {
			b.mu.Lock()
			if subs := b.subs[nodeID]; subs != nil {
				delete(subs, events)
				if len(subs) == 0 {
					delete(b.subs, nodeID)
				}
			}
			b.mu.Unlock()
		})
	}
	return ch, cancel
}

func sendEvent(ch chan cronsun.Event, ev cronsun.Event) {
	select {
	case ch <- ev:
	default:
		// 队列满说明消费者短暂阻塞；事件为可合并的唤醒信号，丢弃后仍有兜底轮询与后续事件。
	}
}

// PublishConfigChanged 广播配置变更事件给所有在线节点。
func (b *Broker) PublishConfigChanged() {
	b.publishAll(cronsun.Event{Type: cronsun.EventConfigChanged})
}

// PublishInstructions 广播指令可用事件给所有在线节点。
func (b *Broker) PublishInstructions() {
	b.publishAll(cronsun.Event{Type: cronsun.EventInstructions})
}

// PublishKill 向指定节点推送强杀事件。
func (b *Broker) PublishKill(nodeID string) {
	if nodeID == "" {
		return
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	for ch := range b.subs[nodeID] {
		sendEvent(ch, cronsun.Event{Type: cronsun.EventProcKilled})
	}
}

func (b *Broker) publishAll(ev cronsun.Event) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, subs := range b.subs {
		for ch := range subs {
			sendEvent(ch, ev)
		}
	}
}
