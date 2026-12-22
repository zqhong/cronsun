package cronsun

import (
	"context"
	"os"
	"strconv"
	"syscall"
	"time"

	"github.com/shunfei/cronsun/log"
)

const (
	CollNode = "node"
)

// 执行 cron cmd 的进程
// 注册到 /cronsun/node/<id>
type Node struct {
	ID       string `bson:"_id" json:"id"`  // machine id
	PID      string `bson:"pid" json:"pid"` // 进程 pid
	PIDFile  string `bson:"-" json:"-"`
	IP       string `bson:"ip" json:"ip"` // node ip
	Hostname string `bson:"hostname" json:"hostname"`

	Version  string    `bson:"version" json:"version"`
	UpTime   time.Time `bson:"up" json:"up"`     // 启动时间
	DownTime time.Time `bson:"down" json:"down"` // 上次关闭时间

	Alived    bool `bson:"alived" json:"alived"` // 是否可用
	Connected bool `bson:"-" json:"connected"`   // 当 Alived 为 true 时有效，表示心跳是否正常
}

func (n *Node) String() string {
	return "node[" + n.ID + "] pid[" + n.PID + "]"
}

func defaultNodeStore() (NodeStore, error) {
	repo := DefaultRepository()
	if repo == nil || repo.Nodes == nil {
		return nil, ErrNotInitialized
	}
	return repo.Nodes, nil
}

func (n *Node) Put(ctx context.Context, lease Lease) error {
	coord := DefaultCoordinator()
	if coord == nil {
		return ErrNotInitialized
	}
	return coord.PutNodePresence(ctx, n.ID, n.PID, lease)
}

func (n *Node) Del(ctx context.Context) error {
	coord := DefaultCoordinator()
	if coord == nil {
		return ErrNotInitialized
	}
	return coord.DeleteNodePresence(ctx, n.ID)
}

// 判断 node 是否已注册，存在且进程存活则返回进程 pid，否则返回 -1。
func (n *Node) Exist() (pid int, err error) {
	coord := DefaultCoordinator()
	if coord == nil {
		return -1, ErrNotInitialized
	}

	pidStr, exists, err := coord.GetNodePresence(context.Background(), n.ID)
	if err != nil {
		return -1, err
	}
	if !exists {
		return -1, nil
	}

	if pid, err = strconv.Atoi(pidStr); err != nil {
		if err := coord.DeleteNodePresence(context.Background(), n.ID); err != nil {
			return -1, err
		}
		return -1, nil
	}

	p, err := os.FindProcess(pid)
	if err != nil {
		return -1, err
	}

	// TODO: 暂时不考虑 linux/unix 以外的系统
	if p != nil && p.Signal(syscall.Signal(0)) == nil {
		return pid, nil
	}

	return -1, nil
}

func GetNodes() (nodes []*Node, err error) {
	store, err := defaultNodeStore()
	if err != nil {
		return nil, err
	}
	return store.List(context.Background())
}

func GetNodesByID(id string) (node *Node, err error) {
	store, err := defaultNodeStore()
	if err != nil {
		return nil, err
	}
	return store.Get(context.Background(), id)
}

func RemoveNode(id string) error {
	store, err := defaultNodeStore()
	if err != nil {
		return err
	}
	return store.Delete(context.Background(), id)
}

func ISNodeAlive(id string) (bool, error) {
	store, err := defaultNodeStore()
	if err != nil {
		return false, err
	}
	return store.IsAlive(context.Background(), id)
}

// WatchNode 监听节点在线状态变更。
func WatchNode(ctx context.Context) (<-chan NodeEvent, error) {
	coord := DefaultCoordinator()
	if coord == nil {
		return nil, ErrNotInitialized
	}
	return coord.WatchNode(ctx)
}

// On 结点实例启动后记录存活信息
func (n *Node) On() {
	n.Alived, n.Version, n.UpTime = true, Version, time.Now()
	n.Sync()
}

// Down 结点实例停用后去掉存活信息
func (n *Node) Down() {
	n.Alived, n.DownTime = false, time.Now()
	n.Sync()
}

// Sync 同步节点信息到节点仓储。
func (n *Node) Sync() {
	store, err := defaultNodeStore()
	if err != nil {
		log.Errorf(err.Error())
		return
	}
	if err := store.Upsert(context.Background(), n); err != nil {
		log.Errorf(err.Error())
	}
}

// RmOldInfo 清理旧版本(< 0.3.0)遗留的节点信息。
func (n *Node) RmOldInfo() {
	if store, err := defaultNodeStore(); err == nil {
		_ = store.Delete(context.Background(), n.IP)
	}
	if coord := DefaultCoordinator(); coord != nil {
		_ = coord.DeleteNodePresence(context.Background(), n.IP)
	}
}
