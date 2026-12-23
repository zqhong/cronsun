package cronsun

import (
	"context"
	"errors"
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
type Node struct {
	ID       string `json:"id"`  // machine id
	PID      string `json:"pid"` // 进程 pid
	PIDFile  string `json:"-"`
	IP       string `json:"ip"` // node ip
	Hostname string `json:"hostname"`

	Version  string    `json:"version"`
	UpTime   time.Time `json:"up"`   // 启动时间
	DownTime time.Time `json:"down"` // 上次关闭时间

	Alived    bool `json:"alived"`    // 是否可用
	Connected bool `json:"connected"` // 当 Alived 为 true 时有效，表示心跳是否正常
	// ExpireAt 为节点心跳过期时间；零值表示未上线。
	ExpireAt time.Time `json:"-"`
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

// Put 将节点元信息与在线过期时间写入节点仓储。
func (n *Node) Put(ctx context.Context) error {
	store, err := defaultNodeStore()
	if err != nil {
		return err
	}
	return store.Upsert(ctx, n)
}

// Del 将节点标记为离线并清除在线过期时间。
func (n *Node) Del(ctx context.Context) error {
	n.Alived = false
	n.ExpireAt = time.Time{}
	return n.Put(ctx)
}

// Exist 判断 node 是否已注册且本机进程存活，返回进程 pid 或 -1。
func (n *Node) Exist() (pid int, err error) {
	store, err := defaultNodeStore()
	if err != nil {
		return -1, err
	}
	node, err := store.Get(context.Background(), n.ID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return -1, nil
		}
		return -1, err
	}
	alive, err := store.IsAlive(context.Background(), n.ID)
	if err != nil {
		return -1, err
	}
	if !alive {
		return -1, nil
	}

	if pid, err = strconv.Atoi(node.PID); err != nil {
		return -1, nil //nolint:nilerr // 历史脏 PID 视为未注册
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
		log.Errorf("%s", err.Error())
		return
	}
	if err := store.Upsert(context.Background(), n); err != nil {
		log.Errorf("%s", err.Error())
	}
}

// RmOldInfo 清理旧版本(< 0.3.0)遗留的节点信息。
func (n *Node) RmOldInfo() {
	if store, err := defaultNodeStore(); err == nil {
		_ = store.Delete(context.Background(), n.IP)
	}
}
