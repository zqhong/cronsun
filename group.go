package cronsun

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/shunfei/cronsun/conf"
)

// 结点类型分组
// 注册到 /cronsun/group/<id>
type Group struct {
	ID   string `json:"id"`
	Name string `json:"name"`

	NodeIDs []string `json:"nids"`
	// 分组版本号，用于乐观锁更新（对应原 etcd ModRevision 语义）
	Version int64 `json:"version,omitempty"`
}

func GetGroupByID(gid string) (g *Group, err error) {
	if gid == "" {
		return nil, ErrNotFound
	}
	repo := DefaultRepository()
	if repo == nil {
		return nil, ErrNotInitialized
	}
	return repo.Groups.Get(context.Background(), gid)
}

// GetGroups 获取包含 nid 的 group
// 如果 nid 为空，则获取所有的 group
func GetGroups(nid string) (groups map[string]*Group, err error) {
	repo := DefaultRepository()
	if repo == nil {
		return nil, ErrNotInitialized
	}
	list, err := repo.Groups.List(context.Background())
	if err != nil {
		return nil, err
	}

	groups = make(map[string]*Group, len(list))
	for _, group := range list {
		if nid == "" || group.Included(nid) {
			groups[group.ID] = group
		}
	}
	return groups, nil
}

// WatchGroups 监听节点分组变更。
func WatchGroups(ctx context.Context) (<-chan GroupEvent, error) {
	coord := DefaultCoordinator()
	if coord == nil {
		return nil, ErrNotInitialized
	}
	return coord.WatchGroups(ctx)
}

func parseGroupValue(key, value []byte, version int64) (*Group, error) {
	g := new(Group)
	if err := json.Unmarshal(value, g); err != nil {
		return nil, fmt.Errorf("group[%s] umarshal err: %s", string(key), err.Error())
	}
	g.Version = version
	return g, nil
}

func GetGroupFromKv(key, value []byte) (g *Group, err error) {
	return parseGroupValue(key, value, 0)
}

func DeleteGroupByID(id string) error {
	repo := DefaultRepository()
	if repo == nil {
		return ErrNotInitialized
	}
	return repo.Groups.Delete(context.Background(), id)
}

func GroupKey(id string) string {
	return conf.Config.Group + id
}

func (g *Group) Key() string {
	return GroupKey(g.ID)
}

// Put 保存分组；modRev 非 0 时作为乐观锁版本号，对应原 etcd PutWithModRev 语义。
func (g *Group) Put(modRev int64) error {
	repo := DefaultRepository()
	if repo == nil {
		return ErrNotInitialized
	}
	if modRev == 0 {
		return repo.Groups.Put(context.Background(), g)
	}
	return repo.Groups.Update(context.Background(), g, modRev)
}

func (g *Group) Check() error {
	g.ID = strings.TrimSpace(g.ID)
	if !IsValidAsKeyPath(g.ID) {
		return ErrIllegalNodeGroupID
	}

	g.Name = strings.TrimSpace(g.Name)
	if g.Name == "" {
		return ErrEmptyNodeGroupName
	}

	return nil
}

func (g *Group) Included(nid string) bool {
	for i, count := 0, len(g.NodeIDs); i < count; i++ {
		if nid == g.NodeIDs[i] {
			return true
		}
	}

	return false
}

// GetNodeGroups 按 ID 升序返回所有节点分组。
func GetNodeGroups() (list []*Group, err error) {
	repo := DefaultRepository()
	if repo == nil {
		return nil, ErrNotInitialized
	}
	return repo.Groups.List(context.Background())
}
