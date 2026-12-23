package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/gorilla/mux"

	"github.com/shunfei/cronsun"
)

type Node struct{}

func (n *Node) UpdateGroup(ctx *Context) {
	g := cronsun.Group{}
	de := json.NewDecoder(ctx.R.Body)
	var err error
	if err = de.Decode(&g); err != nil {
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
		return
	}
	defer func() {
		_ = ctx.R.Body.Close()
	}()

	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Groups == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	successCode := http.StatusOK
	g.ID = strings.TrimSpace(g.ID)
	if g.ID == "" {
		successCode = http.StatusCreated
		g.ID = cronsun.NextID()
	}

	if err = g.Check(); err != nil {
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
		return
	}

	if g.Version > 0 {
		err = repo.Groups.Update(context.Background(), &g, g.Version)
	} else {
		err = repo.Groups.Put(context.Background(), &g)
	}
	if err != nil {
		switch {
		case errors.Is(err, cronsun.ErrNotFound):
			outJSONWithCode(ctx.W, http.StatusNotFound, err.Error())
		case errors.Is(err, cronsun.ErrValueMayChanged), cronsun.IsUniqueViolation(err):
			outJSONWithCode(ctx.W, http.StatusConflict, err.Error())
		default:
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		}
		return
	}

	outJSONWithCode(ctx.W, successCode, nil)
}

func (n *Node) GetGroups(ctx *Context) {
	list, err := cronsun.GetNodeGroups()
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	outJSON(ctx.W, list)
}

func (n *Node) GetGroupByGroupID(ctx *Context) {
	vars := mux.Vars(ctx.R)
	g, err := cronsun.GetGroupByID(vars["id"])
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			outJSONWithCode(ctx.W, http.StatusNotFound, nil)
			return
		}
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	if g == nil {
		outJSONWithCode(ctx.W, http.StatusNotFound, nil)
		return
	}
	outJSON(ctx.W, g)
}

func (n *Node) DeleteGroup(ctx *Context) {
	vars := mux.Vars(ctx.R)
	groupID := strings.TrimSpace(vars["id"])
	if groupID == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "empty node ground id.")
		return
	}

	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Groups == nil || repo.Jobs == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	jobs, err := repo.Jobs.List(context.Background(), "")
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	// 先从任务规则中移除该分组引用，全部成功后再删除分组，避免失败时留下悬空引用。
	for _, job := range jobs {
		if err := removeGroupFromJob(repo, job, groupID); err != nil {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
			return
		}
	}

	if err := cronsun.DeleteGroupByID(groupID); err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	outJSONWithCode(ctx.W, http.StatusNoContent, nil)
}

const refUpdateMaxRetries = 3

func removeGroupFromJob(repo *cronsun.Repository, job *cronsun.Job, groupID string) error {
	if job == nil {
		return nil
	}
	current := job
	for attempt := 0; ; attempt++ {
		changed := false
		for j := range current.Rules {
			if current.Rules[j] == nil {
				continue
			}
			old := current.Rules[j].GroupIDs
			ngs := make([]string, 0, len(old))
			for _, gid := range old {
				if gid != groupID {
					ngs = append(ngs, gid)
				}
			}
			if len(ngs) != len(old) {
				current.Rules[j].GroupIDs = ngs
				changed = true
			}
		}
		if !changed {
			return nil
		}
		err := repo.Jobs.Update(context.Background(), current, current.Version)
		if err == nil {
			return nil
		}
		if !errors.Is(err, cronsun.ErrValueMayChanged) && !cronsun.IsUniqueViolation(err) {
			return err
		}
		if attempt+1 >= refUpdateMaxRetries {
			return err
		}
		refreshed, getErr := repo.Jobs.Get(context.Background(), current.Group, current.ID)
		if getErr != nil {
			if errors.Is(getErr, cronsun.ErrNotFound) {
				return nil
			}
			return getErr
		}
		current = refreshed
	}
}

func removeNodeFromGroup(repo *cronsun.Repository, group *cronsun.Group, nodeID string) error {
	if group == nil {
		return nil
	}
	current := group
	for attempt := 0; ; attempt++ {
		nids := make([]string, 0, len(current.NodeIDs))
		for _, nid := range current.NodeIDs {
			if nid != nodeID {
				nids = append(nids, nid)
			}
		}
		if len(nids) == len(current.NodeIDs) {
			return nil
		}
		current.NodeIDs = nids
		err := repo.Groups.Update(context.Background(), current, current.Version)
		if err == nil {
			return nil
		}
		if !errors.Is(err, cronsun.ErrValueMayChanged) && !cronsun.IsUniqueViolation(err) {
			return err
		}
		if attempt+1 >= refUpdateMaxRetries {
			return err
		}
		refreshed, getErr := repo.Groups.Get(context.Background(), current.ID)
		if getErr != nil {
			if errors.Is(getErr, cronsun.ErrNotFound) {
				return nil
			}
			return getErr
		}
		current = refreshed
	}
}

func (n *Node) GetNodes(ctx *Context) {
	nodes, err := cronsun.GetNodes()
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	// Connected 由存储层按数据库时间计算，避免 Web 主机与节点时钟偏差造成误判。
	outJSONWithCode(ctx.W, http.StatusOK, nodes)
}

// DeleteNode force remove node (by ip) which state in offline or damaged.
func (n *Node) DeleteNode(ctx *Context) {
	vars := mux.Vars(ctx.R)
	ip := strings.TrimSpace(vars["ip"])
	if ip == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "node ip is required.")
		return
	}

	node, err := cronsun.GetNodesByID(ip)
	if err != nil && !errors.Is(err, cronsun.ErrNotFound) {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}
	if node != nil {
		alive, aliveErr := cronsun.ISNodeAlive(ip)
		if aliveErr != nil {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, aliveErr.Error())
			return
		}
		if alive {
			outJSONWithCode(ctx.W, http.StatusBadRequest, "can not remove a running node.")
			return
		}
	}

	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Groups == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	// 先从分组移除节点引用，全部成功后再删除节点，避免失败时分组残留已删除节点。
	groups, err := repo.Groups.List(context.Background())
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}
	for _, g := range groups {
		if err := removeNodeFromGroup(repo, g, ip); err != nil {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, fmt.Sprintf("failed to remove node %s from groups, please remove it manually: %s", ip, err.Error()))
			return
		}
	}

	if err = cronsun.RemoveNode(ip); err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			outJSONWithCode(ctx.W, http.StatusNotFound, err.Error())
		} else {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		}
		return
	}

	outJSONWithCode(ctx.W, http.StatusNoContent, nil)
}
