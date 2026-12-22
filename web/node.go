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
	"github.com/shunfei/cronsun/log"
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
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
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

	if err := cronsun.DeleteGroupByID(groupID); err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	jobs, err := repo.Jobs.List(context.Background(), "")
	if err != nil {
		errstr := fmt.Sprintf("failed to fetch jobs after deleted node group[%s]: %s", groupID, err.Error())
		log.Errorf(errstr)
		outJSONWithCode(ctx.W, http.StatusInternalServerError, errstr)
		return
	}

	// update rule's node group
	for _, job := range jobs {
		update := false
		for j := range job.Rules {
			var ngs []string
			for _, gid := range job.Rules[j].GroupIDs {
				if gid != groupID {
					ngs = append(ngs, gid)
				}
			}
			if len(ngs) != len(job.Rules[j].GroupIDs) {
				job.Rules[j].GroupIDs = ngs
				update = true
			}
		}

		if update {
			if err := repo.Jobs.Update(context.Background(), job, job.Version); err != nil {
				log.Errorf("failed to update job[%s/%s]: %s", job.Group, job.ID, err.Error())
				continue
			}
		}
	}

	outJSONWithCode(ctx.W, http.StatusNoContent, nil)
}

func (n *Node) GetNodes(ctx *Context) {
	nodes, err := cronsun.GetNodes()
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	coord := cronsun.DefaultCoordinator()
	if coord == nil {
		log.Errorf("failed to fetch connected nodes: %s", cronsun.ErrNotInitialized.Error())
	} else {
		ids, err := coord.ListConnectedNodes(context.Background())
		if err == nil {
			connected := make(map[string]bool, len(ids))
			for _, id := range ids {
				connected[id] = true
			}
			for i := range nodes {
				nodes[i].Connected = connected[nodes[i].ID]
			}
		} else {
			log.Errorf("failed to fetch connected nodes: %s", err.Error())
		}
	}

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

	coord := cronsun.DefaultCoordinator()
	if coord == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	_, exists, err := coord.GetNodePresence(context.Background(), ip)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}
	if exists {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "can not remove a running node.")
		return
	}

	if err = cronsun.RemoveNode(ip); err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	// remove node from group
	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Groups == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	errmsg := "failed to remove node %s from groups, please remove it manually: %s"
	groups, err := repo.Groups.List(context.Background())
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, fmt.Sprintf(errmsg, ip, err.Error()))
		return
	}

	for _, g := range groups {
		nids := make([]string, 0, len(g.NodeIDs))
		for _, nid := range g.NodeIDs {
			if nid != ip {
				nids = append(nids, nid)
			}
		}
		if len(nids) == len(g.NodeIDs) {
			continue
		}
		g.NodeIDs = nids

		if err = repo.Groups.Update(context.Background(), g, g.Version); err != nil {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, fmt.Sprintf(errmsg, ip, err.Error()))
			return
		}
	}

	outJSONWithCode(ctx.W, http.StatusNoContent, nil)
}
