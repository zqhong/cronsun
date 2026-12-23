package node

import (
	"context"
	"slices"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

func (n *Node) csctlMatchNode(cmd *cronsun.CsctlCmd) bool {
	if len(cmd.Include) > 0 && !slices.Contains(cmd.Include, n.ID) {
		return false
	}
	return !slices.Contains(cmd.Exclude, n.ID)
}

func (n *Node) executCsctl(cmd *cronsun.CsctlCmd) error {
	if cmd == nil || cronsun.NodeCmdMax <= cmd.Cmd || cmd.Cmd <= cronsun.NodeCmdUnknown {
		log.Warnf("invalid csctl command: %+v", cmd)
		return cronsun.ErrInvalidNodeCmd
	}
	if !n.csctlMatchNode(cmd) {
		log.Infof("%s skip csctl command[%s], include=%v exclude=%v", n.String(), cmd.Cmd.String(), cmd.Include, cmd.Exclude)
		return nil
	}

	switch cmd.Cmd {
	case cronsun.NodeCmdRmOld:
		n.rmOldInfo()
	case cronsun.NodeCmdSync:
		n.syncNode()
	default:
		return cronsun.ErrInvalidNodeCmd
	}

	log.Infof("%s execute csctl command[%s] success", n.String(), cmd.Cmd.String())
	return nil
}

func (n *Node) syncNode() {
	repo := n.repository()
	if repo == nil || repo.Nodes == nil {
		log.Errorf("sync node err: %s", cronsun.ErrNotInitialized.Error())
		return
	}
	n.metaMu.Lock()
	cp := *n.Node
	n.metaMu.Unlock()
	// 使用独立超时上下文：节点停止流程中 nodeContext 已取消，仍需写回离线状态。
	ctx, cancel := context.WithTimeout(context.Background(), nodeDBTimeout)
	defer cancel()
	if err := repo.Nodes.Upsert(ctx, &cp); err != nil {
		log.Errorf("%s", err.Error())
	}
}

func (n *Node) rmOldInfo() {
	if repo := n.repository(); repo != nil && repo.Nodes != nil {
		_ = repo.Nodes.Delete(n.nodeContext(), n.IP)
	}
}
