package node

import (
	"encoding/json"
	"slices"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

func (n *Node) executCsctlCmd(key, value []byte) error {
	cmd := &cronsun.CsctlCmd{}
	err := json.Unmarshal(value, cmd)
	if err != nil {
		log.Warnf("invalid csctl command[%s] value[%s], err: %s", string(key), string(value), err.Error())
		return err
	}

	return n.executCsctl(cmd)
}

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
	if err := repo.Nodes.Upsert(n.nodeContext(), n.Node); err != nil {
		log.Errorf(err.Error())
	}
}

func (n *Node) rmOldInfo() {
	if repo := n.repository(); repo != nil && repo.Nodes != nil {
		_ = repo.Nodes.Delete(n.nodeContext(), n.IP)
	}
	if coord := n.coordinator(); coord != nil {
		_ = coord.DeleteNodePresence(n.nodeContext(), n.IP)
	}
}
