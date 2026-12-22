package node

import (
	"encoding/json"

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

func (n *Node) executCsctl(cmd *cronsun.CsctlCmd) error {
	if cmd == nil || cronsun.NodeCmdMax <= cmd.Cmd || cmd.Cmd <= cronsun.NodeCmdUnknown {
		log.Warnf("invalid csctl command: %+v", cmd)
		return cronsun.ErrInvalidNodeCmd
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
