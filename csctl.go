package cronsun

import (
	"context"
	"errors"
)

const (
	NodeCmdUnknown NodeCmd = iota
	NodeCmdRmOld
	NodeCmdSync
	NodeCmdMax
)

const unknownName = "unknown"

var (
	ErrInvalidNodeCmd = errors.New("invalid node command")

	NodeCmds = []string{
		unknownName,
		"rmold",
		"sync",
	}
)

type NodeCmd int

func (cmd NodeCmd) String() string {
	if NodeCmdMax <= cmd || cmd <= NodeCmdUnknown {
		return unknownName
	}
	return NodeCmds[cmd]
}

func ToNodeCmd(cmd string) (NodeCmd, error) {
	for nc := NodeCmdUnknown + 1; nc < NodeCmdMax; nc++ {
		if cmd == NodeCmds[nc] {
			return nc, nil
		}
	}
	return NodeCmdUnknown, ErrInvalidNodeCmd
}

type CsctlCmd struct {
	// the command send to node
	Cmd NodeCmd `json:"Cmd"`
	// the node ids that needs to execute the command, empty means all node
	Include []string `json:"Include"`
	// the node ids that doesn't need to execute the command, empty means none
	Exclude []string `json:"Exclude"`
}

// 执行 csctl 发送的命令
// 注册到 /cronsun/csctl/<cmd>
func PutCsctl(cmd *CsctlCmd) error {
	if cmd == nil || NodeCmdMax <= cmd.Cmd || cmd.Cmd <= NodeCmdUnknown {
		return ErrInvalidNodeCmd
	}
	coord := DefaultCoordinator()
	if coord == nil {
		return ErrNotInitialized
	}
	return coord.PutCsctl(context.Background(), cmd)
}

// WatchCsctl 监听下发给节点的运维命令。
func WatchCsctl(ctx context.Context) (<-chan CsctlEvent, error) {
	coord := DefaultCoordinator()
	if coord == nil {
		return nil, ErrNotInitialized
	}
	return coord.WatchCsctl(ctx)
}
