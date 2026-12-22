package node

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

func TestNewNodeConfigError(t *testing.T) {
	n, err := NewNode(&conf.Conf{})
	require.Error(t, err)
	assert.Nil(t, n)
}

func TestNodePIDFile(t *testing.T) {
	t.Run("empty pid file is no-op", func(t *testing.T) {
		n := &Node{Node: &cronsun.Node{PID: "1234"}}

		require.NotPanics(t, func() {
			n.writePIDFile()
			n.removePIDFile()
		})
		assert.Empty(t, n.PIDFile)
	})

	t.Run("writes and removes pid file", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "nested", "cronnode.pid")
		n := &Node{Node: &cronsun.Node{PID: "4242", PIDFile: pidFile}}

		n.writePIDFile()

		data, err := os.ReadFile(pidFile)
		require.NoError(t, err)
		assert.Equal(t, "4242", string(data))

		n.removePIDFile()
		_, err = os.Stat(pidFile)
		assert.True(t, os.IsNotExist(err))
	})

	t.Run("directory pid file stores cronnode_pid inside", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "pid")
		n := &Node{Node: &cronsun.Node{PID: "7", PIDFile: dir + "/"}}

		n.writePIDFile()

		want := filepath.Join(dir, "cronnode_pid")
		assert.Equal(t, want, n.PIDFile)
		data, err := os.ReadFile(want)
		require.NoError(t, err)
		assert.Equal(t, "7", string(data))

		n.removePIDFile()
	})

	t.Run("remove missing pid file does not panic", func(t *testing.T) {
		n := &Node{Node: &cronsun.Node{PID: "7", PIDFile: filepath.Join(t.TempDir(), "missing.pid")}}

		require.NotPanics(t, func() { n.removePIDFile() })
	})
}
