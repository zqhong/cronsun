package cmd

import (
	"archive/zip"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/cobra"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

var (
	backupDir  string
	backupFile string
)

var BackupCmd = &cobra.Command{
	Use:   "backup",
	Short: "backup job & group data",
	Run: func(cmd *cobra.Command, args []string) {
		var err error
		ea := NewExitAction()

		backupDir = strings.TrimSpace(backupDir)
		if backupDir != "" {
			err = os.MkdirAll(backupDir, 0o750)
			if err != nil {
				ea.Exitf("failed to make directory %s, err: %s", backupDir, err)
			}
		}

		backupFile = strings.TrimSpace(backupFile)
		if backupFile == "" {
			backupFile = time.Now().Format("20060102_150405")
		}
		backupFile += ".zip"

		name := path.Join(backupDir, backupFile)
		f, err := os.OpenFile(name, os.O_TRUNC|os.O_CREATE|os.O_WRONLY, 0o600)
		ea.ExitOnErr(err)
		ea.Defer = func() {
			_ = f.Close()
			if err != nil {
				_ = os.Remove(name)
			}
		}

		waitForStore := [][]string{
			// [file name in  ZIP archive, key prefix in etcd]
			{"job", conf.Config.Cmd},
			{"node_group", conf.Config.Group},
		}
		zw := zip.NewWriter(f)

		for i := range waitForStore {
			zf, err := zw.Create(waitForStore[i][0])
			ea.ExitOnErr(err)
			ea.ExitOnErr(storeKvs(zf, waitForStore[i][1]))
		}

		ea.ExitOnErr(zw.Close())
	},
}

func init() {
	BackupCmd.Flags().StringVarP(&backupDir, "dir", "d", "", "the directory to store backup file")
	BackupCmd.Flags().StringVarP(&backupFile, "file", "f", "", "the backup file name")
}

type ExitAction struct {
	Defer func()
	After func()
}

func NewExitAction() *ExitAction {
	return &ExitAction{}
}

func (ea *ExitAction) ExitOnErr(err error) {
	if err != nil {
		_, f, l, _ := runtime.Caller(1)
		ea.Exitf("%s line %d: %s", f, l, err.Error())
	}
}

func (ea *ExitAction) Exitf(format string, v ...any) {
	if ea.Defer != nil {
		ea.Defer()
	}

	fmt.Printf(format+"\n", v...)

	if ea.After != nil {
		ea.After()
	}
	os.Exit(1)
}

var sizeBuf = make([]byte, 2+4) // key length(uint16) + value length(uint32)

func storeKvs(w io.Writer, keyPrefix string) error {
	gresp, err := cronsun.DefalutClient.Get(keyPrefix, clientv3.WithPrefix())
	if err != nil {
		return fmt.Errorf("failed to fetch %s from etcd: %w", keyPrefix, err)
	}

	prefixLen := len(keyPrefix)

	for i := range gresp.Kvs {
		key := gresp.Kvs[i].Key[prefixLen:]
		if len(key) > math.MaxUint16 {
			return fmt.Errorf("key %q is too long to backup", string(key))
		}
		if uint64(len(gresp.Kvs[i].Value)) > math.MaxUint32 {
			return fmt.Errorf("value of key %q is too long to backup", string(key))
		}
		binary.LittleEndian.PutUint16(sizeBuf[:2], uint16(len(key)))                //nolint:gosec // 长度已在上方校验
		binary.LittleEndian.PutUint32(sizeBuf[2:], uint32(len(gresp.Kvs[i].Value))) //nolint:gosec // 长度已在上方校验

		// length of key
		if _, err = w.Write(sizeBuf[:2]); err != nil {
			return err
		}
		if _, err = w.Write(key); err != nil {
			return err
		}

		// length of value
		if _, err = w.Write(sizeBuf[2:]); err != nil {
			return err
		}
		if _, err = w.Write(gresp.Kvs[i].Value); err != nil {
			return err
		}
	}

	return nil
}
