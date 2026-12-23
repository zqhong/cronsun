package cmd

import (
	"archive/zip"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/shunfei/cronsun"
)

const (
	backupKindJob   = "job"
	backupKindGroup = "node_group"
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

		repo := cronsun.DefaultRepository()
		if repo == nil || repo.Jobs == nil || repo.Groups == nil {
			ea.Exitf("backup failed: %s", cronsun.ErrNotInitialized.Error())
		}

		zw := zip.NewWriter(f)

		for _, target := range []struct {
			name    string
			entries func() ([]backupEntry, error)
		}{
			{name: backupKindJob, entries: func() ([]backupEntry, error) { return collectJobEntries(repo) }},
			{name: backupKindGroup, entries: func() ([]backupEntry, error) { return collectGroupEntries(repo) }},
		} {
			var zf io.Writer
			zf, err = zw.Create(target.name)
			ea.ExitOnErr(err)
			var entries []backupEntry
			entries, err = target.entries()
			ea.ExitOnErr(err)
			ea.ExitOnErr(storeEntries(zf, entries))
		}

		err = zw.Close()
		ea.ExitOnErr(err)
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

type backupEntry struct {
	key   []byte
	value []byte
}

func collectJobEntries(repo *cronsun.Repository) ([]backupEntry, error) {
	jobs, err := repo.Jobs.List(context.Background(), "")
	if err != nil {
		return nil, fmt.Errorf("failed to fetch jobs: %w", err)
	}
	entries := make([]backupEntry, 0, len(jobs))
	for _, job := range jobs {
		cp := *job
		cp.Version = 0
		value, err := json.Marshal(&cp)
		if err != nil {
			return nil, err
		}
		entries = append(entries, backupEntry{
			key:   []byte(job.Group + "/" + job.ID),
			value: value,
		})
	}
	return entries, nil
}

func collectGroupEntries(repo *cronsun.Repository) ([]backupEntry, error) {
	groups, err := repo.Groups.List(context.Background())
	if err != nil {
		return nil, fmt.Errorf("failed to fetch node groups: %w", err)
	}
	entries := make([]backupEntry, 0, len(groups))
	for _, group := range groups {
		cp := *group
		cp.Version = 0
		value, err := json.Marshal(&cp)
		if err != nil {
			return nil, err
		}
		entries = append(entries, backupEntry{
			key:   []byte(group.ID),
			value: value,
		})
	}
	return entries, nil
}

func storeEntries(w io.Writer, entries []backupEntry) error {
	for i := range entries {
		key := entries[i].key
		value := entries[i].value
		if len(key) > math.MaxUint16 {
			return fmt.Errorf("key %q is too long to backup", string(key))
		}
		if uint64(len(value)) > math.MaxUint32 {
			return fmt.Errorf("value of key %q is too long to backup", string(key))
		}
		binary.LittleEndian.PutUint16(sizeBuf[:2], uint16(len(key)))   //nolint:gosec // 长度已在上方校验
		binary.LittleEndian.PutUint32(sizeBuf[2:], uint32(len(value))) //nolint:gosec // 长度已在上方校验

		// length of key
		if _, err := w.Write(sizeBuf[:2]); err != nil {
			return err
		}
		if _, err := w.Write(key); err != nil {
			return err
		}

		// length of value
		if _, err := w.Write(sizeBuf[2:]); err != nil {
			return err
		}
		if _, err := w.Write(value); err != nil {
			return err
		}
	}

	return nil
}
