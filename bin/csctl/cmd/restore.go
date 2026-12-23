package cmd

import (
	"archive/zip"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"github.com/shunfei/cronsun"
)

var restoreFile string

func init() {
	RestoreCmd.Flags().StringVarP(&restoreFile, "file", "f", "", "the backup zip file")
}

var RestoreCmd = &cobra.Command{
	Use:   "restore",
	Short: "restore job & group data",
	Run: func(cmd *cobra.Command, args []string) {
		ea := NewExitAction()

		restoreFile = strings.TrimSpace(restoreFile)
		if restoreFile == "" {
			ea.Exitf("backup file is required")
		}

		r, err := zip.OpenReader(restoreFile)
		ea.ExitOnErr(err)
		ea.Defer = func() {
			_ = r.Close()
		}

		repo := cronsun.DefaultRepository()
		if repo == nil || repo.Jobs == nil || repo.Groups == nil {
			ea.Exitf("restore failed: %s", cronsun.ErrNotInitialized.Error())
		}

		for _, f := range r.File {
			switch f.Name {
			case backupKindJob, backupKindGroup:
			default:
				continue
			}

			rc, err := f.Open()
			ea.ExitOnErr(err)
			err = restoreKvs(rc, f.Name, repo)
			_ = rc.Close()
			ea.ExitOnErr(err)
		}
	},
}

// maxRestoreValueSize 限制单个备份 value 的最大体积，避免损坏文件触发巨额内存分配。
const maxRestoreValueSize uint32 = 64 << 20

func restoreKvs(r io.Reader, kind string, repo *cronsun.Repository) error {
	var keyLenBuf [2]byte
	var valLenBuf [4]byte
	for {
		// read length of key
		n, err := io.ReadFull(r, keyLenBuf[:])
		if errors.Is(err, io.EOF) && n == 0 {
			return nil
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return errors.New("unexpected data, the file may be broken")
		}
		if err != nil {
			return err
		}
		keyLen := binary.LittleEndian.Uint16(keyLenBuf[:])

		// read key
		key := make([]byte, keyLen)
		if _, err = io.ReadFull(r, key); err != nil {
			return fmt.Errorf("read key: %w", err)
		}

		// read length of value
		if _, err = io.ReadFull(r, valLenBuf[:]); err != nil {
			return fmt.Errorf("read value length: %w", err)
		}
		valLen := binary.LittleEndian.Uint32(valLenBuf[:])
		if valLen > maxRestoreValueSize {
			return fmt.Errorf("value length %d is too large (limit %d)", valLen, maxRestoreValueSize)
		}

		// read value
		value := make([]byte, valLen)
		if _, err = io.ReadFull(r, value); err != nil {
			return fmt.Errorf("read value: %w", err)
		}

		if err := restoreEntry(kind, string(key), value, repo); err != nil {
			fmt.Println("[Error] restore err:", err)
			fmt.Println("\tKind: ", kind)
			fmt.Println("\tKey: ", string(key))
			fmt.Println("\tValue: ", string(value))
		}
	}
}

func restoreEntry(kind, key string, value []byte, repo *cronsun.Repository) error {
	const maxRetries = 3
	var err error
	for retries := 1; retries <= maxRetries; retries++ {
		switch kind {
		case backupKindJob:
			job := cronsun.Job{}
			if err := json.Unmarshal(value, &job); err != nil {
				return err
			}
			group, id, ok := strings.Cut(key, "/")
			if ok {
				if job.Group == "" {
					job.Group = group
				}
				if job.ID == "" {
					job.ID = id
				}
			}
			err = repo.Jobs.Put(context.Background(), &job)
		case backupKindGroup:
			group := cronsun.Group{}
			if err := json.Unmarshal(value, &group); err != nil {
				return err
			}
			if group.ID == "" {
				group.ID = key
			}
			err = repo.Groups.Put(context.Background(), &group)
		default:
			return fmt.Errorf("unknown backup entry kind %q", kind)
		}
		if err == nil {
			return nil
		}
	}
	return err
}
