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

var (
	keyLenBuf = make([]byte, 2)
	valLenBuf = make([]byte, 4)
	keyBuf    = make([]byte, 256)
	valBuf    = make([]byte, 1024)
)

func fixRead(r io.Reader, p []byte) (int, error) {
	valLen, readLen := len(p), 0
	for readLen != valLen {
		n, err := r.Read(p[readLen:])
		readLen += n
		if err != nil {
			return readLen, err
		}
	}
	return readLen, nil
}

func restoreKvs(r io.Reader, kind string, repo *cronsun.Repository) error {
	for {
		// read length of key
		n, err := fixRead(r, keyLenBuf)
		if errors.Is(err, io.EOF) {
			if n != 0 {
				return errors.New("unexcepted data, the file may broken")
			}
			break
		}
		if err != nil {
			return err
		}
		keyLen := binary.LittleEndian.Uint16(keyLenBuf)

		// read key
		if _, err = fixRead(r, keyBuf[:keyLen]); err != nil {
			return err
		}
		key := string(keyBuf[:keyLen])

		// read length of value
		if _, err = fixRead(r, valLenBuf); err != nil {
			return err
		}
		valLen := binary.LittleEndian.Uint32(valLenBuf)

		// read value
		if len(valBuf) < int(valLen) {
			valBuf = make([]byte, valLen*2)
		}
		if _, err = fixRead(r, valBuf[:valLen]); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		value := valBuf[:valLen]

		if err := restoreEntry(kind, key, value, repo); err != nil {
			fmt.Println("[Error] restore err:", err)
			fmt.Println("\tKind: ", kind)
			fmt.Println("\tKey: ", key)
			fmt.Println("\tValue: ", string(value))
		}
	}

	return nil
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
