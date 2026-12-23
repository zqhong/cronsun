package cmd

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os/exec"
	"strings"
	"time"

	cron2 "github.com/robfig/cron/v3"
	"github.com/spf13/cobra"

	"github.com/shunfei/cronsun"
)

type cron struct {
	timer string
	cmd   string
}

var importNodes string

func init() {
	ImportCmd.Flags().StringVar(&importNodes, "nodes", "", `the node ids that needs to run these imported job, 
				split by ',', e.g: '--nodes=aa,bb,cc', empty means no node will run`)
}

var ImportCmd = &cobra.Command{
	Use:   "import",
	Short: `it will load the job from the crontab, but you must to confirm you can execute 'crontab -l'`,
	Run: func(cmd *cobra.Command, args []string) {
		var nodeInclude []string
		if importNodes != "" {
			nodeInclude = strings.Split(importNodes, spliter)
		}

		ea := NewExitAction()
		crons, err := loadCrons()
		if err != nil {
			ea.Exitf("load crontab failed,err:%s", err.Error())
		}
		total := len(crons)
		var successCount int
		ea.After = func() {
			fmt.Printf("total:%d,success:%d,failed:%d\n", total, successCount, total-successCount)
			if err := cmd.Help(); err != nil {
				return
			}
		}
		//nolint:gosec // 仅用于生成导入任务名称后缀，不用于安全场景
		randGen := rand.New(rand.NewSource(time.Now().UnixNano()))

		for _, cron := range crons {
			job := newImportedJob(cronsun.NextID(), cron.timer, cron.cmd, nodeInclude, fmt.Sprintf("crontab-%d", randGen.Intn(10000)))
			if err := job.Check(); err != nil {
				ea.Exitf("job check error:%s", err.Error())
			}
			repo := cronsun.DefaultRepository()
			if repo == nil || repo.Jobs == nil {
				ea.Exitf("put job error:%s", cronsun.ErrNotInitialized.Error())
			}
			if err := repo.Jobs.Put(context.Background(), job); err != nil {
				ea.Exitf("put job error:%s", err.Error())
			}
			successCount++
			fmt.Printf("crontab-%s %s has import to the cronsun, the job id is:%s\n", cron.timer, cron.cmd, job.ID)
		}

		fmt.Printf("import finish,succes:%d\n", successCount)
	},
}

// newImportedJob 将标准 5 段 crontab 表达式转换为 6 段（含秒）的 JobRule。
// 秒字段固定为 0，避免 "* */5 * * * *" 这类表达式在匹配分钟内每秒执行。
func newImportedJob(id, timer, cmd string, nodeIDs []string, name string) *cronsun.Job {
	job := &cronsun.Job{
		ID:      id,
		Name:    name,
		Group:   "crontab",
		Command: cmd,
		Pause:   true,
	}
	jr := &cronsun.JobRule{
		ID:      id + "-r1",
		Timer:   "0 " + timer,
		NodeIDs: nodeIDs,
	}
	job.Rules = append(job.Rules, jr)
	return job
}

// splitCronLine 将 crontab 行拆成前 5 个时间字段与其余命令原文。
// 命令部分保留原始空白，避免破坏引号内空格等语义。
func splitCronLine(line string) (fields []string, cmd string) {
	rest := strings.TrimSpace(line)
	fields = make([]string, 0, 5)
	for len(fields) < 5 {
		rest = strings.TrimLeft(rest, " \t")
		if rest == "" {
			break
		}
		idx := strings.IndexAny(rest, " \t")
		if idx < 0 {
			fields = append(fields, rest)
			rest = ""
			break
		}
		fields = append(fields, rest[:idx])
		rest = rest[idx:]
	}
	return fields, strings.TrimSpace(rest)
}

func checkCrons(crons []string) (invalid []string) {
	for _, item := range crons {
		item = strings.TrimSpace(item)
		if item == "" || strings.HasPrefix(item, "#") {
			continue
		}
		expr, cmd := splitCronLine(item)
		if len(expr) < 5 || cmd == "" {
			invalid = append(invalid, item)
			continue
		}
		if _, err := cron2.ParseStandard(strings.Join(expr, " ")); err != nil {
			invalid = append(invalid, item)
		}
	}
	return
}

func loadCrons() (crons []cron, err error) {
	var b bytes.Buffer
	cmd := exec.Command("crontab", "-l")
	cmd.Stdout = &b
	cmd.Stderr = &b
	err = cmd.Run()
	if err != nil {
		return
	}

	result := strings.Split(b.String(), "\n")
	invalid := checkCrons(result)
	if len(invalid) > 0 {
		title := fmt.Sprintf("There are %d invalid cron expression,please check them at first.\n", len(invalid))
		err = fmt.Errorf("%s", title+strings.Join(invalid, "\n"))
		return
	}

	for _, item := range result {
		item = strings.TrimSpace(item)
		if item == "" || strings.HasPrefix(item, "#") {
			continue
		}
		fields, cmd := splitCronLine(item)
		if len(fields) < 5 || cmd == "" {
			continue
		}
		timer := strings.Join(fields[:5], " ")
		crons = append(crons, cron{timer, cmd})
	}
	return
}
