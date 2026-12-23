package cmd

import (
	"strings"
	"testing"
	"time"

	cron2 "github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckCrons(t *testing.T) {
	crontab := `
*/1 * * * * /usr/bine/echo hello 
* * * * * /usr/bin/ls 
* & * * * /usr/bin/php -v 
* * * * /usr/bin/go run main.go
`
	invalidCrons := checkCrons(strings.Split(crontab, "\n"))
	if len(invalidCrons) != 2 {
		t.Error("should have 2 cron expression,but get none.")
	}
	if invalidCrons[0] != "* & * * * /usr/bin/php -v" ||
		invalidCrons[1] != "* * * * /usr/bin/go run main.go" {
		t.Error("invalid cron expression should * & * * * /usr/bin/php -v and * * * * /usr/bin/go run main.go.")
	}
}

func TestCheckCronsHandlesEnvAndShortLines(t *testing.T) {
	crons := []string{
		`MAILTO=root`,
		`PATH=/usr/bin`,
		`* * * * *`,
		`* * * * * /bin/echo ok`,
	}
	invalid := checkCrons(crons)
	assert.Equal(t, []string{`MAILTO=root`, `PATH=/usr/bin`, `* * * * *`}, invalid)
}

func TestSplitCronLinePreservesCommandWhitespace(t *testing.T) {
	fields, cmd := splitCronLine("*/5\t*  * * *   /bin/echo  'a  b' ")
	require.Len(t, fields, 5)
	assert.Equal(t, []string{"*/5", "*", "*", "*", "*"}, fields)
	assert.Equal(t, "/bin/echo  'a  b'", cmd)
}

func TestNewImportedJobUsesZeroSecond(t *testing.T) {
	job := newImportedJob("import-job-id", "*/5 * * * *", "/bin/echo hi", []string{"n1"}, "imported")
	require.NotEmpty(t, job.ID)
	assert.Equal(t, "crontab", job.Group)
	assert.Equal(t, "imported", job.Name)
	assert.True(t, job.Pause)
	require.NoError(t, job.Check())
	require.Len(t, job.Rules, 1)
	assert.Equal(t, "0 */5 * * * *", job.Rules[0].Timer)
	assert.Equal(t, []string{"n1"}, job.Rules[0].NodeIDs)

	// 6 段表达式首字段为秒：必须在整分 0 秒触发，而不是匹配分钟内每秒触发。
	parser := cron2.NewParser(
		cron2.SecondOptional | cron2.Minute | cron2.Hour | cron2.Dom | cron2.Month | cron2.Dow | cron2.Descriptor,
	)
	schedule, err := parser.Parse(job.Rules[0].Timer)
	require.NoError(t, err)
	now := time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)
	assert.Equal(t, time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC), schedule.Next(now))
}
