package cmd

import (
	"strings"
	"testing"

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
