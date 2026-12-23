package cronsun

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun/conf"
)

func TestJobCheckNormalizesAloneJobAndValidatesBounds(t *testing.T) {
	oldConf := conf.Get()
	cp := *oldConf
	cp.Security = &conf.Security{}
	cp.Lock = "/cronsun/lock/"
	conf.Set(&cp)
	t.Cleanup(func() { conf.Set(oldConf) })

	rule := func() []*JobRule {
		return []*JobRule{{ID: "r1", Timer: "* * * * * *"}}
	}

	t.Run("alone job forces parallels to one", func(t *testing.T) {
		job := &Job{ID: "job1", Name: "name", Command: "echo hi", Kind: KindAlone, Parallels: 5, Rules: rule()}
		require.NoError(t, job.Check())
		assert.Equal(t, int64(1), job.Parallels)
	})

	t.Run("negative parallels rejected", func(t *testing.T) {
		job := &Job{ID: "job1", Name: "name", Command: "echo hi", Parallels: -1, Rules: rule()}
		assert.ErrorIs(t, job.Check(), ErrJobParallelsNegative)
	})

	t.Run("negative timeout rejected", func(t *testing.T) {
		job := &Job{ID: "job1", Name: "name", Command: "echo hi", Timeout: -1, Rules: rule()}
		assert.ErrorIs(t, job.Check(), ErrJobTimeoutNegative)
	})
}

func TestJobCheckRejectsOversizedFieldsAndLockKey(t *testing.T) {
	oldConf := conf.Get()
	cp := *oldConf
	cp.Security = &conf.Security{}
	cp.Lock = "/cronsun/lock/"
	conf.Set(&cp)
	t.Cleanup(func() { conf.Set(oldConf) })

	rule := []*JobRule{{ID: "r1", Timer: "* * * * * *"}}

	t.Run("job id too long", func(t *testing.T) {
		job := &Job{ID: strings.Repeat("j", maxEntityKeyLen+1), Name: "name", Command: "echo hi", Rules: rule}
		assert.ErrorIs(t, job.Check(), ErrJobIDTooLong)
	})

	t.Run("job group too long", func(t *testing.T) {
		job := &Job{ID: "job1", Name: "name", Group: strings.Repeat("g", maxEntityKeyLen+1), Command: "echo hi", Rules: rule}
		assert.ErrorIs(t, job.Check(), ErrJobGroupTooLong)
	})

	t.Run("combined lock key too long", func(t *testing.T) {
		job := &Job{
			ID:      strings.Repeat("j", maxEntityKeyLen),
			Name:    "name",
			Group:   strings.Repeat("g", maxEntityKeyLen),
			Command: "echo hi",
			Rules:   rule,
		}
		assert.ErrorIs(t, job.Check(), ErrLockKeyTooLong)
	})

	t.Run("boundary lengths accepted when lock key fits", func(t *testing.T) {
		job := &Job{
			ID:      strings.Repeat("j", maxEntityKeyLen),
			Name:    "name",
			Group:   "g1",
			Command: "echo hi",
			Rules:   rule,
		}
		require.NoError(t, job.Check())
	})
}

func TestGroupCheckRejectsOversizedID(t *testing.T) {
	group := &Group{ID: strings.Repeat("g", maxEntityKeyLen+1), Name: "name"}
	assert.ErrorIs(t, group.Check(), ErrNodeGroupIDTooLong)
}
