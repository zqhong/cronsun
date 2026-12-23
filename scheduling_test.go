package cronsun

import (
	"os/user"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun/conf"
)

func mustSchedule(t *testing.T, spec string) cron.Schedule {
	t.Helper()

	sch, err := jobRuleParser.Parse(spec)
	require.NoError(t, err)
	return sch
}

func TestJobRuleValid(t *testing.T) {
	t.Run("keeps pre-set schedule", func(t *testing.T) {
		sch := mustSchedule(t, "* * * * * *")
		rule := &JobRule{Timer: "not a valid timer", Schedule: sch}

		require.NoError(t, rule.Valid())
		assert.Same(t, sch, rule.Schedule)
	})

	t.Run("empty timer returns ErrNilRule", func(t *testing.T) {
		rule := &JobRule{}

		err := rule.Valid()
		assert.ErrorIs(t, err, ErrNilRule)
		assert.Nil(t, rule.Schedule)
	})

	t.Run("invalid timer returns error", func(t *testing.T) {
		rule := &JobRule{Timer: "not a valid timer"}

		err := rule.Valid()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid JobRule")
		assert.Nil(t, rule.Schedule)
	})

	t.Run("wrong field count returns error", func(t *testing.T) {
		rule := &JobRule{Timer: "* * * *"}

		err := rule.Valid()
		require.Error(t, err)
		assert.Nil(t, rule.Schedule)
	})

	t.Run("six fields with seconds", func(t *testing.T) {
		rule := &JobRule{Timer: "0 * * * * *"}
		now := time.Now()

		require.NoError(t, rule.Valid())
		require.NotNil(t, rule.Schedule)
		next := rule.Schedule.Next(now)
		assert.True(t, next.After(now))
		assert.LessOrEqual(t, next.Sub(now), time.Minute)
	})

	t.Run("five fields without seconds", func(t *testing.T) {
		rule := &JobRule{Timer: "* * * * *"}
		now := time.Now()

		require.NoError(t, rule.Valid())
		require.NotNil(t, rule.Schedule)
		next := rule.Schedule.Next(now)
		assert.True(t, next.After(now))
		assert.LessOrEqual(t, next.Sub(now), time.Minute)
	})

	t.Run("descriptor", func(t *testing.T) {
		rule := &JobRule{Timer: "@hourly"}

		require.NoError(t, rule.Valid())
		assert.NotNil(t, rule.Schedule)
	})

	t.Run("every descriptor", func(t *testing.T) {
		rule := &JobRule{Timer: "@every 1h"}

		require.NoError(t, rule.Valid())
		require.NotNil(t, rule.Schedule)
		now := time.Now()
		next := rule.Schedule.Next(now)
		assert.True(t, next.After(now))
		assert.LessOrEqual(t, next.Sub(now), time.Hour)
	})
}

func TestJobGetNextRunTime(t *testing.T) {
	t.Run("no rules returns zero time", func(t *testing.T) {
		job := &Job{}
		assert.True(t, job.GetNextRunTime().IsZero())
	})

	t.Run("invalid timer returns zero time", func(t *testing.T) {
		job := &Job{Rules: []*JobRule{{ID: "r1", Timer: "invalid"}}}
		assert.True(t, job.GetNextRunTime().IsZero())
	})

	t.Run("invalid timer before valid timer returns zero time", func(t *testing.T) {
		job := &Job{Rules: []*JobRule{
			{ID: "r1", Timer: "invalid"},
			{ID: "r2", Timer: "* * * * * *"},
		}}
		assert.True(t, job.GetNextRunTime().IsZero())
	})

	t.Run("invalid timer after valid timer keeps valid next time", func(t *testing.T) {
		before := time.Now()
		job := &Job{Rules: []*JobRule{
			{ID: "r1", Timer: "* * * * * *"},
			{ID: "r2", Timer: "invalid"},
		}}

		next := job.GetNextRunTime()
		after := time.Now()
		require.False(t, next.IsZero())
		assert.True(t, next.After(before))
		assert.False(t, next.After(after.Add(time.Second)))
	})

	t.Run("seven field timer returns zero time", func(t *testing.T) {
		job := &Job{Rules: []*JobRule{{ID: "r1", Timer: "0 0 * * * * *"}}}
		assert.True(t, job.GetNextRunTime().IsZero())
	})

	t.Run("descriptor rule", func(t *testing.T) {
		before := time.Now()
		job := &Job{Rules: []*JobRule{{ID: "r1", Timer: "@hourly"}}}

		next := job.GetNextRunTime()
		after := time.Now()
		require.False(t, next.IsZero())
		assert.True(t, next.After(before))
		assert.False(t, next.After(after.Add(time.Hour)))
	})

	t.Run("every descriptor rule", func(t *testing.T) {
		before := time.Now()
		job := &Job{Rules: []*JobRule{{ID: "r1", Timer: "@every 1h"}}}

		next := job.GetNextRunTime()
		after := time.Now()
		require.False(t, next.IsZero())
		assert.True(t, next.After(after))
		assert.False(t, next.After(after.Add(time.Hour)))
		assert.Greater(t, next.Sub(before), 59*time.Minute)
	})

	t.Run("single every-second rule", func(t *testing.T) {
		before := time.Now()
		job := &Job{Rules: []*JobRule{{ID: "r1", Timer: "* * * * * *"}}}

		next := job.GetNextRunTime()
		after := time.Now()
		require.False(t, next.IsZero())
		assert.True(t, next.After(before))
		assert.False(t, next.After(after.Add(time.Second)))
	})

	t.Run("multiple rules earliest is first rule", func(t *testing.T) {
		before := time.Now()
		job := &Job{Rules: []*JobRule{
			{ID: "r1", Timer: "* * * * * *"},
			{ID: "r2", Timer: "0 0 1 1 *"},
		}}

		next := job.GetNextRunTime()
		after := time.Now()
		require.False(t, next.IsZero())
		assert.True(t, next.After(before))
		assert.False(t, next.After(after.Add(time.Second)))
	})

	t.Run("multiple rules earliest is later rule", func(t *testing.T) {
		before := time.Now()
		job := &Job{Rules: []*JobRule{
			{ID: "r1", Timer: "0 0 1 1 *"},
			{ID: "r2", Timer: "* * * * * *"},
			{ID: "r3", Timer: "0 * * * * *"},
		}}

		next := job.GetNextRunTime()
		after := time.Now()
		require.False(t, next.IsZero())
		assert.True(t, next.After(before))
		assert.False(t, next.After(after.Add(time.Second)))
	})

	t.Run("five-field rule", func(t *testing.T) {
		before := time.Now()
		job := &Job{Rules: []*JobRule{{ID: "r1", Timer: "* * * * *"}}}

		next := job.GetNextRunTime()
		after := time.Now()
		require.False(t, next.IsZero())
		assert.True(t, next.After(before))
		assert.False(t, next.After(after.Add(time.Minute)))
	})
}

type zeroSchedule struct{}

func (zeroSchedule) Next(time.Time) time.Time { return time.Time{} }

func TestCmdLockTTL(t *testing.T) {
	oldLockTTL := conf.Get().LockTTL
	t.Cleanup(func() { conf.Get().LockTTL = oldLockTTL })

	tests := []struct {
		name    string
		timer   string
		kind    int
		avgTime int64
		lockTTL int64
		want    int64
	}{
		{
			name:    "common every second lower bound",
			timer:   "* * * * * *",
			kind:    KindCommon,
			lockTTL: 300,
			want:    2,
		},
		{
			name:    "alone every second lower bound",
			timer:   "* * * * * *",
			kind:    KindAlone,
			lockTTL: 300,
			want:    2,
		},
		{
			name:    "interval every second lower bound",
			timer:   "* * * * * *",
			kind:    KindInterval,
			lockTTL: 300,
			want:    1,
		},
		{
			name:    "common every minute",
			timer:   "* * * * *",
			kind:    KindCommon,
			lockTTL: 300,
			want:    60,
		},
		{
			name:    "common capped by LockTTL",
			timer:   "* * * * *",
			kind:    KindCommon,
			lockTTL: 30,
			want:    30,
		},
		{
			name:    "common subtracts avg time",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: 5000,
			lockTTL: 300,
			want:    55,
		},
		{
			name:    "alone subtracts avg time",
			timer:   "* * * * *",
			kind:    KindAlone,
			avgTime: 5000,
			lockTTL: 300,
			want:    55,
		},
		{
			name:    "common subtracts partial avg time rounded up",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: 5500,
			lockTTL: 300,
			want:    54,
		},
		{
			name:    "common rounds sub-second avg time up",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: 500,
			lockTTL: 300,
			want:    59,
		},
		{
			name:    "common avg time just under period falls back to minimum",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: 59500,
			lockTTL: 300,
			want:    2,
		},
		{
			name:    "common ignores negative avg time",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: -500,
			lockTTL: 300,
			want:    60,
		},
		{
			name:    "avg time longer than period keeps period",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: 100000,
			lockTTL: 300,
			want:    60,
		},
		{
			name:    "avg time equal to period falls back to minimum",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: 60000,
			lockTTL: 300,
			want:    2,
		},
		{
			name:    "interval every minute",
			timer:   "* * * * *",
			kind:    KindInterval,
			lockTTL: 300,
			want:    58,
		},
		{
			name:    "interval capped by LockTTL",
			timer:   "* * * * *",
			kind:    KindInterval,
			lockTTL: 10,
			want:    10,
		},
		{
			name:    "common every ten seconds",
			timer:   "*/10 * * * * *",
			kind:    KindCommon,
			lockTTL: 300,
			want:    10,
		},
		{
			name:    "interval every ten seconds",
			timer:   "*/10 * * * * *",
			kind:    KindInterval,
			lockTTL: 300,
			want:    8,
		},
		{
			name:    "common hourly capped by LockTTL after subtracting avg time",
			timer:   "@hourly",
			kind:    KindCommon,
			avgTime: 5000,
			lockTTL: 300,
			want:    300,
		},
		{
			name:    "alone hourly capped by LockTTL after subtracting avg time",
			timer:   "@hourly",
			kind:    KindAlone,
			avgTime: 5000,
			lockTTL: 300,
			want:    300,
		},
		{
			name:    "interval hourly capped by LockTTL",
			timer:   "@hourly",
			kind:    KindInterval,
			lockTTL: 300,
			want:    300,
		},
		{
			name:    "common hourly subtracts avg time below LockTTL",
			timer:   "@hourly",
			kind:    KindCommon,
			avgTime: 3500000,
			lockTTL: 300,
			want:    100,
		},
		{
			name:    "alone hourly subtracts avg time below LockTTL",
			timer:   "@hourly",
			kind:    KindAlone,
			avgTime: 3500000,
			lockTTL: 300,
			want:    100,
		},
		{
			name:    "common hourly avg time longer than period capped by LockTTL",
			timer:   "@hourly",
			kind:    KindCommon,
			avgTime: 4000000,
			lockTTL: 300,
			want:    300,
		},
		{
			name:    "common exact second avg time is not rounded up",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: 1000,
			lockTTL: 300,
			want:    59,
		},
		{
			name:    "common one millisecond avg time rounds up",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: 1,
			lockTTL: 300,
			want:    59,
		},
		{
			name:    "common 999ms avg time rounds up",
			timer:   "* * * * *",
			kind:    KindCommon,
			avgTime: 999,
			lockTTL: 300,
			want:    59,
		},
		{
			name:    "alone partial avg time rounded up",
			timer:   "* * * * *",
			kind:    KindAlone,
			avgTime: 5500,
			lockTTL: 300,
			want:    54,
		},
		{
			name:    "alone avg time equal to period falls back to minimum",
			timer:   "* * * * *",
			kind:    KindAlone,
			avgTime: 60000,
			lockTTL: 300,
			want:    2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf.Get().LockTTL = tt.lockTTL
			cmd := &Cmd{
				Job: &Job{ID: "job1", Kind: tt.kind, AvgTime: tt.avgTime},
				JobRule: &JobRule{
					ID:       "r1",
					Timer:    tt.timer,
					Schedule: mustSchedule(t, tt.timer),
				},
			}

			assert.Equal(t, tt.want, cmd.lockTTL())
		})
	}

	t.Run("zero interval schedule returns zero", func(t *testing.T) {
		cmd := &Cmd{
			Job:     &Job{ID: "job1"},
			JobRule: &JobRule{ID: "r1", Schedule: zeroSchedule{}},
		}

		assert.Zero(t, cmd.lockTTL())
		assert.Nil(t, cmd.lock())
	})

	t.Run("newLock copies kind and ttl", func(t *testing.T) {
		conf.Get().LockTTL = 300
		cmd := &Cmd{
			Job: &Job{ID: "job1", Kind: KindInterval},
			JobRule: &JobRule{
				ID:       "r1",
				Timer:    "* * * * *",
				Schedule: mustSchedule(t, "* * * * *"),
			},
		}

		lk := cmd.newLock()
		require.NotNil(t, lk)
		assert.Equal(t, KindInterval, lk.kind)
		assert.Equal(t, int64(58), lk.ttl)
		assert.NotNil(t, lk.done)
	})
}

// 超出 Parallels 的分支会调用 j.Fail 写入执行日志并发送通知，依赖存储，
// 这里只覆盖允许执行与计数回收路径。
func TestJobLimitUnlimit(t *testing.T) {
	t.Run("disabled parallelism", func(t *testing.T) {
		job := &Job{}

		assert.False(t, job.limit())
		job.unlimit()
	})

	t.Run("limits to parallels and restores count", func(t *testing.T) {
		job := &Job{ID: "job1", Parallels: 2}
		job.Init("node1", "host1", "10.0.0.1")

		require.NotNil(t, job.Count)
		assert.Equal(t, int64(0), *job.Count)
		assert.Equal(t, "node1", job.runOn)
		assert.Equal(t, "host1", job.hostname)
		assert.Equal(t, "10.0.0.1", job.ip)

		assert.False(t, job.limit())
		assert.Equal(t, int64(1), *job.Count)
		assert.False(t, job.limit())
		assert.Equal(t, int64(2), *job.Count)

		job.unlimit()
		assert.Equal(t, int64(1), *job.Count)
		job.unlimit()
		assert.Equal(t, int64(0), *job.Count)
	})
}

func TestJobCmdsAndIsRunOn(t *testing.T) {
	groups := map[string]*Group{
		"g1": {ID: "g1", NodeIDs: []string{"n1"}},
		"g2": {ID: "g2", NodeIDs: []string{"n2"}},
	}

	tests := []struct {
		name       string
		nodeID     string
		groups     map[string]*Group
		rules      []*JobRule
		wantRunOn  bool
		wantRuleID []string
	}{
		{
			name:       "direct node match",
			nodeID:     "n1",
			groups:     groups,
			rules:      []*JobRule{{ID: "r1", NodeIDs: []string{"n1"}}},
			wantRunOn:  true,
			wantRuleID: []string{"r1"},
		},
		{
			name:      "direct node mismatch",
			nodeID:    "n1",
			groups:    groups,
			rules:     []*JobRule{{ID: "r1", NodeIDs: []string{"n2"}}},
			wantRunOn: false,
		},
		{
			name:       "group match",
			nodeID:     "n1",
			groups:     groups,
			rules:      []*JobRule{{ID: "r1", GroupIDs: []string{"g1"}}},
			wantRunOn:  true,
			wantRuleID: []string{"r1"},
		},
		{
			name:      "group mismatch",
			nodeID:    "n1",
			groups:    groups,
			rules:     []*JobRule{{ID: "r1", GroupIDs: []string{"g2"}}},
			wantRunOn: false,
		},
		{
			name:       "direct node match even if group mismatch",
			nodeID:     "n1",
			groups:     groups,
			rules:      []*JobRule{{ID: "r1", NodeIDs: []string{"n1"}, GroupIDs: []string{"g2"}}},
			wantRunOn:  true,
			wantRuleID: []string{"r1"},
		},
		{
			name:      "excluded node",
			nodeID:    "n1",
			groups:    groups,
			rules:     []*JobRule{{ID: "r1", NodeIDs: []string{"n1"}, ExcludeNodeIDs: []string{"n1"}}},
			wantRunOn: false,
		},
		{
			name:   "one rule excluded another rule still matches",
			nodeID: "n1",
			groups: groups,
			rules: []*JobRule{
				{ID: "r1", NodeIDs: []string{"n1"}, ExcludeNodeIDs: []string{"n1"}},
				{ID: "r2", NodeIDs: []string{"n1"}},
			},
			wantRunOn:  true,
			wantRuleID: []string{"r2"},
		},
		{
			name:       "exclude other node does not block",
			nodeID:     "n1",
			groups:     groups,
			rules:      []*JobRule{{ID: "r1", NodeIDs: []string{"n1"}, ExcludeNodeIDs: []string{"n2"}}},
			wantRunOn:  true,
			wantRuleID: []string{"r1"},
		},
		{
			name:       "multiple groups one matches",
			nodeID:     "n1",
			groups:     groups,
			rules:      []*JobRule{{ID: "r1", GroupIDs: []string{"g2", "g1"}}},
			wantRunOn:  true,
			wantRuleID: []string{"r1"},
		},
		{
			name:      "unknown group",
			nodeID:    "n1",
			groups:    groups,
			rules:     []*JobRule{{ID: "r1", GroupIDs: []string{"missing"}}},
			wantRunOn: false,
		},
		{
			name:       "nil groups with direct node match",
			nodeID:     "n1",
			groups:     nil,
			rules:      []*JobRule{{ID: "r1", NodeIDs: []string{"n1"}}},
			wantRunOn:  true,
			wantRuleID: []string{"r1"},
		},
		{
			name:      "no rules",
			nodeID:    "n1",
			groups:    groups,
			rules:     nil,
			wantRunOn: false,
		},
		{
			name:      "only exclude ids",
			nodeID:    "n1",
			groups:    groups,
			rules:     []*JobRule{{ID: "r1", ExcludeNodeIDs: []string{"n2"}}},
			wantRunOn: false,
		},
		{
			name:       "node and group both match yields single cmd",
			nodeID:     "n1",
			groups:     groups,
			rules:      []*JobRule{{ID: "r1", NodeIDs: []string{"n1"}, GroupIDs: []string{"g1"}}},
			wantRunOn:  true,
			wantRuleID: []string{"r1"},
		},
		{
			name:   "multiple matching rules",
			nodeID: "n1",
			groups: groups,
			rules: []*JobRule{
				{ID: "r1", NodeIDs: []string{"n1"}},
				{ID: "r2", GroupIDs: []string{"g1"}},
				{ID: "r3", GroupIDs: []string{"g2"}},
			},
			wantRunOn:  true,
			wantRuleID: []string{"r1", "r2"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{ID: "job1", Rules: tt.rules}

			cmds := job.Cmds(tt.nodeID, tt.groups)
			require.NotNil(t, cmds)
			require.Len(t, cmds, len(tt.wantRuleID))
			for _, ruleID := range tt.wantRuleID {
				cmdKey := (&Cmd{Job: job, JobRule: &JobRule{ID: ruleID}}).GetID()
				cmd, ok := cmds[cmdKey]
				require.True(t, ok, "missing cmd for rule %s", ruleID)
				assert.Same(t, job, cmd.Job)
				require.NotNil(t, cmd.JobRule)
				assert.Equal(t, ruleID, cmd.JobRule.ID)
			}
			assert.Equal(t, tt.wantRunOn, job.IsRunOn(tt.nodeID, tt.groups))
		})
	}

	t.Run("paused job has no cmds", func(t *testing.T) {
		job := &Job{
			ID:    "job1",
			Pause: true,
			Rules: []*JobRule{{ID: "r1", NodeIDs: []string{"n1"}}},
		}

		cmds := job.Cmds("n1", groups)
		require.NotNil(t, cmds)
		assert.Empty(t, cmds)
		// 当前 IsRunOn 不检查 Pause，仅用于判断节点是否命中规则
		assert.True(t, job.IsRunOn("n1", groups))
	})
}

func TestJobRuleIncluded(t *testing.T) {
	groups := map[string]*Group{
		"g1": {ID: "g1", NodeIDs: []string{"n1"}},
	}

	tests := []struct {
		name string
		rule *JobRule
		nid  string
		gs   map[string]*Group
		want bool
	}{
		{
			name: "direct node match",
			rule: &JobRule{NodeIDs: []string{"n1"}},
			nid:  "n1",
			gs:   groups,
			want: true,
		},
		{
			name: "group match",
			rule: &JobRule{GroupIDs: []string{"g1"}},
			nid:  "n1",
			gs:   groups,
			want: true,
		},
		{
			name: "group does not include node",
			rule: &JobRule{GroupIDs: []string{"g1"}},
			nid:  "n2",
			gs:   groups,
			want: false,
		},
		{
			name: "unknown group",
			rule: &JobRule{GroupIDs: []string{"missing"}},
			nid:  "n1",
			gs:   groups,
			want: false,
		},
		{
			name: "node mismatch but group match",
			rule: &JobRule{NodeIDs: []string{"n2"}, GroupIDs: []string{"g1"}},
			nid:  "n1",
			gs:   groups,
			want: true,
		},
		{
			name: "empty rule",
			rule: &JobRule{},
			nid:  "n1",
			gs:   groups,
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.rule.included(tt.nid, tt.gs))
		})
	}
}

func TestJobValid(t *testing.T) {
	oldSecurity := conf.Get().Security
	t.Cleanup(func() { conf.Get().Security = oldSecurity })

	t.Run("security disabled accepts valid rule and splits command", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: false}
		job := &Job{
			Command: "echo hello",
			User:    "anyone",
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}

		require.NoError(t, job.Valid())
		assert.Equal(t, []string{"echo", "hello"}, job.cmd)
		require.NotNil(t, job.Rules[0].Schedule)
	})

	t.Run("invalid rule timer", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: false}
		job := &Job{
			Command: "echo hello",
			Rules:   []*JobRule{{ID: "r1", Timer: "invalid"}},
		}

		err := job.Valid()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid JobRule")
	})

	t.Run("security users whitelist", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: true, Users: []string{"root"}}

		job := &Job{
			Command: "/bin/echo hello",
			User:    "other",
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}
		assert.ErrorIs(t, job.Valid(), ErrSecurityInvalidUser)

		job.User = "root"
		assert.NoError(t, job.Valid())
	})

	t.Run("security ext whitelist", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: true, Ext: []string{".sh"}}

		job := &Job{
			Command: "/bin/echo hello",
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}
		assert.ErrorIs(t, job.Valid(), ErrSecurityInvalidCmd)

		job = &Job{
			Command: "/opt/run.sh hello",
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}
		assert.NoError(t, job.Valid())
		assert.Equal(t, []string{"/opt/run.sh", "hello"}, job.cmd)
	})

	t.Run("security open with empty lists allows any user and command", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: true}

		job := &Job{
			Command: "/bin/echo hello",
			User:    "anyone",
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}
		assert.NoError(t, job.Valid())
	})

	t.Run("security open with empty users allows any user but checks ext", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: true, Ext: []string{".sh"}}

		job := &Job{
			Command: "/bin/echo hello",
			User:    "anyone",
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}
		assert.ErrorIs(t, job.Valid(), ErrSecurityInvalidCmd)

		job = &Job{
			Command: "/opt/task.sh hello",
			User:    "anyone",
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}
		assert.NoError(t, job.Valid())
	})

	t.Run("security open with empty ext allows any command but checks users", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: true, Users: []string{"root"}}

		job := &Job{
			Command: "/bin/echo hello",
			User:    "other",
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}
		assert.ErrorIs(t, job.Valid(), ErrSecurityInvalidUser)

		job = &Job{
			Command: "/bin/echo hello",
			User:    "root",
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}
		assert.NoError(t, job.Valid())
	})

	t.Run("reuses pre-split command instead of splitting again", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: true, Ext: []string{".sh"}}

		job := &Job{
			Command: "/bin/echo ignored",
			cmd:     []string{"/opt/preset.sh", "arg"},
			Rules:   []*JobRule{{ID: "r1", Timer: "* * * * * *"}},
		}
		require.NoError(t, job.Valid())
		assert.Equal(t, []string{"/opt/preset.sh", "arg"}, job.cmd)
	})

	t.Run("later invalid rule returns error", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: false}

		first := &JobRule{ID: "r1", Timer: "* * * * * *"}
		second := &JobRule{ID: "r2", Timer: "invalid"}
		third := &JobRule{ID: "r3", Timer: "@hourly"}
		job := &Job{
			Command: "echo hello",
			Rules:   []*JobRule{first, second, third},
		}

		err := job.Valid()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid JobRule")
		assert.NotNil(t, first.Schedule)
		assert.Nil(t, second.Schedule)
		assert.Nil(t, third.Schedule)
	})
}

func ensureIDGenerator(t *testing.T) {
	t.Helper()
	if generator == nil {
		require.NoError(t, initID())
	}
}

func TestJobCheck(t *testing.T) {
	oldSecurity := conf.Get().Security
	conf.Get().Security = &conf.Security{Open: false}
	t.Cleanup(func() { conf.Get().Security = oldSecurity })

	validRule := func() []*JobRule {
		return []*JobRule{{ID: "r1", Timer: "* * * * * *"}}
	}

	t.Run("illegal job id", func(t *testing.T) {
		job := &Job{ID: "bad/id", Name: "name", Command: "echo hi", Rules: validRule()}
		assert.ErrorIs(t, job.Check(), ErrIllegalJobID)

		job = &Job{ID: `bad\id`, Name: "name", Command: "echo hi", Rules: validRule()}
		assert.ErrorIs(t, job.Check(), ErrIllegalJobID)
	})

	t.Run("empty job name", func(t *testing.T) {
		job := &Job{ID: "job1", Name: "   ", Command: "echo hi", Rules: validRule()}
		assert.ErrorIs(t, job.Check(), ErrEmptyJobName)
	})

	t.Run("illegal job group name", func(t *testing.T) {
		job := &Job{ID: "job1", Name: "name", Group: "bad/group", Command: "echo hi", Rules: validRule()}
		assert.ErrorIs(t, job.Check(), ErrIllegalJobGroupName)
	})

	t.Run("empty command", func(t *testing.T) {
		job := &Job{ID: "job1", Name: "name", Command: "   ", Rules: validRule()}
		assert.ErrorIs(t, job.Check(), ErrEmptyJobCommand)
	})

	t.Run("empty rule timer", func(t *testing.T) {
		job := &Job{
			ID:      "job1",
			Name:    "name",
			Command: "echo hi",
			Rules:   []*JobRule{{ID: "r1"}},
		}
		assert.ErrorIs(t, job.Check(), ErrNilRule)
	})

	t.Run("invalid rule timer", func(t *testing.T) {
		job := &Job{
			ID:      "job1",
			Name:    "name",
			Command: "echo hi",
			Rules:   []*JobRule{{ID: "r1", Timer: "invalid"}},
		}
		err := job.Check()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid JobRule")
	})

	t.Run("normalizes fields and rule ids", func(t *testing.T) {
		ensureIDGenerator(t)

		existingRule := &JobRule{ID: "r1", Timer: "* * * * * *"}
		blankIDRule := &JobRule{ID: "   ", Timer: "0 * * * * *"}
		newIDRule := &JobRule{ID: "NEW-abc", Timer: "* * * * * *"}
		trimNewIDRule := &JobRule{ID: "  NEWxyz  ", Timer: "* * * * * *"}
		job := &Job{
			ID:            "  job1  ",
			Name:          "  job name  ",
			Group:         "   ",
			User:          "  alice  ",
			Command:       "echo hi",
			LogExpiration: -5,
			Rules:         []*JobRule{existingRule, blankIDRule, newIDRule, trimNewIDRule},
		}

		require.NoError(t, job.Check())
		assert.Equal(t, "job1", job.ID)
		assert.Equal(t, "job name", job.Name)
		assert.Equal(t, DefaultJobGroup, job.Group)
		assert.Equal(t, "alice", job.User)
		assert.Equal(t, 0, job.LogExpiration)
		assert.Equal(t, []string{"echo", "hi"}, job.cmd)
		assert.Equal(t, "r1", existingRule.ID)
		for i, rule := range job.Rules {
			assert.NotEmpty(t, rule.ID, "rule %d id", i)
			assert.False(t, strings.HasPrefix(rule.ID, "NEW"), "rule %d id should be regenerated", i)
			assert.NotNil(t, rule.Schedule, "rule %d schedule", i)
		}
		assert.NotEqual(t, "NEW-abc", newIDRule.ID)
		assert.NotEqual(t, "  NEWxyz  ", trimNewIDRule.ID)
		assert.NotEqual(t, blankIDRule.ID, newIDRule.ID)
		assert.NotEqual(t, newIDRule.ID, trimNewIDRule.ID)
	})

	t.Run("keeps custom group and positive log expiration", func(t *testing.T) {
		job := &Job{
			ID:            "job1",
			Name:          "name",
			Group:         "  custom  ",
			Command:       "echo hi",
			LogExpiration: 24,
			Rules:         validRule(),
		}

		require.NoError(t, job.Check())
		assert.Equal(t, "custom", job.Group)
		assert.Equal(t, 24, job.LogExpiration)
	})

	t.Run("whitespace job id is trimmed and allowed for new job", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: false}
		job := &Job{ID: "   ", Name: "name", Command: "echo hi", Rules: validRule()}

		require.NoError(t, job.Check())
		assert.Empty(t, job.ID)
	})

	t.Run("job group with backslash is illegal", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: false}
		job := &Job{ID: "job1", Name: "name", Group: `bad\group`, Command: "echo hi", Rules: validRule()}
		assert.ErrorIs(t, job.Check(), ErrIllegalJobGroupName)
	})

	t.Run("empty rules slice is allowed", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: false}
		job := &Job{ID: "job1", Name: "name", Command: "echo hi", Rules: []*JobRule{}}

		require.NoError(t, job.Check())
		assert.Equal(t, []string{"echo", "hi"}, job.cmd)
	})

	t.Run("nil rules is allowed", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: false}
		job := &Job{ID: "job1", Name: "name", Command: "echo hi"}

		require.NoError(t, job.Check())
		assert.Equal(t, []string{"echo", "hi"}, job.cmd)
	})

	t.Run("security open errors propagate", func(t *testing.T) {
		conf.Get().Security = &conf.Security{Open: true, Users: []string{"root"}, Ext: []string{".sh"}}

		job := &Job{ID: "job1", Name: "name", Command: "/bin/echo hi", User: "other", Rules: validRule()}
		assert.ErrorIs(t, job.Check(), ErrSecurityInvalidUser)

		job = &Job{ID: "job1", Name: "name", Command: "/bin/echo hi", User: "root", Rules: validRule()}
		assert.ErrorIs(t, job.Check(), ErrSecurityInvalidCmd)

		job = &Job{ID: "job1", Name: "name", Command: "/opt/task.sh hi", User: "root", Rules: validRule()}
		require.NoError(t, job.Check())
	})
}

func TestJobAlone(t *testing.T) {
	tests := []struct {
		name      string
		kind      int
		parallels int64
		want      int64
	}{
		{name: "common keeps parallels", kind: KindCommon, parallels: 3, want: 3},
		{name: "alone forces parallels to one", kind: KindAlone, parallels: 3, want: 1},
		{name: "alone sets zero parallels to one", kind: KindAlone, parallels: 0, want: 1},
		{name: "alone forces negative parallels to one", kind: KindAlone, parallels: -1, want: 1},
		{name: "interval keeps parallels", kind: KindInterval, parallels: 3, want: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{Kind: tt.kind, Parallels: tt.parallels}
			job.alone()
			assert.Equal(t, tt.want, job.Parallels)
		})
	}
}

func TestGetJobFromKv(t *testing.T) {
	oldSecurity := conf.Get().Security
	t.Cleanup(func() { conf.Get().Security = oldSecurity })
	conf.Get().Security = &conf.Security{Open: false}

	t.Run("valid alone job", func(t *testing.T) {
		value := []byte(`{
			"id": "job1",
			"name": "job",
			"group": "g1",
			"cmd": "echo hello",
			"kind": 1,
			"parallels": 3,
			"rules": [{"id": "r1", "timer": "* * * * * *"}]
		}`)

		job, err := GetJobFromKv([]byte("/cronsun/cmd/g1/job1"), value)
		require.NoError(t, err)
		require.NotNil(t, job)
		assert.Equal(t, "job1", job.ID)
		assert.Equal(t, "echo hello", job.Command)
		assert.Equal(t, KindAlone, job.Kind)
		assert.Equal(t, int64(1), job.Parallels)
		assert.Equal(t, []string{"echo", "hello"}, job.cmd)
		require.Len(t, job.Rules, 1)
		assert.NotNil(t, job.Rules[0].Schedule)
	})

	t.Run("valid non-alone job keeps parallels", func(t *testing.T) {
		value := []byte(`{
			"id": "job2",
			"cmd": "echo hi",
			"kind": 2,
			"parallels": 5,
			"rules": [{"id": "r1", "timer": "@hourly"}]
		}`)

		job, err := GetJobFromKv([]byte("key2"), value)
		require.NoError(t, err)
		require.NotNil(t, job)
		assert.Equal(t, KindInterval, job.Kind)
		assert.Equal(t, int64(5), job.Parallels)
		assert.Equal(t, []string{"echo", "hi"}, job.cmd)
	})

	t.Run("invalid json wraps key", func(t *testing.T) {
		_, err := GetJobFromKv([]byte("/cronsun/cmd/g1/job1"), []byte(`{"id":`))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "job[/cronsun/cmd/g1/job1] umarshal err")
	})

	t.Run("invalid rule timer returns error", func(t *testing.T) {
		value := []byte(`{"id":"job1","cmd":"echo hi","rules":[{"id":"r1","timer":"* * * *"}]}`)

		_, err := GetJobFromKv([]byte("/cronsun/cmd/g1/job1"), value)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid JobRule")
	})

	t.Run("empty rule timer returns ErrNilRule", func(t *testing.T) {
		value := []byte(`{"id":"job1","cmd":"echo hi","rules":[{"id":"r1"}]}`)

		_, err := GetJobFromKv([]byte("key"), value)
		require.ErrorIs(t, err, ErrNilRule)
	})
}

func TestGetGroupFromKv(t *testing.T) {
	t.Run("valid group", func(t *testing.T) {
		g, err := GetGroupFromKv(
			[]byte("/cronsun/group/g1"),
			[]byte(`{"id":"g1","name":"group1","nids":["n1","n2"]}`),
		)
		require.NoError(t, err)
		require.NotNil(t, g)
		assert.Equal(t, "g1", g.ID)
		assert.Equal(t, "group1", g.Name)
		assert.Equal(t, []string{"n1", "n2"}, g.NodeIDs)
	})

	t.Run("invalid json wraps key", func(t *testing.T) {
		_, err := GetGroupFromKv([]byte("/cronsun/group/g1"), []byte(`{"id":`))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "group[/cronsun/group/g1] umarshal err")
	})
}

func TestJobAvg(t *testing.T) {
	job := &Job{}
	start := time.Unix(1000, 0)

	job.Avg(start, start.Add(300*time.Millisecond))
	assert.Equal(t, int64(300), job.AvgTime)

	job.Avg(start, start.Add(500*time.Millisecond))
	assert.Equal(t, int64(400), job.AvgTime)
}

func TestJobShortName(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "short ascii", in: "short", want: "short"},
		{name: "ten ascii", in: "0123456789", want: "0123456789"},
		{name: "long ascii", in: "0123456789a", want: "0123456789..."},
		{name: "short unicode", in: "你好世界", want: "你好世界"},
		{name: "long unicode", in: strings.Repeat("中", 12), want: strings.Repeat("中", 10) + "..."},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{Name: tt.in}
			assert.Equal(t, tt.want, job.ShortName())
		})
	}
}

func TestGetIDFromKey(t *testing.T) {
	tests := []struct {
		key  string
		want string
	}{
		{key: "/cronsun/cmd/group1/job1", want: "job1"},
		{key: "job1", want: ""},
		{key: "a/b", want: "b"},
		{key: "a/b/", want: ""},
		{key: "/", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			assert.Equal(t, tt.want, GetIDFromKey(tt.key))
		})
	}
}

func TestIsValidAsKeyPath(t *testing.T) {
	assert.True(t, IsValidAsKeyPath("job1"))
	assert.True(t, IsValidAsKeyPath("job-1.name"))
	assert.False(t, IsValidAsKeyPath("job/1"))
	assert.False(t, IsValidAsKeyPath(`job\1`))
}

func TestGroupIncluded(t *testing.T) {
	group := &Group{ID: "g1", NodeIDs: []string{"n1", "n2"}}
	assert.True(t, group.Included("n1"))
	assert.True(t, group.Included("n2"))
	assert.False(t, group.Included("n3"))

	empty := &Group{ID: "g2"}
	assert.False(t, empty.Included("n1"))
}

func TestGroupCheck(t *testing.T) {
	group := &Group{ID: "  g1  ", Name: "  group  "}
	require.NoError(t, group.Check())
	assert.Equal(t, "g1", group.ID)
	assert.Equal(t, "group", group.Name)

	group = &Group{ID: "g1", Name: "   "}
	assert.ErrorIs(t, group.Check(), ErrEmptyNodeGroupName)

	group = &Group{ID: "g/1", Name: "group"}
	assert.ErrorIs(t, group.Check(), ErrIllegalNodeGroupID)
}

func TestNodeCmd(t *testing.T) {
	assert.Equal(t, "unknown", NodeCmdUnknown.String())
	assert.Equal(t, "unknown", NodeCmd(-1).String())
	assert.Equal(t, "unknown", NodeCmdMax.String())
	assert.Equal(t, "rmold", NodeCmdRmOld.String())
	assert.Equal(t, "sync", NodeCmdSync.String())

	cmd, err := ToNodeCmd("rmold")
	require.NoError(t, err)
	assert.Equal(t, NodeCmdRmOld, cmd)

	cmd, err = ToNodeCmd("sync")
	require.NoError(t, err)
	assert.Equal(t, NodeCmdSync, cmd)

	cmd, err = ToNodeCmd("unknown")
	assert.ErrorIs(t, err, ErrInvalidNodeCmd)
	assert.Equal(t, NodeCmdUnknown, cmd)

	cmd, err = ToNodeCmd("missing")
	assert.ErrorIs(t, err, ErrInvalidNodeCmd)
	assert.Equal(t, NodeCmdUnknown, cmd)
}

func TestLockerUnlock(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind int
	}{
		{name: "common returns without touching locker", kind: KindCommon},
		{name: "interval returns without touching locker", kind: KindInterval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan struct{})
			timer := time.NewTimer(time.Hour)
			t.Cleanup(func() { timer.Stop() })
			lk := &locker{kind: tc.kind, done: done, timer: timer}

			lk.unlock()

			select {
			case <-done:
				t.Fatal("unlock should not close done channel for non-alone locker")
			default:
			}
			assert.True(t, timer.Stop(), "unlock should not stop timer for non-alone locker")
		})
	}
}

func TestJobCreateCmdAttr(t *testing.T) {
	oldUID := _Uid
	t.Cleanup(func() { _Uid = oldUID })

	t.Run("empty user returns default attr", func(t *testing.T) {
		attr, err := (&Job{}).CreateCmdAttr()
		require.NoError(t, err)
		require.NotNil(t, attr)
		assert.True(t, attr.Setpgid)
		assert.Nil(t, attr.Credential)
	})

	t.Run("unknown user returns lookup error", func(t *testing.T) {
		attr, err := (&Job{User: "cronsun-test-no-such-user-9f3a2b"}).CreateCmdAttr()
		require.Error(t, err)
		var unknownErr user.UnknownUserError
		require.ErrorAs(t, err, &unknownErr)
		assert.Nil(t, attr)
	})

	current, curErr := user.Current()

	t.Run("valid user sets credential when uid differs", func(t *testing.T) {
		if curErr != nil {
			t.Skipf("cannot get current user: %v", curErr)
		}
		wantUID, err := strconv.Atoi(current.Uid)
		require.NoError(t, err)
		wantGID, err := strconv.Atoi(current.Gid)
		require.NoError(t, err)

		_Uid = wantUID + 1

		attr, err := (&Job{User: current.Username}).CreateCmdAttr()
		require.NoError(t, err)
		require.NotNil(t, attr)
		assert.True(t, attr.Setpgid)
		require.NotNil(t, attr.Credential)
		assert.Equal(t, uint32(wantUID), attr.Credential.Uid)
		assert.Equal(t, uint32(wantGID), attr.Credential.Gid)
	})

	t.Run("current process user leaves credential empty", func(t *testing.T) {
		if curErr != nil {
			t.Skipf("cannot get current user: %v", curErr)
		}
		wantUID, err := strconv.Atoi(current.Uid)
		require.NoError(t, err)

		_Uid = wantUID

		attr, err := (&Job{User: current.Username}).CreateCmdAttr()
		require.NoError(t, err)
		require.NotNil(t, attr)
		assert.True(t, attr.Setpgid)
		assert.Nil(t, attr.Credential)
	})
}

func TestKeys(t *testing.T) {
	oldCmd, oldGroup := conf.Get().Cmd, conf.Get().Group
	t.Cleanup(func() {
		conf.Get().Cmd, conf.Get().Group = oldCmd, oldGroup
	})
	conf.Get().Cmd = "/cronsun/cmd/"
	conf.Get().Group = "/cronsun/group/"

	job := &Job{ID: "job1", Group: "g1"}
	assert.Equal(t, "/cronsun/cmd/g1/job1", job.Key())
	assert.Equal(t, "/cronsun/cmd/g1/job1", JobKey("g1", "job1"))

	group := &Group{ID: "g1"}
	assert.Equal(t, "/cronsun/group/g1", group.Key())
	assert.Equal(t, "/cronsun/group/g1", GroupKey("g1"))
}

func TestGetProcFromKey(t *testing.T) {
	proc, err := GetProcFromKey("/cronsun/proc/node1/group1/job1/1234")
	require.NoError(t, err)
	assert.Equal(t, "node1", proc.NodeID)
	assert.Equal(t, "group1", proc.Group)
	assert.Equal(t, "job1", proc.JobID)
	assert.Equal(t, "1234", proc.ID)

	proc, err = GetProcFromKey("/a/b/c/d/e")
	require.NoError(t, err)
	assert.Equal(t, "b", proc.NodeID)
	assert.Equal(t, "c", proc.Group)
	assert.Equal(t, "d", proc.JobID)
	assert.Equal(t, "e", proc.ID)

	_, err = GetProcFromKey("/a/b/c")
	require.Error(t, err)
}
