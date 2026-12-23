package node

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

func newTestNode() *Node {
	return &Node{
		Node:             &cronsun.Node{ID: "node1", Hostname: "host1", IP: "10.0.0.1"},
		Cron:             cron.New(cron.WithSeconds()),
		cronEntryIDIndex: make(map[string]cron.EntryID),
		jobs:             make(Jobs),
		groups:           make(Groups),
		cmds:             make(map[string]*cronsun.Cmd),
		link:             newLink(8),
		delIDs:           make(map[string]bool, 8),
	}
}

func mustTestRule(t *testing.T, id, timer string, groupIDs, nodeIDs, excludeIDs []string) *cronsun.JobRule {
	t.Helper()

	rule := &cronsun.JobRule{
		ID:             id,
		Timer:          timer,
		GroupIDs:       groupIDs,
		NodeIDs:        nodeIDs,
		ExcludeNodeIDs: excludeIDs,
	}
	require.NoError(t, rule.Valid())
	return rule
}

func newTestJob(id, group string, rules ...*cronsun.JobRule) *cronsun.Job {
	job := &cronsun.Job{
		ID:      id,
		Group:   group,
		Name:    id,
		Command: "echo hi",
		Rules:   rules,
	}
	job.Init("node1", "host1", "10.0.0.1")
	return job
}

func TestLink(t *testing.T) {
	t.Run("add creates group job and rule link", func(t *testing.T) {
		l := newLink(2)

		l.add("g1", "j1", "r1", "jobgroup")
		require.Contains(t, l, "g1")
		require.Contains(t, l["g1"], "jobgroup/j1")
		jl := l["g1"]["jobgroup/j1"]
		require.NotNil(t, jl)
		assert.Equal(t, "jobgroup", jl.gname)
		assert.Equal(t, map[string]bool{"r1": true}, jl.rules)
	})

	t.Run("add accumulates rules and is idempotent", func(t *testing.T) {
		l := newLink(2)

		l.add("g1", "j1", "r1", "jobgroup")
		l.add("g1", "j1", "r2", "jobgroup")
		l.add("g1", "j1", "r1", "jobgroup")
		assert.Equal(t, map[string]bool{"r1": true, "r2": true}, l["g1"]["jobgroup/j1"].rules)
	})

	t.Run("addJob links all rules and groups", func(t *testing.T) {
		job := &cronsun.Job{
			ID:    "j1",
			Group: "jobgroup",
			Rules: []*cronsun.JobRule{
				{ID: "r1", GroupIDs: []string{"g1", "g2"}},
				{ID: "r2", GroupIDs: []string{"g2"}},
				{ID: "r3"},
			},
		}
		l := newLink(4)

		l.addJob(job)
		require.Contains(t, l, "g1")
		require.Contains(t, l, "g2")
		require.Contains(t, l["g1"], "jobgroup/j1")
		require.Contains(t, l["g2"], "jobgroup/j1")
		assert.Equal(t, "jobgroup", l["g1"]["jobgroup/j1"].gname)
		assert.Equal(t, map[string]bool{"r1": true}, l["g1"]["jobgroup/j1"].rules)
		assert.Equal(t, map[string]bool{"r1": true, "r2": true}, l["g2"]["jobgroup/j1"].rules)
		assert.Len(t, l, 2)
	})

	t.Run("delJob removes job from all linked groups", func(t *testing.T) {
		job := &cronsun.Job{
			ID:    "j1",
			Group: "jobgroup",
			Rules: []*cronsun.JobRule{
				{ID: "r1", GroupIDs: []string{"g1", "g2"}},
			},
		}
		l := newLink(4)
		l.addJob(job)
		l.add("g1", "j2", "r9", job.Group)

		l.delJob(job)
		assert.NotContains(t, l["g1"], "jobgroup/j1")
		assert.NotContains(t, l["g2"], "jobgroup/j1")
		assert.Contains(t, l["g1"], "jobgroup/j2")
	})

	t.Run("delGroupJob handles missing group and job", func(t *testing.T) {
		l := newLink(2)
		l.add("g1", "j1", "r1", "jobgroup")

		l.delGroupJob("missing", "j1")
		l.delGroupJob("g1", "missing")
		assert.Contains(t, l["g1"], "jobgroup/j1")

		l.delGroupJob("g1", "jobgroup/j1")
		assert.NotContains(t, l["g1"], "jobgroup/j1")
	})

	t.Run("delGroup removes group", func(t *testing.T) {
		l := newLink(2)
		l.add("g1", "j1", "r1", "jobgroup")
		l.add("g2", "j1", "r1", "jobgroup")

		l.delGroup("g1")
		assert.NotContains(t, l, "g1")
		assert.Contains(t, l, "g2")

		l.delGroup("missing")
		assert.Contains(t, l, "g2")
	})
}

func TestNodeAddJob(t *testing.T) {
	t.Run("direct node rule", func(t *testing.T) {
		n := newTestNode()
		rule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		job := newTestJob("job1", "jobgroup", rule)

		n.addJob(job, false)

		assert.Same(t, job, n.jobs["jobgroup/job1"])
		require.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.Same(t, job, n.cmds["jobgroup/job1/r1"].Job)
		assert.Same(t, rule, n.cmds["jobgroup/job1/r1"].JobRule)
		require.Contains(t, n.cronEntryIDIndex, "jobgroup/job1/r1")
		assert.Len(t, n.Entries(), 1)
		assert.Empty(t, n.link)
	})

	t.Run("group rule", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)

		n.addJob(job, false)

		assert.Same(t, job, n.jobs["jobgroup/job1"])
		require.Contains(t, n.cmds, "jobgroup/job1/r1")
		require.Contains(t, n.cronEntryIDIndex, "jobgroup/job1/r1")
		assert.Len(t, n.Entries(), 1)
		require.Contains(t, n.link, "g1")
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		assert.Equal(t, "jobgroup", n.link["g1"]["jobgroup/job1"].gname)
		assert.Equal(t, map[string]bool{"r1": true}, n.link["g1"]["jobgroup/job1"].rules)
	})

	t.Run("group not including node", func(t *testing.T) {
		n := newTestNode()
		n.groups["g2"] = &cronsun.Group{ID: "g2", NodeIDs: []string{"node2"}}
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g2"}, nil, nil)
		job := newTestJob("job2", "jobgroup", rule)

		n.addJob(job, false)

		assert.NotContains(t, n.jobs, "jobgroup/job2")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
		require.Contains(t, n.link["g2"], "jobgroup/job2")
	})

	t.Run("excluded node", func(t *testing.T) {
		n := newTestNode()
		rule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, []string{"node1"})
		job := newTestJob("job1", "jobgroup", rule)

		n.addJob(job, false)

		assert.NotContains(t, n.jobs, "jobgroup/job1")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.Entries())
		assert.Empty(t, n.link)
	})

	t.Run("one excluded rule and one group rule", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		excluded := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, []string{"node1"})
		included := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", excluded, included)

		n.addJob(job, false)

		assert.Same(t, job, n.jobs["jobgroup/job1"])
		require.Len(t, n.cmds, 1)
		assert.Contains(t, n.cmds, "jobgroup/job1/r2")
		assert.NotContains(t, n.cmds, "jobgroup/job1/r1")
		assert.Len(t, n.Entries(), 1)
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		assert.Equal(t, map[string]bool{"r2": true}, n.link["g1"]["jobgroup/job1"].rules)
	})

	t.Run("paused job schedules no cmd", func(t *testing.T) {
		n := newTestNode()
		rule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		job := newTestJob("job1", "jobgroup", rule)
		job.Pause = true

		n.addJob(job, false)

		assert.Same(t, job, n.jobs["jobgroup/job1"])
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
	})

	t.Run("job without rules", func(t *testing.T) {
		n := newTestNode()
		job := newTestJob("job1", "jobgroup")

		n.addJob(job, false)

		assert.NotContains(t, n.jobs, "jobgroup/job1")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.link)
	})

	t.Run("multiple matching rules are all scheduled", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		directRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		groupRule1 := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, nil)
		groupRule2 := mustTestRule(t, "r3", "*/5 * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", directRule, groupRule1, groupRule2)

		n.addJob(job, false)

		assert.Same(t, job, n.jobs["jobgroup/job1"])
		require.Len(t, n.cmds, 3)
		assert.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.Contains(t, n.cmds, "jobgroup/job1/r2")
		assert.Contains(t, n.cmds, "jobgroup/job1/r3")
		assert.Len(t, n.cronEntryIDIndex, 3)
		assert.Len(t, n.Entries(), 3)
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		assert.Equal(t, map[string]bool{"r2": true, "r3": true}, n.link["g1"]["jobgroup/job1"].rules)
	})

	t.Run("group includes node but rule excludes node", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, []string{"node1"})
		job := newTestJob("job1", "jobgroup", rule)

		n.addJob(job, false)

		assert.NotContains(t, n.jobs, "jobgroup/job1")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		assert.Equal(t, map[string]bool{"r1": true}, n.link["g1"]["jobgroup/job1"].rules)
	})
}

func TestNodeDelJob(t *testing.T) {
	t.Run("removes running job commands and links", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		n.addJob(job, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Contains(t, n.cmds, "jobgroup/job1/r1")
		require.Len(t, n.Entries(), 1)
		require.Contains(t, n.link["g1"], "jobgroup/job1")

		n.delJob("jobgroup/job1")

		assert.True(t, n.delIDs["jobgroup/job1"])
		assert.NotContains(t, n.jobs, "jobgroup/job1")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
		assert.NotContains(t, n.link["g1"], "jobgroup/job1")
	})

	t.Run("job not running on node also cleans stale link", func(t *testing.T) {
		n := newTestNode()
		n.groups["g2"] = &cronsun.Group{ID: "g2", NodeIDs: []string{"node2"}}
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g2"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		n.addJob(job, false)
		require.Contains(t, n.link["g2"], "jobgroup/job1")

		n.delJob("jobgroup/job1")
		assert.True(t, n.delIDs["jobgroup/job1"])
		assert.NotContains(t, n.jobs, "jobgroup/job1")
		assert.NotContains(t, n.link["g2"], "jobgroup/job1")

		n.groupAddNode(&cronsun.Group{ID: "g2", NodeIDs: []string{"node1", "node2"}})
		assert.NotContains(t, n.link["g2"], "jobgroup/job1")
		assert.Empty(t, n.cmds)
	})

	t.Run("unknown job only records deleted id", func(t *testing.T) {
		n := newTestNode()

		n.delJob("jobgroup/missing")

		assert.True(t, n.delIDs["jobgroup/missing"])
		assert.Empty(t, n.jobs)
		assert.Empty(t, n.cmds)
	})

	t.Run("removes paused job with empty cmds", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		job.Pause = true
		n.addJob(job, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		require.Empty(t, n.cmds)

		n.delJob("jobgroup/job1")

		assert.True(t, n.delIDs["jobgroup/job1"])
		assert.NotContains(t, n.jobs, "jobgroup/job1")
		assert.NotContains(t, n.link["g1"], "jobgroup/job1")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
	})

	t.Run("removes job kept in jobs after rules no longer match", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		oldRule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		oldJob := newTestJob("job1", "jobgroup", oldRule)
		n.addJob(oldJob, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Contains(t, n.cmds, "jobgroup/job1/r1")

		newRule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, []string{"node1"})
		updated := newTestJob("job1", "jobgroup", newRule)
		n.modJob(updated)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Empty(t, n.cmds)
		require.Contains(t, n.link["g1"], "jobgroup/job1")

		n.delJob("jobgroup/job1")

		assert.True(t, n.delIDs["jobgroup/job1"])
		assert.NotContains(t, n.jobs, "jobgroup/job1")
		assert.NotContains(t, n.link["g1"], "jobgroup/job1")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.Entries())
	})
}

func TestNodeModJob(t *testing.T) {
	t.Run("adds new job", func(t *testing.T) {
		n := newTestNode()
		rule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		job := newTestJob("job1", "jobgroup", rule)

		n.modJob(job)

		assert.Same(t, job, n.jobs["jobgroup/job1"])
		require.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("updates existing job in place and syncs commands", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}

		oldRule1 := mustTestRule(t, "r1", "0 * * * * *", []string{"g1"}, nil, nil)
		oldRule2 := mustTestRule(t, "r2", "*/5 * * * * *", []string{"g1"}, nil, nil)
		oldJob := newTestJob("job1", "jobgroup", oldRule1, oldRule2)
		oldJob.Name = "old name"
		n.addJob(oldJob, false)
		oldCount := oldJob.Count
		oldEntryR1 := n.cronEntryIDIndex["jobgroup/job1/r1"]
		oldEntryR2 := n.cronEntryIDIndex["jobgroup/job1/r2"]
		require.Len(t, n.cmds, 2)
		require.Len(t, n.Entries(), 2)

		newRule1 := mustTestRule(t, "r1", "*/2 * * * * *", []string{"g1"}, nil, nil)
		newRule3 := mustTestRule(t, "r3", "0 0 * * * *", []string{"g1"}, nil, nil)
		updated := newTestJob("job1", "jobgroup", newRule1, newRule3)
		updated.Name = "new name"
		updated.Command = "echo new"

		n.modJob(updated)

		require.Contains(t, n.jobs, "jobgroup/job1")
		updatedStored := n.jobs["jobgroup/job1"]
		assert.Same(t, oldJob, updatedStored)
		assert.Equal(t, "new name", updatedStored.Name)
		assert.Equal(t, "echo new", updatedStored.Command)
		assert.Same(t, oldCount, updatedStored.Count)
		assert.Same(t, oldCount, updated.Count)

		require.Len(t, n.cmds, 2)
		require.Contains(t, n.cmds, "jobgroup/job1/r1")
		require.Contains(t, n.cmds, "jobgroup/job1/r3")
		assert.NotContains(t, n.cmds, "jobgroup/job1/r2")
		assert.Same(t, updatedStored, n.cmds["jobgroup/job1/r1"].Job)
		assert.Same(t, updatedStored, n.cmds["jobgroup/job1/r3"].Job)
		assert.Equal(t, "*/2 * * * * *", n.cmds["jobgroup/job1/r1"].Timer)
		assert.Equal(t, "0 0 * * * *", n.cmds["jobgroup/job1/r3"].Timer)

		newEntryR1 := n.cronEntryIDIndex["jobgroup/job1/r1"]
		assert.NotEqual(t, oldEntryR1, newEntryR1)
		assert.Zero(t, n.Cron.Entry(oldEntryR1).ID)
		assert.Zero(t, n.Cron.Entry(oldEntryR2).ID)
		require.Contains(t, n.cronEntryIDIndex, "jobgroup/job1/r3")
		assert.NotContains(t, n.cronEntryIDIndex, "jobgroup/job1/r2")
		assert.Len(t, n.Entries(), 2)

		require.Contains(t, n.link, "g1")
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		assert.Equal(t, map[string]bool{"r1": true, "r3": true}, n.link["g1"]["jobgroup/job1"].rules)
	})

	t.Run("updated job no longer matching node keeps jobs entry", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		oldRule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		oldJob := newTestJob("job1", "jobgroup", oldRule)
		n.addJob(oldJob, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Len(t, n.cmds, 1)
		require.Len(t, n.Entries(), 1)

		newRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node2"}, nil)
		updated := newTestJob("job1", "jobgroup", newRule)
		n.modJob(updated)

		// 当前实现只更新 cmds 和 link，不会把 job 从 jobs 中移除
		assert.Same(t, oldJob, n.jobs["jobgroup/job1"])
		assert.False(t, n.jobs["jobgroup/job1"].IsRunOn("node1", n.groups))
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
		assert.NotContains(t, n.link["g1"], "jobgroup/job1")
	})

	t.Run("updates existing job to paused", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		oldRule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		oldJob := newTestJob("job1", "jobgroup", oldRule)
		n.addJob(oldJob, false)
		require.Len(t, n.cmds, 1)
		require.Len(t, n.Entries(), 1)

		newRule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		updated := newTestJob("job1", "jobgroup", newRule)
		updated.Pause = true
		n.modJob(updated)

		assert.Same(t, oldJob, n.jobs["jobgroup/job1"])
		assert.True(t, n.jobs["jobgroup/job1"].Pause)
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
		require.Contains(t, n.link["g1"], "jobgroup/job1")
	})

	t.Run("updates existing job keeping cron entry when timer unchanged", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		oldRule := mustTestRule(t, "r1", "0 * * * * *", []string{"g1"}, nil, nil)
		oldJob := newTestJob("job1", "jobgroup", oldRule)
		n.addJob(oldJob, false)
		entryID := n.cronEntryIDIndex["jobgroup/job1/r1"]
		require.Len(t, n.Entries(), 1)

		newRule := mustTestRule(t, "r1", "0 * * * * *", []string{"g1"}, nil, nil)
		updated := newTestJob("job1", "jobgroup", newRule)
		updated.Name = "updated name"
		n.modJob(updated)

		assert.Equal(t, entryID, n.cronEntryIDIndex["jobgroup/job1/r1"])
		assert.Len(t, n.Entries(), 1)
		assert.Equal(t, "updated name", n.jobs["jobgroup/job1"].Name)
		assert.Equal(t, "0 * * * * *", n.cmds["jobgroup/job1/r1"].Timer)
		assert.Same(t, newRule, n.cmds["jobgroup/job1/r1"].JobRule)
	})

	t.Run("resumes paused job and schedules all matching rules", func(t *testing.T) {
		n := newTestNode()
		n.groups["g1"] = &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		directRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		groupRule := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, nil)
		oldJob := newTestJob("job1", "jobgroup", directRule, groupRule)
		oldJob.Pause = true
		n.addJob(oldJob, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Empty(t, n.cmds)
		require.Empty(t, n.Entries())

		newDirectRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		newGroupRule := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, nil)
		updated := newTestJob("job1", "jobgroup", newDirectRule, newGroupRule)
		updated.Pause = false

		n.modJob(updated)

		require.Contains(t, n.jobs, "jobgroup/job1")
		assert.Same(t, oldJob, n.jobs["jobgroup/job1"])
		assert.False(t, n.jobs["jobgroup/job1"].Pause)
		require.Len(t, n.cmds, 2)
		assert.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.Contains(t, n.cmds, "jobgroup/job1/r2")
		assert.Same(t, oldJob, n.cmds["jobgroup/job1/r1"].Job)
		assert.Same(t, oldJob, n.cmds["jobgroup/job1/r2"].Job)
		require.Len(t, n.cronEntryIDIndex, 2)
		assert.Len(t, n.Entries(), 2)
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		assert.Equal(t, map[string]bool{"r2": true}, n.link["g1"]["jobgroup/job1"].rules)
	})

	t.Run("modJob rule excludes node removes cmds but keeps jobs entry", func(t *testing.T) {
		n := newTestNode()
		oldRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		oldJob := newTestJob("job1", "jobgroup", oldRule)
		n.addJob(oldJob, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Contains(t, n.cmds, "jobgroup/job1/r1")
		require.Len(t, n.Entries(), 1)

		newRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, []string{"node1"})
		updated := newTestJob("job1", "jobgroup", newRule)
		n.modJob(updated)

		// 当前实现只更新 cmds，不会把 job 从 jobs 中移除
		assert.Same(t, oldJob, n.jobs["jobgroup/job1"])
		assert.False(t, n.jobs["jobgroup/job1"].IsRunOn("node1", n.groups))
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
	})
}

func TestNodeCmdLifecycle(t *testing.T) {
	t.Run("addCmd ignores duplicate cmd id", func(t *testing.T) {
		n := newTestNode()
		rule := mustTestRule(t, "r1", "* * * * * *", nil, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		cmd1 := &cronsun.Cmd{Job: job, JobRule: rule}
		cmd2 := &cronsun.Cmd{Job: job, JobRule: rule}

		n.addCmd(cmd1, false)
		entryID := n.cronEntryIDIndex[cmd1.GetID()]
		n.addCmd(cmd2, false)

		assert.Same(t, cmd1, n.cmds[cmd1.GetID()])
		assert.Equal(t, entryID, n.cronEntryIDIndex[cmd1.GetID()])
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("modCmd adds missing cmd", func(t *testing.T) {
		n := newTestNode()
		rule := mustTestRule(t, "r1", "* * * * * *", nil, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		cmd := &cronsun.Cmd{Job: job, JobRule: rule}

		n.modCmd(cmd, false)

		assert.Same(t, cmd, n.cmds[cmd.GetID()])
		require.Contains(t, n.cronEntryIDIndex, cmd.GetID())
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("modCmd keeps cron entry when timer unchanged", func(t *testing.T) {
		n := newTestNode()
		job := newTestJob("job1", "jobgroup")
		oldRule := mustTestRule(t, "r1", "0 * * * * *", nil, nil, nil)
		cmd := &cronsun.Cmd{Job: job, JobRule: oldRule}
		n.addCmd(cmd, false)
		entryID := n.cronEntryIDIndex[cmd.GetID()]

		newJob := newTestJob("job1", "jobgroup")
		newJob.Name = "updated"
		newRule := mustTestRule(t, "r1", "0 * * * * *", nil, nil, nil)
		updated := &cronsun.Cmd{Job: newJob, JobRule: newRule}

		n.modCmd(updated, false)

		assert.Equal(t, entryID, n.cronEntryIDIndex[cmd.GetID()])
		assert.Len(t, n.Entries(), 1)
		assert.Same(t, cmd, n.cmds[cmd.GetID()])
		assert.Same(t, newJob, n.cmds[cmd.GetID()].Job)
		assert.Same(t, newRule, n.cmds[cmd.GetID()].JobRule)
		assert.Equal(t, "0 * * * * *", n.cmds[cmd.GetID()].Timer)
	})

	t.Run("modCmd reschedules cron when timer changed", func(t *testing.T) {
		n := newTestNode()
		job := newTestJob("job1", "jobgroup")
		oldRule := mustTestRule(t, "r1", "* * * * * *", nil, nil, nil)
		cmd := &cronsun.Cmd{Job: job, JobRule: oldRule}
		n.addCmd(cmd, false)
		oldEntryID := n.cronEntryIDIndex[cmd.GetID()]

		newRule := mustTestRule(t, "r1", "0 * * * * *", nil, nil, nil)
		updated := &cronsun.Cmd{Job: job, JobRule: newRule}

		n.modCmd(updated, false)

		newEntryID, ok := n.cronEntryIDIndex[cmd.GetID()]
		require.True(t, ok)
		assert.NotEqual(t, oldEntryID, newEntryID)
		assert.Zero(t, n.Cron.Entry(oldEntryID).ID)
		assert.Equal(t, newEntryID, n.Cron.Entry(newEntryID).ID)
		assert.Len(t, n.Entries(), 1)
		assert.Equal(t, "0 * * * * *", n.cmds[cmd.GetID()].Timer)
	})

	t.Run("delCmd removes cmd cron entry and keeps others", func(t *testing.T) {
		n := newTestNode()
		job := newTestJob("job1", "jobgroup")
		rule1 := mustTestRule(t, "r1", "* * * * * *", nil, nil, nil)
		rule2 := mustTestRule(t, "r2", "0 * * * * *", nil, nil, nil)
		cmd1 := &cronsun.Cmd{Job: job, JobRule: rule1}
		cmd2 := &cronsun.Cmd{Job: job, JobRule: rule2}
		n.addCmd(cmd1, false)
		n.addCmd(cmd2, false)
		entry1 := n.cronEntryIDIndex[cmd1.GetID()]
		require.Len(t, n.Entries(), 2)

		n.delCmd(cmd1)

		assert.NotContains(t, n.cmds, cmd1.GetID())
		assert.NotContains(t, n.cronEntryIDIndex, cmd1.GetID())
		assert.Zero(t, n.Cron.Entry(entry1).ID)
		assert.Contains(t, n.cmds, cmd2.GetID())
		assert.Contains(t, n.cronEntryIDIndex, cmd2.GetID())
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("delCmd ignores missing cmd", func(t *testing.T) {
		n := newTestNode()
		rule := mustTestRule(t, "r1", "* * * * * *", nil, nil, nil)
		cmd := &cronsun.Cmd{Job: newTestJob("job1", "jobgroup"), JobRule: rule}

		n.delCmd(cmd)

		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
	})

	t.Run("delCmd removes cmd with missing cron entry index", func(t *testing.T) {
		n := newTestNode()
		rule := mustTestRule(t, "r1", "* * * * * *", nil, nil, nil)
		cmd := &cronsun.Cmd{Job: newTestJob("job1", "jobgroup"), JobRule: rule}
		n.cmds[cmd.GetID()] = cmd

		n.delCmd(cmd)

		assert.NotContains(t, n.cmds, cmd.GetID())
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
	})
}

func TestNodeGroups(t *testing.T) {
	t.Run("addGroup and modGroup new group", func(t *testing.T) {
		n := newTestNode()
		group := &cronsun.Group{ID: "g1", Name: "old", NodeIDs: []string{"node2"}}
		n.addGroup(group)
		assert.Same(t, group, n.groups["g1"])

		newGroup := &cronsun.Group{ID: "g2", Name: "new", NodeIDs: []string{"node1"}}
		n.modGroup(newGroup)
		assert.Same(t, newGroup, n.groups["g2"])
	})

	t.Run("modGroup both include node updates group in place", func(t *testing.T) {
		n := newTestNode()
		oldGroup := &cronsun.Group{ID: "g1", Name: "old", NodeIDs: []string{"node1"}}
		n.addGroup(oldGroup)
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		n.addJob(job, false)
		entryID := n.cronEntryIDIndex["jobgroup/job1/r1"]
		require.Len(t, n.cmds, 1)
		require.Len(t, n.Entries(), 1)

		newGroup := &cronsun.Group{ID: "g1", Name: "new", NodeIDs: []string{"node1", "node2"}}
		n.modGroup(newGroup)

		assert.Same(t, oldGroup, n.groups["g1"])
		assert.Equal(t, "new", n.groups["g1"].Name)
		assert.Equal(t, []string{"node1", "node2"}, n.groups["g1"].NodeIDs)
		assert.Len(t, n.cmds, 1)
		assert.Equal(t, entryID, n.cronEntryIDIndex["jobgroup/job1/r1"])
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("modGroup both exclude node updates group in place", func(t *testing.T) {
		n := newTestNode()
		oldGroup := &cronsun.Group{ID: "g2", Name: "old", NodeIDs: []string{"node2"}}
		n.addGroup(oldGroup)
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g2"}, []string{"node1"}, nil)
		job := newTestJob("job1", "jobgroup", rule)
		n.addJob(job, false)
		entryID := n.cronEntryIDIndex["jobgroup/job1/r1"]
		require.Len(t, n.cmds, 1)

		newGroup := &cronsun.Group{ID: "g2", Name: "new", NodeIDs: []string{"node2", "node3"}}
		n.modGroup(newGroup)

		assert.Same(t, oldGroup, n.groups["g2"])
		assert.Equal(t, "new", n.groups["g2"].Name)
		assert.Equal(t, []string{"node2", "node3"}, n.groups["g2"].NodeIDs)
		assert.Len(t, n.cmds, 1)
		assert.Equal(t, entryID, n.cronEntryIDIndex["jobgroup/job1/r1"])
	})

	t.Run("modGroup adds node to group and schedules new rule", func(t *testing.T) {
		n := newTestNode()
		oldGroup := &cronsun.Group{ID: "g1", Name: "old", NodeIDs: []string{"node2"}}
		n.addGroup(oldGroup)
		directRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		groupRule := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", directRule, groupRule)
		n.addJob(job, false)
		require.Len(t, n.cmds, 1)
		require.Contains(t, n.cmds, "jobgroup/job1/r1")
		entryR1 := n.cronEntryIDIndex["jobgroup/job1/r1"]
		require.Len(t, n.Entries(), 1)

		newGroup := &cronsun.Group{ID: "g1", Name: "new", NodeIDs: []string{"node1", "node2"}}
		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		require.Len(t, n.cmds, 2)
		assert.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.Contains(t, n.cmds, "jobgroup/job1/r2")
		assert.Equal(t, entryR1, n.cronEntryIDIndex["jobgroup/job1/r1"])
		require.Contains(t, n.cronEntryIDIndex, "jobgroup/job1/r2")
		assert.Len(t, n.Entries(), 2)
		require.Contains(t, n.link["g1"], "jobgroup/job1")
	})

	t.Run("modGroup removes node from group and deletes group rule cmd", func(t *testing.T) {
		n := newTestNode()
		oldGroup := &cronsun.Group{ID: "g1", Name: "old", NodeIDs: []string{"node1", "node2"}}
		n.addGroup(oldGroup)
		directRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		groupRule := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", directRule, groupRule)
		n.addJob(job, false)
		require.Len(t, n.cmds, 2)
		entryR1 := n.cronEntryIDIndex["jobgroup/job1/r1"]

		newGroup := &cronsun.Group{ID: "g1", Name: "new", NodeIDs: []string{"node2"}}
		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		require.Len(t, n.cmds, 1)
		assert.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.NotContains(t, n.cmds, "jobgroup/job1/r2")
		assert.Equal(t, entryR1, n.cronEntryIDIndex["jobgroup/job1/r1"])
		assert.NotContains(t, n.cronEntryIDIndex, "jobgroup/job1/r2")
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("modGroup removing node handles empty link", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}})
		newGroup := &cronsun.Group{ID: "g1", NodeIDs: []string{"node2"}}

		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		assert.Empty(t, n.cmds)
	})

	t.Run("modGroup removing node handles job not in jobs", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}})
		n.add("g1", "ghost", "r1", "jobgroup")
		newGroup := &cronsun.Group{ID: "g1", NodeIDs: []string{"node2"}}

		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		assert.NotContains(t, n.link["g1"], "jobgroup/ghost")
		assert.Empty(t, n.cmds)
	})

	t.Run("delGroup removes group link and cmds", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}})
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		n.addJob(job, false)
		require.Contains(t, n.cmds, "jobgroup/job1/r1")
		require.Contains(t, n.link, "g1")
		require.Len(t, n.Entries(), 1)

		n.delGroup("g1")

		assert.NotContains(t, n.groups, "g1")
		assert.NotContains(t, n.link, "g1")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
	})

	t.Run("delGroup keeps cmds from other rules of same job", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}})
		directRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		groupRule := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", directRule, groupRule)
		n.addJob(job, false)
		require.Len(t, n.cmds, 2)
		entryR1 := n.cronEntryIDIndex["jobgroup/job1/r1"]
		require.Len(t, n.Entries(), 2)

		n.delGroup("g1")

		assert.NotContains(t, n.groups, "g1")
		assert.NotContains(t, n.link, "g1")
		require.Len(t, n.cmds, 1)
		assert.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.NotContains(t, n.cmds, "jobgroup/job1/r2")
		assert.Equal(t, entryR1, n.cronEntryIDIndex["jobgroup/job1/r1"])
		assert.NotContains(t, n.cronEntryIDIndex, "jobgroup/job1/r2")
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("delGroup keeps cmd from same rule via another group", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}})
		n.addGroup(&cronsun.Group{ID: "g2", NodeIDs: []string{"node1"}})
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1", "g2"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		n.addJob(job, false)
		require.Len(t, n.cmds, 1)
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		require.Contains(t, n.link["g2"], "jobgroup/job1")
		entryR1 := n.cronEntryIDIndex["jobgroup/job1/r1"]

		n.delGroup("g1")

		assert.NotContains(t, n.groups, "g1")
		assert.Contains(t, n.groups, "g2")
		assert.NotContains(t, n.link, "g1")
		require.Contains(t, n.link["g2"], "jobgroup/job1")
		require.Len(t, n.cmds, 1)
		assert.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.Equal(t, entryR1, n.cronEntryIDIndex["jobgroup/job1/r1"])
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("delGroup handles empty link and unknown group", func(t *testing.T) {
		n := newTestNode()
		group := &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
		n.addGroup(group)

		n.delGroup("g1")
		assert.NotContains(t, n.groups, "g1")

		n.delGroup("missing")
		assert.Empty(t, n.groups)
	})

	t.Run("delGroup skips linked job not in jobs", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}})
		n.add("g1", "ghost", "r1", "jobgroup")

		n.delGroup("g1")

		assert.NotContains(t, n.groups, "g1")
		assert.NotContains(t, n.link, "g1")
		assert.Empty(t, n.cmds)
	})

	t.Run("modGroup adds node to group with empty link", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node2"}})
		newGroup := &cronsun.Group{ID: "g1", NodeIDs: []string{"node1", "node2"}}

		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		assert.Empty(t, n.link)
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.Entries())
	})

	t.Run("modGroup adding node does not schedule rule excluding node", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node2"}})
		directRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		excludedGroupRule := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, []string{"node1"})
		job := newTestJob("job1", "jobgroup", directRule, excludedGroupRule)
		n.addJob(job, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Len(t, n.cmds, 1)
		require.Contains(t, n.cmds, "jobgroup/job1/r1")
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		entryR1 := n.cronEntryIDIndex["jobgroup/job1/r1"]

		newGroup := &cronsun.Group{ID: "g1", NodeIDs: []string{"node1", "node2"}}
		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Len(t, n.cmds, 1)
		assert.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.NotContains(t, n.cmds, "jobgroup/job1/r2")
		assert.Equal(t, entryR1, n.cronEntryIDIndex["jobgroup/job1/r1"])
		assert.NotContains(t, n.cronEntryIDIndex, "jobgroup/job1/r2")
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("modGroup adding node keeps paused job unscheduled", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node2"}})
		directRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		groupRule := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", directRule, groupRule)
		job.Pause = true
		n.addJob(job, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Empty(t, n.cmds)
		require.Contains(t, n.link["g1"], "jobgroup/job1")

		newGroup := &cronsun.Group{ID: "g1", NodeIDs: []string{"node1", "node2"}}
		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		require.Contains(t, n.jobs, "jobgroup/job1")
		assert.True(t, n.jobs["jobgroup/job1"].Pause)
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
		assert.Contains(t, n.link["g1"], "jobgroup/job1")
	})

	t.Run("modGroup removing node deletes only group rule cmds", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1", "node2"}})
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		n.addJob(job, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Len(t, n.cmds, 1)
		require.Len(t, n.Entries(), 1)

		newGroup := &cronsun.Group{ID: "g1", NodeIDs: []string{"node2"}}
		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		// groupRmNode 不会移除 n.jobs 和 link 记录
		assert.Contains(t, n.jobs, "jobgroup/job1")
		assert.Contains(t, n.link["g1"], "jobgroup/job1")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
	})

	t.Run("modGroup removing node keeps cmds linked via another group", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1", "node2"}})
		n.addGroup(&cronsun.Group{ID: "g2", NodeIDs: []string{"node1"}})
		sharedRule := mustTestRule(t, "r1", "* * * * * *", []string{"g1", "g2"}, nil, nil)
		g1Rule := mustTestRule(t, "r2", "0 * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", sharedRule, g1Rule)
		n.addJob(job, false)
		require.Len(t, n.cmds, 2)
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		require.Contains(t, n.link["g2"], "jobgroup/job1")
		entryR1 := n.cronEntryIDIndex["jobgroup/job1/r1"]

		newGroup := &cronsun.Group{ID: "g1", NodeIDs: []string{"node2"}}
		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		assert.Contains(t, n.groups, "g2")
		assert.Contains(t, n.jobs, "jobgroup/job1")
		require.Len(t, n.cmds, 1)
		assert.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.NotContains(t, n.cmds, "jobgroup/job1/r2")
		assert.Equal(t, entryR1, n.cronEntryIDIndex["jobgroup/job1/r1"])
		assert.NotContains(t, n.cronEntryIDIndex, "jobgroup/job1/r2")
		assert.Len(t, n.Entries(), 1)
	})

	t.Run("modGroup removing node with paused job", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1", "node2"}})
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		job.Pause = true
		n.addJob(job, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Empty(t, n.cmds)
		require.Contains(t, n.link["g1"], "jobgroup/job1")

		newGroup := &cronsun.Group{ID: "g1", NodeIDs: []string{"node2"}}
		n.modGroup(newGroup)

		assert.Same(t, newGroup, n.groups["g1"])
		require.Contains(t, n.jobs, "jobgroup/job1")
		assert.True(t, n.jobs["jobgroup/job1"].Pause)
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
	})

	t.Run("delGroup with linked paused job", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}})
		rule := mustTestRule(t, "r1", "* * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", rule)
		job.Pause = true
		n.addJob(job, false)
		require.Contains(t, n.jobs, "jobgroup/job1")
		require.Contains(t, n.link["g1"], "jobgroup/job1")
		require.Empty(t, n.cmds)

		n.delGroup("g1")

		assert.NotContains(t, n.groups, "g1")
		assert.NotContains(t, n.link, "g1")
		assert.Contains(t, n.jobs, "jobgroup/job1")
		assert.Empty(t, n.cmds)
		assert.Empty(t, n.cronEntryIDIndex)
		assert.Empty(t, n.Entries())
	})

	t.Run("delGroup keeps direct and other group rules", func(t *testing.T) {
		n := newTestNode()
		n.addGroup(&cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}})
		n.addGroup(&cronsun.Group{ID: "g2", NodeIDs: []string{"node1"}})
		directRule := mustTestRule(t, "r1", "* * * * * *", nil, []string{"node1"}, nil)
		otherGroupRule := mustTestRule(t, "r2", "0 * * * * *", []string{"g2"}, nil, nil)
		deletedGroupRule := mustTestRule(t, "r3", "*/5 * * * * *", []string{"g1"}, nil, nil)
		job := newTestJob("job1", "jobgroup", directRule, otherGroupRule, deletedGroupRule)
		n.addJob(job, false)
		require.Len(t, n.cmds, 3)
		require.Len(t, n.Entries(), 3)
		entryR1 := n.cronEntryIDIndex["jobgroup/job1/r1"]
		entryR2 := n.cronEntryIDIndex["jobgroup/job1/r2"]

		n.delGroup("g1")

		assert.NotContains(t, n.groups, "g1")
		assert.Contains(t, n.groups, "g2")
		assert.NotContains(t, n.link, "g1")
		require.Contains(t, n.link["g2"], "jobgroup/job1")
		assert.Equal(t, map[string]bool{"r2": true}, n.link["g2"]["jobgroup/job1"].rules)
		require.Len(t, n.cmds, 2)
		assert.Contains(t, n.cmds, "jobgroup/job1/r1")
		assert.Contains(t, n.cmds, "jobgroup/job1/r2")
		assert.NotContains(t, n.cmds, "jobgroup/job1/r3")
		assert.Equal(t, entryR1, n.cronEntryIDIndex["jobgroup/job1/r1"])
		assert.Equal(t, entryR2, n.cronEntryIDIndex["jobgroup/job1/r2"])
		assert.NotContains(t, n.cronEntryIDIndex, "jobgroup/job1/r3")
		assert.Len(t, n.Entries(), 2)
	})
}

func TestNodeExecutCsctlInvalid(t *testing.T) {
	n := newTestNode()

	assert.ErrorIs(t, n.executCsctl(nil), cronsun.ErrInvalidNodeCmd)
	for _, cmd := range []*cronsun.CsctlCmd{
		{Cmd: cronsun.NodeCmdUnknown},
		{Cmd: -1},
		{Cmd: cronsun.NodeCmdMax},
	} {
		assert.ErrorIs(t, n.executCsctl(cmd), cronsun.ErrInvalidNodeCmd)
	}

	// handleInstruction 对非法 JSON 与非法命令均应安全忽略
	require.NotPanics(t, func() {
		n.handleInstruction(cronsun.Instruction{ID: 1, Kind: cronsun.InstructionCsctl, Payload: "not-json"})
	})
	require.NotPanics(t, func() {
		n.handleInstruction(cronsun.Instruction{ID: 2, Kind: cronsun.InstructionCsctl, Payload: `{"Cmd":0}`})
	})
}

func TestNewNode(t *testing.T) {
	cfg := &conf.Conf{
		UUIDFile: filepath.Join(t.TempDir(), "uuid"),
		TTL:      10,
	}

	n, err := NewNode(cfg)
	require.NoError(t, err)
	require.NotNil(t, n.cronEntryIDIndex)
	require.NotNil(t, n.groups)
	require.NotNil(t, n.jobs)
	require.NotNil(t, n.cmds)
	require.NotNil(t, n.link)
	require.NotNil(t, n.delIDs)

	rule := mustTestRule(t, "r1", "* * * * * *", nil, nil, nil)
	job := newTestJob("job1", "jobgroup", rule)
	n.addCmd(&cronsun.Cmd{Job: job, JobRule: rule}, false)
	assert.Contains(t, n.cronEntryIDIndex, "jobgroup/job1/r1")
	assert.Contains(t, n.cmds, "jobgroup/job1/r1")

	group := &cronsun.Group{ID: "g1", NodeIDs: []string{"node1"}}
	n.addGroup(group)
	assert.Same(t, group, n.groups["g1"])
}

type staticJobStore struct {
	cronsun.JobStore
	job *cronsun.Job
}

func (s *staticJobStore) Get(ctx context.Context, group, id string) (*cronsun.Job, error) {
	return s.job, nil
}

func TestNodeDelIDsClearedOnRecreate(t *testing.T) {
	n := newTestNode()
	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g2"}, nil, nil)
	n.groups["g2"] = &cronsun.Group{ID: "g2", NodeIDs: []string{"node2"}}
	job := newTestJob("job1", "jobgroup", rule)
	n.addJob(job, false)
	n.delJob("jobgroup/job1")
	require.True(t, n.delIDs["jobgroup/job1"])

	n.addJob(newTestJob("job1", "jobgroup", rule), false)
	assert.False(t, n.delIDs["jobgroup/job1"])

	n.delJob("jobgroup/job1")
	require.True(t, n.delIDs["jobgroup/job1"])
	n.modJob(newTestJob("job1", "jobgroup", rule))
	assert.False(t, n.delIDs["jobgroup/job1"])
}

func TestNodeGroupAddNodeNormalizesJob(t *testing.T) {
	n := newTestNode()
	rule := mustTestRule(t, "r1", "* * * * * *", []string{"g2"}, nil, nil)
	n.groups["g2"] = &cronsun.Group{ID: "g2", NodeIDs: []string{"node2"}}
	n.addJob(newTestJob("job1", "jobgroup", rule), false)

	repoJob := newTestJob("job1", "jobgroup", rule)
	repoJob.Kind = cronsun.KindAlone
	repoJob.Parallels = 3
	n.repo = &cronsun.Repository{Jobs: &staticJobStore{job: repoJob}}

	n.groupAddNode(&cronsun.Group{ID: "g2", NodeIDs: []string{"node1", "node2"}})

	require.Contains(t, n.jobs, "jobgroup/job1")
	assert.Equal(t, int64(1), n.jobs["jobgroup/job1"].Parallels)
	require.Contains(t, n.cmds, "jobgroup/job1/r1")
	assert.False(t, n.delIDs["jobgroup/job1"])
}

func TestKillExcutingProcRejectsInvalidPID(t *testing.T) {
	for _, id := range []string{"", "abc", "0", "1", "-5"} {
		_, err := parseKillPID(id)
		assert.Error(t, err, "pid %q should be rejected", id)
	}
	pid, err := parseKillPID("12345")
	require.NoError(t, err)
	assert.Equal(t, 12345, pid)
}
