//go:build integration

package web

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/storage/sqlstore"
)

func TestIntegrationJobCRUD(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)

	admin.put("/v1/job", "{").expect(t, http.StatusBadRequest)

	validRule := []map[string]any{{"id": "r1", "timer": "0 0 * * *"}}
	badCases := []struct {
		name string
		body map[string]any
		want string
	}{
		{
			name: "empty name",
			body: map[string]any{"cmd": "echo", "group": "default", "rules": validRule},
			want: cronsun.ErrEmptyJobName.Error(),
		},
		{
			name: "illegal id",
			body: map[string]any{"id": "bad/id", "name": "n", "cmd": "echo", "group": "default", "rules": validRule},
			want: cronsun.ErrIllegalJobID.Error(),
		},
		{
			name: "illegal group",
			body: map[string]any{"name": "n", "cmd": "echo", "group": "bad/group", "rules": validRule},
			want: cronsun.ErrIllegalJobGroupName.Error(),
		},
		{
			name: "empty cmd",
			body: map[string]any{"name": "n", "group": "default", "rules": validRule},
			want: cronsun.ErrEmptyJobCommand.Error(),
		},
		{
			name: "nil timer",
			body: map[string]any{
				"name": "n", "cmd": "echo", "group": "default",
				"rules": []map[string]any{{"id": "r1"}},
			},
			want: cronsun.ErrNilRule.Error(),
		},
		{
			name: "invalid timer",
			body: map[string]any{
				"name": "n", "cmd": "echo", "group": "default",
				"rules": []map[string]any{{"id": "r1", "timer": "bad"}},
			},
			want: "invalid JobRule",
		},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			expectJSONContains(t, admin.put("/v1/job", tc.body), http.StatusBadRequest, tc.want)
		})
	}

	createBody := map[string]any{
		"name":  "created job",
		"group": "g1",
		"cmd":   "echo hello",
		"rules": []map[string]any{{"timer": "*/5 * * * *"}},
	}
	expectNull(t, admin.put("/v1/job", createBody), http.StatusCreated)

	r := admin.get("/v1/jobs")
	r.expect(t, http.StatusOK)
	var list []jobListItem
	decodeJSON(t, r, &list)
	require.Len(t, list, 1)
	created := list[0]
	require.NotEmpty(t, created.ID)
	assert.Equal(t, "created job", created.Name)
	assert.Equal(t, "g1", created.Group)
	assert.Equal(t, "echo hello", created.Command)
	require.Len(t, created.Rules, 1)
	assert.NotEmpty(t, created.Rules[0].ID)
	assert.NotEqual(t, "NO!!", created.NextRunTime)
	assert.Nil(t, created.LatestStatus)

	jobPath := "/v1/job/g1-" + created.ID
	r = admin.get(jobPath)
	r.expect(t, http.StatusOK)
	var got cronsun.Job
	decodeJSON(t, r, &got)
	assert.Equal(t, created.ID, got.ID)
	assert.Equal(t, "created job", got.Name)
	expectJSONString(t, admin.get("/v1/job/g1-missing"), http.StatusNotFound, cronsun.ErrNotFound.Error())

	update := jobPayload{
		ID:      created.ID,
		Name:    "updated job",
		Group:   "g1",
		Command: "echo updated",
		Rules:   []*cronsun.JobRule{{ID: created.Rules[0].ID, Timer: "0 * * * *"}},
	}
	expectNull(t, admin.put("/v1/job", update), http.StatusOK)
	r = admin.get(jobPath)
	r.expect(t, http.StatusOK)
	got = cronsun.Job{}
	decodeJSON(t, r, &got)
	assert.Equal(t, "updated job", got.Name)
	assert.Equal(t, "echo updated", got.Command)

	move := jobPayload{
		ID:       created.ID,
		Name:     "moved job",
		Group:    "g2",
		Command:  "echo moved",
		Rules:    []*cronsun.JobRule{{ID: created.Rules[0].ID, Timer: "0 * * * *"}},
		OldGroup: "g1",
	}
	expectNull(t, admin.put("/v1/job", move), http.StatusOK)
	expectJSONString(t, admin.get("/v1/job/g1-"+created.ID), http.StatusNotFound, cronsun.ErrNotFound.Error())
	r = admin.get("/v1/job/g2-" + created.ID)
	r.expect(t, http.StatusOK)
	got = cronsun.Job{}
	decodeJSON(t, r, &got)
	assert.Equal(t, "g2", got.Group)
	assert.Equal(t, "moved job", got.Name)

	admin.delete("/v1/job/g2-"+created.ID).expect(t, http.StatusNoContent)
	expectJSONString(t, admin.get("/v1/job/g2-"+created.ID), http.StatusNotFound, cronsun.ErrNotFound.Error())
	admin.delete("/v1/job/g2-"+created.ID).expect(t, http.StatusNoContent)

	seedJob(t, admin, cronsun.Job{
		ID: "a1", Name: "a1", Group: "beta", Command: "echo 1",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
	})
	seedJob(t, admin, cronsun.Job{
		ID: "a2", Name: "a2", Group: "alpha", Command: "echo 1",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
	})
	seedJob(t, admin, cronsun.Job{
		ID: "a3", Name: "a3", Group: "alpha", Command: "echo 1",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
	})
	seedJob(t, admin, cronsun.Job{
		ID: "a4", Name: "a4", Group: "", Command: "echo 1",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
	})

	r = admin.get("/v1/job/groups")
	r.expect(t, http.StatusOK)
	var groups []string
	decodeJSON(t, r, &groups)
	assert.Equal(t, []string{"alpha", "beta", "default"}, groups)
}

func TestIntegrationJobList(t *testing.T) {
	t.Run("filters and latest status", func(t *testing.T) {
		resetTestState(t)
		admin := loginAdmin(t)

		seedGroup(t, admin, cronsun.Group{ID: "ng1", Name: "node group 1", NodeIDs: []string{"n3"}})
		seedJob(t, admin, cronsun.Job{
			ID: "j1", Name: "Job 1", Group: "alpha", Command: "echo 1",
			Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *", NodeIDs: []string{"n1"}}},
		})
		seedJob(t, admin, cronsun.Job{
			ID: "j2", Name: "Job 2", Group: "beta", Command: "echo 2",
			Rules: []*cronsun.JobRule{{ID: "r2", Timer: "0 0 * * *", NodeIDs: []string{"n2"}}},
		})
		seedJob(t, admin, cronsun.Job{
			ID: "j3", Name: "Job 3", Group: "alpha", Command: "echo 3",
			Rules: []*cronsun.JobRule{{ID: "r3", Timer: "0 0 * * *", GroupIDs: []string{"ng1"}, ExcludeNodeIDs: []string{"n4"}}},
		})

		insertJobLatestLogDoc(t, &cronsun.JobLatestLog{
			JobLog: cronsun.JobLog{
				ID:        cronsun.NextID(),
				JobID:     "j1",
				JobGroup:  "alpha",
				Name:      "Job 1",
				Node:      "n1",
				Hostname:  "host1",
				IP:        "10.0.0.1",
				Success:   true,
				BeginTime: time.Now().Add(-time.Minute),
				EndTime:   time.Now(),
			},
			RefLogID: cronsun.NextID(),
		})

		badJob := cronsun.Job{
			ID: "j4", Name: "Job 4", Group: "gamma", Command: "echo 4",
			Rules: []*cronsun.JobRule{{ID: "r4", Timer: "bad"}},
		}
		require.NoError(t, cronsun.DefaultRepository().Jobs.Put(context.Background(), &badJob))

		getJobs := func(query url.Values) []jobListItem {
			r := admin.get(withQuery("/v1/jobs", query))
			r.expect(t, http.StatusOK)
			var list []jobListItem
			decodeJSON(t, r, &list)
			return list
		}

		all := getJobs(nil)
		require.Len(t, all, 4)
		byID := make(map[string]jobListItem, len(all))
		for _, item := range all {
			byID[item.ID] = item
		}
		require.NotNil(t, byID["j1"].LatestStatus)
		assert.Equal(t, "j1", byID["j1"].LatestStatus.JobID)
		assert.True(t, byID["j1"].LatestStatus.Success)
		_, err := time.ParseInLocation("2006-01-02 15:04:05", byID["j1"].NextRunTime, time.Local)
		require.NoError(t, err)
		assert.Nil(t, byID["j2"].LatestStatus)
		assert.Equal(t, "NO!!", byID["j4"].NextRunTime)

		alpha := getJobs(url.Values{"group": {"alpha"}})
		require.Len(t, alpha, 2)
		assert.Equal(t, "j1", alpha[0].ID)
		assert.Equal(t, "j3", alpha[1].ID)

		beta := getJobs(url.Values{"group": {"beta"}})
		require.Len(t, beta, 1)
		assert.Equal(t, "j2", beta[0].ID)

		for node, wantID := range map[string]string{"n1": "j1", "n2": "j2", "n3": "j3"} {
			list := getJobs(url.Values{"node": {node}})
			require.Len(t, list, 1, node)
			assert.Equal(t, wantID, list[0].ID, node)
		}
		assert.Empty(t, getJobs(url.Values{"node": {"n4"}}))
	})

	t.Run("malformed stored job", func(t *testing.T) {
		resetTestState(t)
		admin := loginAdmin(t)
		_, err := sqlstore.GetStorage().Client().Job.Create().
			SetJobGroup("alpha").
			SetJobID("bad").
			SetRules("{").
			Save(context.Background())
		require.NoError(t, err)

		r := admin.get("/v1/jobs")
		r.expect(t, http.StatusInternalServerError)
		var msg string
		decodeJSON(t, r, &msg)
		assert.Contains(t, msg, "unexpected end of JSON input")
	})
}

func TestIntegrationJobNodesAndExecute(t *testing.T) {
	t.Run("job nodes", func(t *testing.T) {
		resetTestState(t)
		admin := loginAdmin(t)

		seedGroup(t, admin, cronsun.Group{ID: "g1", Name: "G1", NodeIDs: []string{"n1", "n2", "n3"}})
		seedGroup(t, admin, cronsun.Group{ID: "g2", Name: "G2", NodeIDs: []string{"n3", "n4"}})
		seedJob(t, admin, cronsun.Job{
			ID: "jn", Name: "nodes job", Group: "default", Command: "echo",
			Rules: []*cronsun.JobRule{
				{
					ID: "r1", Timer: "0 0 * * *",
					NodeIDs: []string{"n1", "n5"}, GroupIDs: []string{"g1"}, ExcludeNodeIDs: []string{"n2"},
				},
				{
					ID: "r2", Timer: "0 0 * * *",
					NodeIDs: []string{"n4", "n6"}, GroupIDs: []string{"g2"}, ExcludeNodeIDs: []string{"n4"},
				},
			},
		})

		r := admin.get("/v1/job/default-jn/nodes")
		r.expect(t, http.StatusOK)
		var nodes []string
		decodeJSON(t, r, &nodes)
		assert.ElementsMatch(t, []string{"n1", "n3", "n5", "n6"}, nodes)

		expectJSONString(t, admin.get("/v1/job/default-missing/nodes"),
			http.StatusNotFound, cronsun.ErrNotFound.Error())
	})

	t.Run("execute job", func(t *testing.T) {
		resetTestState(t)
		admin := loginAdmin(t)
		seedJob(t, admin, cronsun.Job{
			ID: "je", Name: "exec job", Group: "default", Command: "echo",
			Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
		})

		ctx := context.Background()
		coord := cronsun.DefaultCoordinator()
		cursor, err := coord.LatestInstructionID(ctx)
		require.NoError(t, err)
		waitOnce := func() cronsun.OnceEvent {
			t.Helper()
			deadline := time.Now().Add(3 * time.Second)
			for {
				list, err := coord.PollInstructions(ctx, cursor, 200)
				require.NoError(t, err)
				for _, ins := range list {
					cursor = ins.ID
					if ins.Kind != cronsun.InstructionOnce {
						continue
					}
					var ev cronsun.OnceEvent
					require.NoError(t, json.Unmarshal([]byte(ins.Payload), &ev))
					return ev
				}
				if time.Now().After(deadline) {
					t.Fatal("timeout waiting once instruction")
				}
				time.Sleep(20 * time.Millisecond)
			}
		}

		admin.put("/v1/job/default-je/execute?node=n1", nil).expect(t, http.StatusNoContent)
		ev := waitOnce()
		assert.Equal(t, "default", ev.Group)
		assert.Equal(t, "je", ev.JobID)
		assert.Equal(t, "n1", ev.NodeID)

		admin.put("/v1/job/default-je/execute", nil).expect(t, http.StatusNoContent)
		ev = waitOnce()
		assert.Equal(t, "default", ev.Group)
		assert.Equal(t, "je", ev.JobID)
		assert.Empty(t, ev.NodeID)
	})
}

func TestIntegrationJobStatusAndBatch(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)
	for _, id := range []string{"j1", "j2", "j3"} {
		seedJob(t, admin, cronsun.Job{
			ID: id, Name: id, Group: "default", Command: "echo",
			Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
		})
	}

	admin.post("/v1/job/default-j1", "{").expect(t, http.StatusBadRequest)

	r := admin.post("/v1/job/default-j1", map[string]bool{"pause": true})
	r.expect(t, http.StatusOK)
	var job cronsun.Job
	decodeJSON(t, r, &job)
	assert.True(t, job.Pause)
	assert.Equal(t, "j1", job.ID)

	r = admin.get("/v1/job/default-j1")
	r.expect(t, http.StatusOK)
	job = cronsun.Job{}
	decodeJSON(t, r, &job)
	assert.True(t, job.Pause)

	r = admin.post("/v1/job/default-j1", map[string]bool{"pause": false})
	r.expect(t, http.StatusOK)
	job = cronsun.Job{}
	decodeJSON(t, r, &job)
	assert.False(t, job.Pause)

	expectJSONString(t,
		admin.post("/v1/job/default-missing", map[string]bool{"pause": true}),
		http.StatusNotFound, cronsun.ErrNotFound.Error())

	expectJSONString(t, admin.post("/v1/jobs/stop", []string{"default/j1"}),
		http.StatusBadRequest, "Unknow batch operation.")
	admin.post("/v1/jobs/pause", "{").expect(t, http.StatusBadRequest)

	expectJSONContains(t,
		admin.post("/v1/jobs/pause", []string{"default/j1", "default/j2", "bad", "default/missing"}),
		http.StatusOK, "2 of 4 updated. failed: bad (invalid id format); default/missing ("+cronsun.ErrNotFound.Error()+")")
	for _, tc := range []struct {
		id     string
		paused bool
	}{{"j1", true}, {"j2", true}, {"j3", false}} {
		r = admin.get("/v1/job/default-" + tc.id)
		r.expect(t, http.StatusOK)
		var j cronsun.Job
		decodeJSON(t, r, &j)
		assert.Equal(t, tc.paused, j.Pause, tc.id)
	}

	expectJSONString(t,
		admin.post("/v1/jobs/start", []string{"default/j1", "default/j2"}),
		http.StatusOK, "2 of 2 updated.")
	for _, id := range []string{"j1", "j2"} {
		r = admin.get("/v1/job/default-" + id)
		r.expect(t, http.StatusOK)
		var j cronsun.Job
		decodeJSON(t, r, &j)
		assert.False(t, j.Pause, id)
	}
}

func TestIntegrationExecutingJobs(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)
	seedJob(t, admin, cronsun.Job{
		ID: "j1", Name: "Job One", Group: "g1", Command: "echo",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
	})
	seedJob(t, admin, cronsun.Job{
		ID: "j2", Name: "Job Two", Group: "g2", Command: "echo",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
	})

	now := time.Now().Truncate(time.Millisecond)
	t1 := now.Add(-3 * time.Minute)
	t2 := now.Add(-1 * time.Minute)
	t3 := now.Add(-2 * time.Minute)
	ctx := context.Background()
	coord := cronsun.DefaultCoordinator()
	for _, p := range []*cronsun.Process{
		{ID: "101", JobID: "j1", Group: "g1", NodeID: "node1", ProcessVal: cronsun.ProcessVal{Time: t1}},
		{ID: "102", JobID: "j1", Group: "g1", NodeID: "node2", ProcessVal: cronsun.ProcessVal{Time: t2, Killed: true}},
		{ID: "103", JobID: "j2", Group: "g2", NodeID: "node1", ProcessVal: cronsun.ProcessVal{Time: t3}},
	} {
		require.NoError(t, coord.PutProc(ctx, p))
	}

	getProcs := func(query string) []procItem {
		t.Helper()
		r := admin.get("/v1/job/executing" + query)
		r.expect(t, http.StatusOK)
		var list []procItem
		decodeJSON(t, r, &list)
		return list
	}

	list := getProcs("")
	require.Len(t, list, 3)
	assert.Equal(t, []string{"102", "103", "101"}, []string{list[0].ID, list[1].ID, list[2].ID})
	assert.Equal(t, "Job One", list[0].JobName)
	assert.Equal(t, "node2", list[0].NodeID)
	assert.True(t, list[0].Killed)
	assert.Equal(t, "Job Two", list[1].JobName)
	assert.Equal(t, "Job One", list[2].JobName)
	assert.True(t, list[0].Time.Equal(t2))
	assert.True(t, list[1].Time.Equal(t3))
	assert.True(t, list[2].Time.Equal(t1))

	assert.Len(t, getProcs("?groups=g1"), 2)
	assert.Len(t, getProcs("?nodes=node1"), 2)
	assert.Len(t, getProcs("?jobs=j2"), 1)
	assert.Len(t, getProcs("?groups=g1&nodes=node2"), 1)
	assert.Len(t, getProcs("?groups=g1,g2&jobs=j1"), 2)
	assert.Empty(t, getProcs("?groups=unknown"))

	expectJSONString(t,
		admin.delete("/v1/job/executing?pid=101&job=j1&group=g1"),
		http.StatusBadRequest, "Invalid process info.")
	expectJSONString(t,
		admin.delete("/v1/job/executing?pid=101&job=j1&group=g1&node=wrong"),
		http.StatusNotFound, "Porcess not found")
	expectJSONString(t,
		admin.delete("/v1/job/executing?pid=101&job=j1&group=g1&node=node1"),
		http.StatusOK, "Killing process")

	gotProc, err := coord.GetProc(ctx, &cronsun.Process{ID: "101", JobID: "j1", Group: "g1", NodeID: "node1"})
	require.NoError(t, err)
	assert.True(t, gotProc.Killed)
	assert.True(t, gotProc.Time.Equal(t1))

	expectJSONString(t,
		admin.delete("/v1/job/executing?pid=101&job=j1&group=g1&node=node1"),
		http.StatusOK, "Killing process")
}

func TestIntegrationJobUpdateVersionConflict(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)

	body := map[string]any{
		"name":  "conflict job",
		"group": "g1",
		"cmd":   "echo v1",
		"rules": []map[string]any{{"timer": "0 0 * * *"}},
	}
	expectNull(t, admin.put("/v1/job", body), http.StatusCreated)

	r := admin.get("/v1/jobs")
	r.expect(t, http.StatusOK)
	var list []jobListItem
	decodeJSON(t, r, &list)
	require.Len(t, list, 1)
	created := list[0]
	require.Equal(t, int64(1), created.Version)

	update := jobPayload{
		Job: cronsun.Job{
			ID:      created.ID,
			Name:    "conflict job v2",
			Group:   "g1",
			Command: "echo v2",
			Rules:   []*cronsun.JobRule{{ID: created.Rules[0].ID, Timer: "0 0 * * *"}},
			Version: created.Version,
		},
	}
	expectNull(t, admin.put("/v1/job", update), http.StatusOK)

	// 使用过期版本更新应返回 409 Conflict
	expectJSONContains(t, admin.put("/v1/job", update), http.StatusConflict, cronsun.ErrValueMayChanged.Error())
}
