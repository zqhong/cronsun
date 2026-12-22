//go:build integration

package web

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/mgo.v2/bson"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

func TestIntegrationJobLogs(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)

	now := time.Now().Truncate(time.Second)
	l1 := &cronsun.JobLog{
		ID:        bson.NewObjectId(),
		JobID:     "job-a",
		JobGroup:  "g1",
		Name:      "Alpha Job",
		Node:      "n1",
		Hostname:  "host-a",
		IP:        "10.0.0.1",
		Command:   "echo a",
		Output:    "out-a",
		Success:   true,
		BeginTime: now.Add(-48 * time.Hour),
		EndTime:   now.Add(-48*time.Hour + time.Minute),
	}
	l2 := &cronsun.JobLog{
		ID:        bson.NewObjectId(),
		JobID:     "job-b",
		JobGroup:  "g1",
		Name:      "Beta Job",
		Node:      "n2",
		Hostname:  "host-b",
		IP:        "10.0.0.2",
		Command:   "echo b",
		Output:    "err-b",
		Success:   false,
		BeginTime: now.Add(-24 * time.Hour),
		EndTime:   now.Add(-24*time.Hour + 2*time.Minute),
	}
	l3 := &cronsun.JobLog{
		ID:        bson.NewObjectId(),
		JobID:     "job-a",
		JobGroup:  "g1",
		Name:      "Alpha Job",
		Node:      "n1",
		Hostname:  "host-c",
		IP:        "10.0.0.3",
		Command:   "echo c",
		Output:    "out-c",
		Success:   true,
		BeginTime: now.Add(-10 * time.Minute),
		EndTime:   now.Add(-9 * time.Minute),
	}
	for _, l := range []*cronsun.JobLog{l1, l2, l3} {
		require.NoError(t, cronsun.GetDb().Insert(cronsun.CollJobLog, l))
	}

	latest1 := &cronsun.JobLatestLog{RefLogID: l3.ID.Hex(), JobLog: *l3}
	latest1.ID = bson.NewObjectId()
	latest2 := &cronsun.JobLatestLog{RefLogID: l2.ID.Hex(), JobLog: *l2}
	latest2.ID = bson.NewObjectId()
	require.NoError(t, cronsun.GetDb().Insert(cronsun.CollJobLatestLog, latest1, latest2))

	getLogs := func(query url.Values) logPager {
		t.Helper()
		r := admin.get(withQuery("/v1/logs", query))
		r.expect(t, http.StatusOK)
		var pager logPager
		decodeJSON(t, r, &pager)
		return pager
	}

	pager := getLogs(nil)
	assert.Equal(t, 1, pager.Total)
	require.Len(t, pager.List, 3)
	assert.Equal(t, []bson.ObjectId{l3.ID, l2.ID, l1.ID}, []bson.ObjectId{
		pager.List[0].ID, pager.List[1].ID, pager.List[2].ID,
	})
	for _, l := range pager.List {
		assert.Empty(t, l.Command)
		assert.Empty(t, l.Output)
	}

	pager = getLogs(url.Values{"page": {"1"}, "pageSize": {"2"}})
	assert.Equal(t, 2, pager.Total)
	require.Len(t, pager.List, 2)
	assert.Equal(t, l3.ID, pager.List[0].ID)
	assert.Equal(t, l2.ID, pager.List[1].ID)

	pager = getLogs(url.Values{"page": {"2"}, "pageSize": {"2"}})
	assert.Equal(t, 2, pager.Total)
	require.Len(t, pager.List, 1)
	assert.Equal(t, l1.ID, pager.List[0].ID)

	pager = getLogs(url.Values{"page": {"bad"}, "pageSize": {"bad"}})
	assert.Equal(t, 1, pager.Total)
	assert.Len(t, pager.List, 3)

	pager = getLogs(url.Values{"ips": {"10.0.0.1"}})
	require.Len(t, pager.List, 1)
	assert.Equal(t, l1.ID, pager.List[0].ID)

	pager = getLogs(url.Values{"ids": {"job-a"}})
	require.Len(t, pager.List, 2)
	assert.Equal(t, l3.ID, pager.List[0].ID)
	assert.Equal(t, l1.ID, pager.List[1].ID)

	pager = getLogs(url.Values{"names": {"beta"}})
	require.Len(t, pager.List, 1)
	assert.Equal(t, l2.ID, pager.List[0].ID)

	pager = getLogs(url.Values{"hostnames": {"HOST-A"}})
	require.Len(t, pager.List, 1)
	assert.Equal(t, l1.ID, pager.List[0].ID)

	pager = getLogs(url.Values{"hostnames": {"host-a,host-c"}})
	require.Len(t, pager.List, 2)
	assert.Equal(t, l3.ID, pager.List[0].ID)
	assert.Equal(t, l1.ID, pager.List[1].ID)

	pager = getLogs(url.Values{"failedOnly": {"true"}})
	require.Len(t, pager.List, 1)
	assert.Equal(t, l2.ID, pager.List[0].ID)

	begin := now.Add(-24 * time.Hour).Format("2006-01-02")
	end := now.Format("2006-01-02")
	pager = getLogs(url.Values{"begin": {begin}, "end": {end}})
	require.Len(t, pager.List, 2)
	assert.Equal(t, l3.ID, pager.List[0].ID)
	assert.Equal(t, l2.ID, pager.List[1].ID)

	pager = getLogs(url.Values{"latest": {"true"}})
	assert.Equal(t, 1, pager.Total)
	require.Len(t, pager.List, 2)
	assert.Equal(t, l3.ID, pager.List[0].ID)
	assert.Equal(t, l2.ID, pager.List[1].ID)
	assert.Empty(t, pager.List[0].Command)
	assert.Equal(t, "Alpha Job", pager.List[0].Name)

	expectJSONString(t, admin.get("/v1/log/not-an-id"), http.StatusBadRequest, "invalid ObjectId.")
	expectNull(t, admin.get("/v1/log/"+bson.NewObjectId().Hex()), http.StatusNotFound)

	r := admin.get("/v1/log/" + l1.ID.Hex())
	r.expect(t, http.StatusOK)
	var detail cronsun.JobLog
	decodeJSON(t, r, &detail)
	assert.Equal(t, l1.ID, detail.ID)
	assert.Equal(t, "echo a", detail.Command)
	assert.Equal(t, "out-a", detail.Output)
	assert.True(t, detail.Success)
}

func TestIntegrationNodes(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)

	now := time.Now().Truncate(time.Second)
	n1 := &cronsun.Node{
		ID: "10.0.0.1", PID: "111", IP: "10.0.0.1", Hostname: "host1",
		Version: "v1", UpTime: now, Alived: true,
	}
	n2 := &cronsun.Node{
		ID: "10.0.0.2", PID: "222", IP: "10.0.0.2", Hostname: "host2",
		Version: "v1", UpTime: now, Alived: false,
	}
	require.NoError(t, cronsun.GetDb().Insert(cronsun.CollNode, n1, n2))
	_, err := cronsun.DefalutClient.Put(conf.Config.Node+n1.ID, n1.PID)
	require.NoError(t, err)

	r := admin.get("/v1/nodes")
	r.expect(t, http.StatusOK)
	var nodes []*cronsun.Node
	decodeJSON(t, r, &nodes)
	require.Len(t, nodes, 2)
	byID := make(map[string]*cronsun.Node, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	assert.True(t, byID["10.0.0.1"].Connected)
	assert.True(t, byID["10.0.0.1"].Alived)
	assert.False(t, byID["10.0.0.2"].Connected)

	seedGroup(t, admin, cronsun.Group{ID: "ng1", Name: "NG1", NodeIDs: []string{"10.0.0.2", "10.0.0.9"}})
	seedGroup(t, admin, cronsun.Group{ID: "ng2", Name: "NG2", NodeIDs: []string{"10.0.0.2"}})

	expectJSONString(t, admin.delete("/v1/node/10.0.0.1"),
		http.StatusBadRequest, "can not remove a running node.")
	admin.delete("/v1/node/10.0.0.2").expect(t, http.StatusNoContent)

	r = admin.get("/v1/nodes")
	r.expect(t, http.StatusOK)
	nodes = nil
	decodeJSON(t, r, &nodes)
	require.Len(t, nodes, 1)
	assert.Equal(t, "10.0.0.1", nodes[0].ID)

	for _, tc := range []struct {
		id   string
		want []string
	}{
		{"ng1", []string{"10.0.0.9"}},
		{"ng2", []string{}},
	} {
		r = admin.get("/v1/node/group/" + tc.id)
		r.expect(t, http.StatusOK)
		var g cronsun.Group
		decodeJSON(t, r, &g)
		assert.Equal(t, tc.want, g.NodeIDs, tc.id)
	}
}

func TestIntegrationNodeGroups(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)

	r := admin.get("/v1/node/groups")
	r.expect(t, http.StatusOK)
	var groups []*cronsun.Group
	decodeJSON(t, r, &groups)
	assert.Empty(t, groups)
	assert.Equal(t, "[]", strings.TrimSpace(string(r.Body)))

	admin.put("/v1/node/group", "{").expect(t, http.StatusBadRequest)
	expectJSONString(t,
		admin.put("/v1/node/group", map[string]any{"id": "bad/id", "name": "bad"}),
		http.StatusBadRequest, cronsun.ErrIllegalNodeGroupID.Error())
	expectJSONString(t,
		admin.put("/v1/node/group", map[string]any{"id": "g1", "name": " "}),
		http.StatusBadRequest, cronsun.ErrEmptyNodeGroupName.Error())

	expectNull(t, admin.put("/v1/node/group", map[string]any{
		"name": "Created Group",
		"nids": []string{"n1"},
	}), http.StatusCreated)

	r = admin.get("/v1/node/groups")
	r.expect(t, http.StatusOK)
	groups = nil
	decodeJSON(t, r, &groups)
	require.Len(t, groups, 1)
	assert.NotEmpty(t, groups[0].ID)
	assert.Equal(t, "Created Group", groups[0].Name)
	assert.Equal(t, []string{"n1"}, groups[0].NodeIDs)

	seedGroup(t, admin, cronsun.Group{ID: "g1", Name: "Group 1", NodeIDs: []string{"n1"}})
	seedGroup(t, admin, cronsun.Group{ID: "g1", Name: "Group 1 Updated", NodeIDs: []string{"n1", "n2"}})

	r = admin.get("/v1/node/group/g1")
	r.expect(t, http.StatusOK)
	var g cronsun.Group
	decodeJSON(t, r, &g)
	assert.Equal(t, "Group 1 Updated", g.Name)
	assert.Equal(t, []string{"n1", "n2"}, g.NodeIDs)
	expectNull(t, admin.get("/v1/node/group/missing"), http.StatusNotFound)

	seedJob(t, admin, cronsun.Job{
		ID: "jg1", Name: "JG1", Group: "default", Command: "echo",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *", GroupIDs: []string{"g1", "g2"}}},
	})
	seedJob(t, admin, cronsun.Job{
		ID: "jg2", Name: "JG2", Group: "default", Command: "echo",
		Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *", GroupIDs: []string{"g2"}}},
	})

	admin.delete("/v1/node/group/g1").expect(t, http.StatusNoContent)
	expectNull(t, admin.get("/v1/node/group/g1"), http.StatusNotFound)

	r = admin.get("/v1/job/default-jg1")
	r.expect(t, http.StatusOK)
	var j1 cronsun.Job
	decodeJSON(t, r, &j1)
	require.Len(t, j1.Rules, 1)
	assert.Equal(t, []string{"g2"}, j1.Rules[0].GroupIDs)

	r = admin.get("/v1/job/default-jg2")
	r.expect(t, http.StatusOK)
	var j2 cronsun.Job
	decodeJSON(t, r, &j2)
	require.Len(t, j2.Rules, 1)
	assert.Equal(t, []string{"g2"}, j2.Rules[0].GroupIDs)

	admin.delete("/v1/node/group/missing").expect(t, http.StatusNoContent)
}

func TestIntegrationOverview(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		resetTestState(t)
		admin := loginAdmin(t)
		now := time.Now()

		r := admin.get("/v1/info/overview")
		r.expect(t, http.StatusOK)
		var ov overviewResponse
		decodeJSON(t, r, &ov)
		assert.Zero(t, ov.TotalJobs)
		assert.Nil(t, ov.JobExecuted)
		require.Len(t, ov.JobExecutedDaily, 7)
		for _, s := range ov.JobExecutedDaily {
			require.NotNil(t, s)
			assert.NotEmpty(t, s.Date)
			assert.Zero(t, s.Total)
		}
		assert.Equal(t, now.Format("2006-01-02"), ov.JobExecutedDaily[6].Date)
	})

	t.Run("with jobs and stats", func(t *testing.T) {
		resetTestState(t)
		admin := loginAdmin(t)
		now := time.Now()

		for _, id := range []string{"o1", "o2"} {
			seedJob(t, admin, cronsun.Job{
				ID: id, Name: id, Group: "default", Command: "echo",
				Rules: []*cronsun.JobRule{{ID: "r1", Timer: "0 0 * * *"}},
			})
		}

		today := now.Format("2006-01-02")
		yesterday := now.AddDate(0, 0, -1).Format("2006-01-02")
		require.NoError(t, cronsun.GetDb().Upsert(cronsun.CollStat,
			bson.M{"name": "job"},
			bson.M{"name": "job", "total": 7, "successed": 5, "failed": 2}))
		require.NoError(t, cronsun.GetDb().Upsert(cronsun.CollStat,
			bson.M{"name": "job-day", "date": today},
			bson.M{"name": "job-day", "date": today, "total": 3, "successed": 2, "failed": 1}))
		require.NoError(t, cronsun.GetDb().Upsert(cronsun.CollStat,
			bson.M{"name": "job-day", "date": yesterday},
			bson.M{"name": "job-day", "date": yesterday, "total": 4, "successed": 3, "failed": 1}))

		r := admin.get("/v1/info/overview")
		r.expect(t, http.StatusOK)
		var ov overviewResponse
		decodeJSON(t, r, &ov)
		assert.Equal(t, int64(2), ov.TotalJobs)
		require.NotNil(t, ov.JobExecuted)
		assert.Equal(t, int64(7), ov.JobExecuted.Total)
		assert.Equal(t, int64(5), ov.JobExecuted.Successed)
		assert.Equal(t, int64(2), ov.JobExecuted.Failed)
		require.Len(t, ov.JobExecutedDaily, 7)

		daily := make(map[string]*cronsun.StatExecuted, len(ov.JobExecutedDaily))
		for _, s := range ov.JobExecutedDaily {
			daily[s.Date] = s
		}
		require.Contains(t, daily, today)
		require.Contains(t, daily, yesterday)
		assert.Equal(t, int64(3), daily[today].Total)
		assert.Equal(t, int64(4), daily[yesterday].Total)
	})
}
