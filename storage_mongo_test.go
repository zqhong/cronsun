package cronsun

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/mgo.v2/bson"
)

func TestBuildJobLogQuery(t *testing.T) {
	begin := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)

	query := buildJobLogQuery(JobLogFilter{
		Hostnames:    []string{" host1 ", ""},
		Names:        []string{"job"},
		IPs:          []string{"10.0.0.1"},
		JobIDs:       []string{"j1", "j2"},
		Begin:        begin,
		EndExclusive: end,
		FailedOnly:   true,
	})

	assert.Equal(t, bson.M{"$in": []string{"10.0.0.1"}}, query["ip"])
	assert.Equal(t, bson.M{"$in": []string{"j1", "j2"}}, query["jobId"])
	assert.Equal(t, bson.M{"$gte": begin}, query["beginTime"])
	assert.Equal(t, bson.M{"$lt": end}, query["endTime"])
	assert.Equal(t, false, query["success"])

	or, ok := query["$or"].([]bson.M)
	require.True(t, ok)
	require.Len(t, or, 2)

	hostRegex, ok := or[0]["hostname"].(bson.M)["$regex"].(bson.RegEx)
	require.True(t, ok)
	assert.Equal(t, "host1", hostRegex.Pattern)
	assert.Equal(t, "i", hostRegex.Options)

	nameRegex, ok := or[1]["name"].(bson.M)["$regex"].(bson.RegEx)
	require.True(t, ok)
	assert.Equal(t, "job", nameRegex.Pattern)
}

func TestJobLogListOptionsMapping(t *testing.T) {
	skip, limit := jobLogListSkipLimit(LogListOptions{Page: 3, PageSize: 10})
	assert.Equal(t, 20, skip)
	assert.Equal(t, 10, limit)

	skip, limit = jobLogListSkipLimit(LogListOptions{Page: 0, PageSize: 0})
	assert.Equal(t, 0, skip)
	assert.Equal(t, 50, limit)

	assert.Equal(t, "beginTime", jobLogListSort(LogListOptions{Order: SortAsc}))
	assert.Equal(t, "-beginTime", jobLogListSort(LogListOptions{Order: SortDesc}))
}

func TestJobLogMongoConversions(t *testing.T) {
	id := bson.NewObjectId()
	now := time.Now()
	rec := mongoJobLog{
		ID:        id,
		JobID:     "j1",
		JobGroup:  "g1",
		User:      "root",
		Name:      "job",
		Node:      "n1",
		Hostname:  "host1",
		IP:        "10.0.0.1",
		Command:   "echo hi",
		Output:    "ok",
		Success:   true,
		BeginTime: now,
		EndTime:   now.Add(time.Second),
	}

	logEntry := jobLogFromMongo(rec)
	assert.Equal(t, id.Hex(), logEntry.ID)
	assert.Equal(t, "j1", logEntry.JobID)
	assert.Equal(t, "ok", logEntry.Output)
	assert.True(t, logEntry.Success)

	converted, err := jobLogToMongo(&JobLog{ID: id.Hex(), JobID: "j1"})
	require.NoError(t, err)
	assert.Equal(t, id, converted.ID)

	generated, err := jobLogToMongo(&JobLog{JobID: "j1"})
	require.NoError(t, err)
	assert.NotEmpty(t, generated.ID.Hex())

	_, err = jobLogToMongo(&JobLog{ID: "not-an-object-id"})
	require.Error(t, err)

	latest := jobLatestLogFromMongo(mongoJobLatestLog{
		JobID:    "j1",
		RefLogID: id.Hex(),
		Success:  true,
	})
	assert.Equal(t, id.Hex(), latest.RefLogID)
	assert.Equal(t, id.Hex(), latest.ID)

	latest = jobLatestLogFromMongo(mongoJobLatestLog{ID: id, JobID: "j1"})
	assert.Equal(t, id.Hex(), latest.ID)
}

func TestAccountMongoConversions(t *testing.T) {
	id := bson.NewObjectId()
	createTime := time.Now()
	acc := accountFromMongo(mongoAccount{
		ID:           id,
		Role:         Administrator,
		Email:        "a@b.c",
		Password:     "pwd",
		Salt:         "salt",
		Status:       UserActived,
		Session:      "sess",
		Unchangeable: true,
		CreateTime:   createTime,
	})
	assert.Equal(t, id.Hex(), acc.ID)
	assert.Equal(t, Administrator, acc.Role)
	assert.Equal(t, "a@b.c", acc.Email)
	assert.Equal(t, "sess", acc.Session)
	assert.True(t, acc.Unchangeable)
	assert.Equal(t, createTime, acc.CreateTime)
}
