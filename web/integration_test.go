//go:build integration

package web

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"gopkg.in/mgo.v2/bson"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

var testServer *httptest.Server

func TestMain(m *testing.M) {
	code, err := setupAndRun(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(code)
}

func setupAndRun(m *testing.M) (int, error) {
	etcdEndpoint := envOr("CRONSUN_TEST_ETCD_ENDPOINT", "http://127.0.0.1:2379")
	mongoHost := envOr("CRONSUN_TEST_MONGO_HOST", "127.0.0.1:27017")

	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	basePrefix := "/cronsun-it-" + suffix
	dbName := "cronsun_it_" + suffix

	cfg := map[string]any{
		"Web": map[string]any{
			"BindAddr": "127.0.0.1:0",
			"Auth":     map[string]any{"Enabled": true},
			"Session": map[string]any{
				"StorePrefixPath": basePrefix + "/sess/",
				"CookieName":      "cronsun_uid",
				"Expiration":      3600,
			},
			"LogCleaner": map[string]any{
				"EveryMinute":    0,
				"ExpirationDays": 3,
			},
		},
		"Node":       basePrefix + "/node/",
		"Proc":       basePrefix + "/proc/",
		"Cmd":        basePrefix + "/cmd/",
		"Once":       basePrefix + "/once/",
		"Csctl":      basePrefix + "/csctl/",
		"Lock":       basePrefix + "/lock/",
		"Group":      basePrefix + "/group/",
		"Noticer":    basePrefix + "/noticer/",
		"Ttl":        10,
		"ReqTimeout": 5,
		"ProcTtl":    600,
		"ProcReq":    5,
		"LockTtl":    600,
		"Etcd": map[string]any{
			"Endpoints":   splitCSV(etcdEndpoint),
			"DialTimeout": 5,
		},
		"Mgo": map[string]any{
			"Hosts":    splitCSV(mongoHost),
			"Database": dbName,
			"Timeout":  15,
		},
		"Mail": map[string]any{
			"Enable":    false,
			"To":        []string{},
			"Keepalive": 60,
		},
		"Security": map[string]any{
			"open":  false,
			"users": []string{"www", "db"},
			"ext":   []string{".sh", ".py"},
		},
	}

	tmpDir, err := os.MkdirTemp("", "cronsun-it-*")
	if err != nil {
		return 1, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return 1, err
	}
	confFile := filepath.Join(tmpDir, "base.json")
	if err := os.WriteFile(confFile, data, 0o600); err != nil {
		return 1, err
	}

	if err := cronsun.Init(confFile, false); err != nil {
		return 1, fmt.Errorf("initialize cronsun with etcd(%s) and mongo(%s): %w", etcdEndpoint, mongoHost, err)
	}
	EnsureJobLogIndex()

	srv, err := InitServer()
	if err != nil {
		return 1, fmt.Errorf("init web server: %w", err)
	}
	testServer = httptest.NewServer(srv.Handler)
	defer func() {
		testServer.Close()
		_, _ = cronsun.DefalutClient.Delete(basePrefix+"/", clientv3.WithPrefix())
		_ = cronsun.GetDb().Session.DB(dbName).DropDatabase()
		_ = cronsun.DefalutClient.Close()
		cronsun.GetDb().Close()
	}()

	return m.Run(), nil
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

type apiResponse struct {
	Status int
	Header http.Header
	Body   []byte
}

type apiClient struct {
	t      *testing.T
	client *http.Client
}

func newAPIClient(t *testing.T) *apiClient {
	t.Helper()
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	return &apiClient{t: t, client: &http.Client{Jar: jar, Timeout: 10 * time.Second}}
}

func (c *apiClient) do(method, path string, body any) apiResponse {
	c.t.Helper()
	var reader io.Reader
	if body != nil {
		switch v := body.(type) {
		case string:
			reader = strings.NewReader(v)
		case []byte:
			reader = bytes.NewReader(v)
		default:
			b, err := json.Marshal(v)
			require.NoError(c.t, err)
			reader = bytes.NewReader(b)
		}
	}
	req, err := http.NewRequest(method, testServer.URL+path, reader)
	require.NoError(c.t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	require.NoError(c.t, err)
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	require.NoError(c.t, err)
	return apiResponse{Status: resp.StatusCode, Header: resp.Header, Body: b}
}

func (c *apiClient) get(path string) apiResponse {
	return c.do(http.MethodGet, path, nil)
}

func (c *apiClient) post(path string, body any) apiResponse {
	return c.do(http.MethodPost, path, body)
}

func (c *apiClient) put(path string, body any) apiResponse {
	return c.do(http.MethodPut, path, body)
}

func (c *apiClient) delete(path string) apiResponse {
	return c.do(http.MethodDelete, path, nil)
}

func (r apiResponse) expect(t *testing.T, status int) apiResponse {
	t.Helper()
	require.Equalf(t, status, r.Status, "unexpected status code, body: %s", string(r.Body))
	return r
}

func decodeJSON(t *testing.T, r apiResponse, v any) {
	t.Helper()
	require.NoError(t, json.Unmarshal(r.Body, v), "decode body %q", string(r.Body))
}

func expectJSONString(t *testing.T, r apiResponse, status int, want string) {
	t.Helper()
	r.expect(t, status)
	var got string
	decodeJSON(t, r, &got)
	assert.Equal(t, want, got)
}

func expectJSONContains(t *testing.T, r apiResponse, status int, want string) {
	t.Helper()
	r.expect(t, status)
	var got string
	decodeJSON(t, r, &got)
	assert.Contains(t, got, want)
}

func expectNull(t *testing.T, r apiResponse, status int) {
	t.Helper()
	r.expect(t, status)
	assert.Equal(t, "null", strings.TrimSpace(string(r.Body)))
}

func withQuery(path string, values url.Values) string {
	if len(values) == 0 {
		return path
	}
	return path + "?" + values.Encode()
}

func resetTestState(t *testing.T) {
	t.Helper()
	conf.Config.Web.Auth.Enabled = true
	conf.Config.Mail.Enable = false
	conf.Config.Web.LogCleaner.EveryMinute = 0
	conf.Config.Web.LogCleaner.ExpirationDays = 3

	for _, prefix := range []string{
		conf.Config.Node,
		conf.Config.Proc,
		conf.Config.Cmd,
		conf.Config.Once,
		conf.Config.Csctl,
		conf.Config.Lock,
		conf.Config.Group,
		conf.Config.Noticer,
		conf.Config.Web.Session.StorePrefixPath,
	} {
		_, err := cronsun.DefalutClient.Delete(prefix, clientv3.WithPrefix())
		require.NoError(t, err)
	}

	db := cronsun.GetDb().DB(conf.Config.Mgo.Database)
	for _, coll := range []string{
		cronsun.CollAccount,
		cronsun.CollNode,
		cronsun.CollJobLog,
		cronsun.CollJobLatestLog,
		cronsun.CollStat,
	} {
		_, err := db.C(coll).RemoveAll(bson.M{})
		require.NoError(t, err)
	}

	EnsureJobLogIndex()
	require.NoError(t, checkAuthBasicData())
}

func insertJobLogDoc(t *testing.T, l *cronsun.JobLog) {
	t.Helper()
	require.True(t, bson.IsObjectIdHex(l.ID), "job log id should be a valid ObjectId hex")
	doc := bson.M{
		"_id":       bson.ObjectIdHex(l.ID),
		"jobId":     l.JobID,
		"jobGroup":  l.JobGroup,
		"user":      l.User,
		"name":      l.Name,
		"node":      l.Node,
		"hostname":  l.Hostname,
		"ip":        l.IP,
		"command":   l.Command,
		"output":    l.Output,
		"success":   l.Success,
		"beginTime": l.BeginTime,
		"endTime":   l.EndTime,
	}
	if !l.Cleanup.IsZero() {
		doc["cleanup"] = l.Cleanup
	}
	require.NoError(t, cronsun.GetDb().Insert(cronsun.CollJobLog, doc))
}

func insertJobLatestLogDoc(t *testing.T, l *cronsun.JobLatestLog) {
	t.Helper()
	doc := bson.M{
		"jobId":     l.JobID,
		"jobGroup":  l.JobGroup,
		"user":      l.User,
		"name":      l.Name,
		"node":      l.Node,
		"hostname":  l.Hostname,
		"ip":        l.IP,
		"command":   l.Command,
		"output":    l.Output,
		"success":   l.Success,
		"beginTime": l.BeginTime,
		"endTime":   l.EndTime,
		"refLogId":  l.RefLogID,
	}
	if !l.Cleanup.IsZero() {
		doc["cleanup"] = l.Cleanup
	}
	if bson.IsObjectIdHex(l.ID) {
		doc["_id"] = bson.ObjectIdHex(l.ID)
	}
	require.NoError(t, cronsun.GetDb().Insert(cronsun.CollJobLatestLog, doc))
}

func disableAuth(t *testing.T) {
	t.Helper()
	conf.Config.Web.Auth.Enabled = false
	t.Cleanup(func() { conf.Config.Web.Auth.Enabled = true })
}

type sessionInfo struct {
	Role        cronsun.Role `json:"role"`
	Email       string       `json:"email"`
	EnabledAuth bool         `json:"enabledAuth"`
}

func loginAs(t *testing.T, email, password string) *apiClient {
	t.Helper()
	c := newAPIClient(t)
	q := url.Values{"email": {email}, "password": {password}}
	r := c.get(withQuery("/v1/session", q))
	r.expect(t, http.StatusOK)
	var info sessionInfo
	decodeJSON(t, r, &info)
	assert.True(t, info.EnabledAuth)
	assert.Equal(t, email, info.Email)
	return c
}

func loginAdmin(t *testing.T) *apiClient {
	t.Helper()
	return loginAs(t, "admin@admin.com", "admin")
}

type jobPayload struct {
	cronsun.Job
	OldGroup string `json:"oldGroup,omitempty"`
}

type jobListItem struct {
	cronsun.Job
	LatestStatus *cronsun.JobLatestLog `json:"latestStatus"`
	NextRunTime  string                `json:"nextRunTime"`
}

func seedJob(t *testing.T, c *apiClient, job cronsun.Job) cronsun.Job {
	t.Helper()
	require.NotEmpty(t, job.ID, "seedJob requires explicit ID")
	if job.Group == "" {
		job.Group = cronsun.DefaultJobGroup
	}
	for i := range job.Rules {
		if job.Rules[i].ID == "" {
			job.Rules[i].ID = fmt.Sprintf("rule-%d", i+1)
		}
	}
	c.put("/v1/job", jobPayload{Job: job}).expect(t, http.StatusOK)
	return job
}

func seedGroup(t *testing.T, c *apiClient, g cronsun.Group) cronsun.Group {
	t.Helper()
	require.NotEmpty(t, g.ID, "seedGroup requires explicit ID")
	c.put("/v1/node/group", g).expect(t, http.StatusOK)
	return g
}

type procItem struct {
	ID      string    `json:"id"`
	JobID   string    `json:"jobId"`
	Group   string    `json:"group"`
	NodeID  string    `json:"nodeId"`
	Time    time.Time `json:"time"`
	Killed  bool      `json:"killed"`
	JobName string    `json:"jobName"`
}

type logPager struct {
	Total int               `json:"total"`
	List  []*cronsun.JobLog `json:"list"`
}

type overviewResponse struct {
	TotalJobs        int64                   `json:"totalJobs"`
	JobExecuted      *cronsun.StatExecuted   `json:"jobExecuted"`
	JobExecutedDaily []*cronsun.StatExecuted `json:"jobExecutedDaily"`
}

type configurationResponse struct {
	Security          *conf.Security `json:"security"`
	Alarm             bool           `json:"alarm"`
	LogExpirationDays int            `json:"log_expiration_days"`
}
