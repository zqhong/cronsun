//go:build integration

package web

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

func TestIntegrationVersionAndRouting(t *testing.T) {
	resetTestState(t)
	anon := newAPIClient(t)

	r := anon.get("/v1/version")
	r.expect(t, http.StatusOK)
	var version string
	decodeJSON(t, r, &version)
	assert.Equal(t, cronsun.Version, version)
	assert.Equal(t, "application/json", r.Header.Get("Content-Type"))

	expectJSONString(t, anon.get("/v1/not-exist"), http.StatusNotFound, "Api not found.")

	r = anon.get("/not-exist")
	r.expect(t, http.StatusNotFound)
	assert.Contains(t, r.Header.Get("Content-Type"), "text/html")
	assert.Contains(t, string(r.Body), "404 page not found")
	assert.Contains(t, string(r.Body), "/ui/")

	r = anon.get("/ui/")
	r.expect(t, http.StatusOK)
	assert.Contains(t, string(r.Body), "Cronsun Managerment")

	r = anon.get("/ui/index.html")
	r.expect(t, http.StatusOK)
	assert.Contains(t, string(r.Body), "Cronsun Managerment")

	r = anon.get("/metrics")
	r.expect(t, http.StatusOK)
	assert.Contains(t, r.Header.Get("Content-Type"), "text/plain")
	assert.Contains(t, string(r.Body), "cronsun_goroutines")

	r = anon.get("/ui/not-found.js")
	r.expect(t, http.StatusNotFound)
	assert.Contains(t, string(r.Body), "404 page not found")

	// 静态资源返回正确 Content-Type
	r = anon.get("/ui/")
	r.expect(t, http.StatusOK)
	assert.Contains(t, r.Header.Get("Content-Type"), "text/html")
	r = anon.get("/ui/index.html")
	r.expect(t, http.StatusOK)
	assert.Contains(t, r.Header.Get("Content-Type"), "text/html")

	// 健康检查无需鉴权
	r = anon.get("/healthz")
	r.expect(t, http.StatusOK)
	assert.Contains(t, string(r.Body), `"status":"ok"`)
	r = anon.get("/readyz")
	r.expect(t, http.StatusOK)
	assert.Contains(t, string(r.Body), `"status":"ok"`)
	assert.Contains(t, string(r.Body), "nodesAlive")

	expectJSONString(t, anon.do(http.MethodPost, "/v1/version", nil),
		http.StatusNotFound, "Api not found.")
}

func TestIntegrationSessionAuth(t *testing.T) {
	t.Run("auth disabled", func(t *testing.T) {
		resetTestState(t)
		disableAuth(t)
		anon := newAPIClient(t)

		r := anon.get("/v1/session")
		r.expect(t, http.StatusOK)
		var info sessionInfo
		decodeJSON(t, r, &info)
		assert.False(t, info.EnabledAuth)
		assert.Empty(t, info.Email)
		assert.Zero(t, info.Role)

		r = anon.get("/v1/jobs")
		r.expect(t, http.StatusOK)
		var jobs []jobListItem
		decodeJSON(t, r, &jobs)
		assert.Empty(t, jobs)

		r = anon.get("/v1/admin/accounts")
		r.expect(t, http.StatusOK)
		var accounts []Account
		decodeJSON(t, r, &accounts)
		assert.Len(t, accounts, 1)
	})

	t.Run("login failure and success", func(t *testing.T) {
		resetTestState(t)
		anon := newAPIClient(t)

		expectNull(t, anon.get("/v1/session?check=1"), http.StatusUnauthorized)
		expectJSONString(t, anon.get("/v1/jobs"), http.StatusUnauthorized, "please login.")

		expectJSONString(t,
			anon.get(withQuery("/v1/session", url.Values{"email": {"nobody@example.com"}, "password": {"x"}})),
			http.StatusNotFound, "User [nobody@example.com] not found.")
		expectJSONString(t,
			anon.get(withQuery("/v1/session", url.Values{"email": {"admin@admin.com"}, "password": {"wrong"}})),
			http.StatusBadRequest, "Incorrect password.")

		salt := genSalt()
		require.NoError(t, cronsun.CreateAccount(&cronsun.Account{
			Role:     cronsun.Reporter,
			Email:    "banned@example.com",
			Salt:     salt,
			Password: encryptPassword("pass", salt),
			Status:   cronsun.UserBanned,
		}))
		expectJSONString(t,
			anon.get(withQuery("/v1/session", url.Values{"email": {"banned@example.com"}, "password": {"pass"}})),
			http.StatusForbidden, "Access deny.")

		client := newAPIClient(t)
		r := client.get(withQuery("/v1/session", url.Values{
			"email":    {"admin@admin.com"},
			"password": {"admin"},
			"remember": {"on"},
		}))
		r.expect(t, http.StatusOK)
		var info sessionInfo
		decodeJSON(t, r, &info)
		assert.True(t, info.EnabledAuth)
		assert.Equal(t, "admin@admin.com", info.Email)
		assert.Equal(t, cronsun.Administrator, info.Role)
		cookies := r.Header.Values("Set-Cookie")
		require.NotEmpty(t, cookies)
		assert.Contains(t, cookies[0], conf.Get().Web.Session.CookieName+"=")
		assert.Contains(t, cookies[0], "Max-Age=3600")

		u, err := cronsun.GetAccountByEmail("admin@admin.com")
		require.NoError(t, err)
		require.NotEmpty(t, u.Session)
		data, err := cronsun.DefaultRepository().Sessions.Get(context.Background(), conf.Get().Web.Session.StorePrefixPath+u.Session)
		require.NoError(t, err)
		assert.NotEmpty(t, data)

		r = client.get("/v1/session?check=1")
		r.expect(t, http.StatusOK)
		info = sessionInfo{}
		decodeJSON(t, r, &info)
		assert.Equal(t, "admin@admin.com", info.Email)

		expectNull(t, client.delete("/v1/session"), http.StatusOK)
		expectNull(t, client.get("/v1/session?check=1"), http.StatusUnauthorized)
	})

	t.Run("login rotates fixed session id", func(t *testing.T) {
		resetTestState(t)
		client := newAPIClient(t)
		u, err := url.Parse(testServer.URL)
		require.NoError(t, err)
		fixed := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		cookieName := conf.Get().Web.Session.CookieName
		client.client.Jar.SetCookies(u, []*http.Cookie{{Name: cookieName, Value: fixed, Path: "/"}})

		r := client.get(withQuery("/v1/session", url.Values{
			"email":    {"admin@admin.com"},
			"password": {"admin"},
		}))
		r.expect(t, http.StatusOK)

		account, err := cronsun.GetAccountByEmail("admin@admin.com")
		require.NoError(t, err)
		require.NotEmpty(t, account.Session)
		assert.NotEqual(t, fixed, account.Session, "登录后必须轮换会话 ID")
		cookies := r.Header.Values("Set-Cookie")
		require.NotEmpty(t, cookies)
		assert.NotContains(t, cookies[0], "="+fixed+";")

		_, err = cronsun.DefaultRepository().Sessions.Get(context.Background(),
			conf.Get().Web.Session.StorePrefixPath+fixed)
		assert.ErrorIs(t, err, cronsun.ErrNotFound)
	})

	t.Run("login without remember uses session cookie", func(t *testing.T) {
		resetTestState(t)
		client := newAPIClient(t)
		r := client.get(withQuery("/v1/session", url.Values{
			"email":    {"admin@admin.com"},
			"password": {"admin"},
		}))
		r.expect(t, http.StatusOK)
		cookies := r.Header.Values("Set-Cookie")
		require.Len(t, cookies, 2)
		assert.Contains(t, cookies[0], "Max-Age=3600")
		assert.NotContains(t, cookies[1], "Max-Age=")
		for i, cookie := range cookies {
			assert.Contains(t, cookie, "HttpOnly", "cookie[%d] should keep HttpOnly", i)
			assert.Contains(t, cookie, "SameSite=Lax", "cookie[%d] should keep SameSite", i)
		}
	})
}

func TestIntegrationAuthPermissions(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)

	createAccount := func(email, password string, role cronsun.Role) {
		t.Helper()
		admin.put("/v1/admin/account", map[string]any{
			"role":     role,
			"email":    email,
			"password": password,
		}).expect(t, http.StatusNoContent)
	}
	createAccount("dev@example.com", "devpass", cronsun.Developer)
	createAccount("rep@example.com", "reppass", cronsun.Reporter)

	dev := loginAs(t, "dev@example.com", "devpass")
	rep := loginAs(t, "rep@example.com", "reppass")
	anon := newAPIClient(t)

	for _, path := range []string{
		"/v1/jobs",
		"/v1/logs",
		"/v1/nodes",
		"/v1/node/groups",
		"/v1/job/groups",
		"/v1/info/overview",
		"/v1/configurations",
	} {
		rep.get(path).expect(t, http.StatusOK)
	}

	job := map[string]any{
		"id":    "job-perm",
		"name":  "perm job",
		"cmd":   "echo ok",
		"group": "default",
		"rules": []map[string]any{{"id": "r1", "timer": "0 0 * * *"}},
	}
	expectJSONString(t, rep.put("/v1/job", job), http.StatusUnauthorized, "higher role permission is required.")
	expectJSONString(t, anon.put("/v1/job", job), http.StatusUnauthorized, "please login.")
	dev.put("/v1/job", job).expect(t, http.StatusOK)

	expectJSONString(t, rep.delete("/v1/job/default-job-perm"), http.StatusUnauthorized, "higher role permission is required.")
	expectJSONString(t, dev.get("/v1/admin/accounts"), http.StatusUnauthorized, "higher role permission is required.")
	expectJSONString(t, anon.get("/v1/admin/accounts"), http.StatusUnauthorized, "please login.")

	r := admin.get("/v1/admin/accounts")
	r.expect(t, http.StatusOK)
	var accounts []Account
	decodeJSON(t, r, &accounts)
	assert.Len(t, accounts, 3)
}

func TestIntegrationSetPassword(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)

	admin.post("/v1/user/setpwd", "{").expect(t, http.StatusBadRequest)
	expectJSONString(t, admin.post("/v1/user/setpwd", map[string]string{}), http.StatusBadRequest, "Passowrd is required.")
	expectJSONString(t,
		admin.post("/v1/user/setpwd", map[string]string{"password": "admin"}),
		http.StatusBadRequest, "New passowrd is required.")
	expectJSONString(t,
		admin.post("/v1/user/setpwd", map[string]string{"password": "bad", "newPassword": "newadmin"}),
		http.StatusBadRequest, "Incorrect password.")
	expectNull(t,
		admin.post("/v1/user/setpwd", map[string]string{"password": "admin", "newPassword": "newadmin"}),
		http.StatusOK)

	// 修改密码后旧会话应立即失效，账号上的 session 引用同步清空
	expectNull(t, admin.get("/v1/session?check=1"), http.StatusUnauthorized)
	u, err := cronsun.GetAccountByEmail("admin@admin.com")
	require.NoError(t, err)
	assert.Empty(t, u.Session)

	anon := newAPIClient(t)
	expectJSONString(t,
		anon.get(withQuery("/v1/session", url.Values{"email": {"admin@admin.com"}, "password": {"admin"}})),
		http.StatusBadRequest, "Incorrect password.")
	loginAs(t, "admin@admin.com", "newadmin")

	expectJSONString(t,
		anon.post("/v1/user/setpwd", map[string]string{"password": "newadmin", "newPassword": "another"}),
		http.StatusUnauthorized, "please login.")
}

func TestIntegrationAdminAccounts(t *testing.T) {
	t.Run("list and get", func(t *testing.T) {
		resetTestState(t)
		admin := loginAdmin(t)

		r := admin.get("/v1/admin/accounts")
		r.expect(t, http.StatusOK)
		var accounts []Account
		decodeJSON(t, r, &accounts)
		require.Len(t, accounts, 1)
		assert.Equal(t, "admin@admin.com", accounts[0].Email)
		assert.Equal(t, cronsun.Administrator, accounts[0].Role)
		assert.Equal(t, cronsun.UserActived, accounts[0].Status)
		assert.True(t, accounts[0].Session)
		assert.False(t, accounts[0].CreateTime.IsZero())

		r = admin.get("/v1/admin/account/admin@admin.com")
		r.expect(t, http.StatusOK)
		var account Account
		decodeJSON(t, r, &account)
		assert.Equal(t, "admin@admin.com", account.Email)
		assert.True(t, account.Session)

		expectJSONString(t, admin.get("/v1/admin/account/missing@example.com"),
			http.StatusNotFound, "Email [missing@example.com] not found.")
	})

	t.Run("create", func(t *testing.T) {
		resetTestState(t)
		admin := loginAdmin(t)

		admin.put("/v1/admin/account", "{").expect(t, http.StatusBadRequest)
		expectJSONString(t,
			admin.put("/v1/admin/account", map[string]any{"role": 0, "email": "a@b.c", "password": "p"}),
			http.StatusBadRequest, "Account role undefined.")
		expectJSONString(t,
			admin.put("/v1/admin/account", map[string]any{"role": 2, "email": " ", "password": "p"}),
			http.StatusBadRequest, "Account email is required.")
		expectJSONString(t,
			admin.put("/v1/admin/account", map[string]any{"role": 2, "email": "a@b.c", "password": " "}),
			http.StatusBadRequest, "Account password is required.")
		expectJSONString(t,
			admin.put("/v1/admin/account", map[string]any{"role": 2, "email": "admin@admin.com", "password": "p"}),
			http.StatusConflict, "Email [admin@admin.com] has been used.")

		admin.put("/v1/admin/account", map[string]any{
			"role":     cronsun.Developer,
			"email":    "dev@example.com",
			"password": "devpass",
		}).expect(t, http.StatusNoContent)

		r := admin.get("/v1/admin/account/dev@example.com")
		r.expect(t, http.StatusOK)
		var account Account
		decodeJSON(t, r, &account)
		assert.Equal(t, cronsun.Developer, account.Role)
		assert.Equal(t, cronsun.UserActived, account.Status)
		assert.False(t, account.Session)

		loginAs(t, "dev@example.com", "devpass")
	})

	t.Run("update", func(t *testing.T) {
		resetTestState(t)
		admin := loginAdmin(t)

		admin.put("/v1/admin/account", map[string]any{
			"role":     cronsun.Developer,
			"email":    "dev@example.com",
			"password": "devpass",
		}).expect(t, http.StatusNoContent)

		admin.post("/v1/admin/account", "{").expect(t, http.StatusBadRequest)
		expectJSONString(t,
			admin.post("/v1/admin/account", map[string]any{"role": 2, "status": 1, "email": "a@b.c"}),
			http.StatusBadRequest, "Account origin email is required.")
		expectJSONString(t,
			admin.post("/v1/admin/account", map[string]any{"originEmail": "dev@example.com", "role": 0, "status": 1, "email": "a@b.c"}),
			http.StatusBadRequest, "Account role undefined.")
		expectJSONString(t,
			admin.post("/v1/admin/account", map[string]any{"originEmail": "dev@example.com", "role": 2, "status": 0, "email": "a@b.c"}),
			http.StatusBadRequest, "Account status undefined.")
		expectJSONString(t,
			admin.post("/v1/admin/account", map[string]any{"originEmail": "dev@example.com", "role": 2, "status": 1, "email": " "}),
			http.StatusBadRequest, "Account email is required.")
		expectJSONString(t,
			admin.post("/v1/admin/account", map[string]any{"originEmail": "missing@example.com", "role": 2, "status": 1, "email": "a@b.c"}),
			http.StatusNotFound, "Email not found.")

		salt := genSalt()
		require.NoError(t, cronsun.CreateAccount(&cronsun.Account{
			Role:         cronsun.Administrator,
			Email:        "root2@example.com",
			Salt:         salt,
			Password:     encryptPassword("root2", salt),
			Status:       cronsun.UserActived,
			Unchangeable: true,
		}))
		expectJSONString(t,
			admin.post("/v1/admin/account", map[string]any{
				"originEmail": "root2@example.com",
				"role":        cronsun.Developer,
				"status":      cronsun.UserActived,
				"email":       "root2new@example.com",
			}),
			http.StatusForbidden, "You can not change this account.")

		expectNull(t, admin.post("/v1/admin/account", map[string]any{
			"originEmail": "dev@example.com",
			"email":       "dev2@example.com",
			"role":        cronsun.Reporter,
			"status":      cronsun.UserActived,
			"password":    "newpass",
		}), http.StatusOK)

		r := admin.get("/v1/admin/account/dev2@example.com")
		r.expect(t, http.StatusOK)
		var account Account
		decodeJSON(t, r, &account)
		assert.Equal(t, cronsun.Reporter, account.Role)
		assert.Equal(t, cronsun.UserActived, account.Status)

		expectJSONString(t, admin.get("/v1/admin/account/dev@example.com"),
			http.StatusNotFound, "Email [dev@example.com] not found.")
		anon := newAPIClient(t)
		expectJSONString(t,
			anon.get(withQuery("/v1/session", url.Values{"email": {"dev@example.com"}, "password": {"devpass"}})),
			http.StatusNotFound, "User [dev@example.com] not found.")
		expectJSONString(t,
			anon.get(withQuery("/v1/session", url.Values{"email": {"dev2@example.com"}, "password": {"devpass"}})),
			http.StatusBadRequest, "Incorrect password.")
		dev2 := loginAs(t, "dev2@example.com", "newpass")

		expectNull(t, admin.post("/v1/admin/account", map[string]any{
			"originEmail": "dev2@example.com",
			"email":       "dev2@example.com",
			"role":        cronsun.Reporter,
			"status":      cronsun.UserBanned,
		}), http.StatusOK)
		// 改状态后会话被清理，账号 session 引用也清空
		bannedAccount, err := cronsun.GetAccountByEmail("dev2@example.com")
		require.NoError(t, err)
		assert.Empty(t, bannedAccount.Session)
		expectJSONString(t,
			anon.get(withQuery("/v1/session", url.Values{"email": {"dev2@example.com"}, "password": {"newpass"}})),
			http.StatusForbidden, "Access deny.")
		expectJSONString(t, dev2.get("/v1/jobs"), http.StatusUnauthorized, "please login.")

		// 邮箱改为已存在账号返回 409
		admin.put("/v1/admin/account", map[string]any{
			"role":     cronsun.Developer,
			"email":    "other@example.com",
			"password": "otherpass",
		}).expect(t, http.StatusNoContent)
		expectJSONString(t, admin.post("/v1/admin/account", map[string]any{
			"originEmail": "dev2@example.com",
			"email":       "other@example.com",
			"role":        cronsun.Reporter,
			"status":      cronsun.UserActived,
		}), http.StatusConflict, "Email [other@example.com] has been used.")

		// Unchangeable 账号修改自身时 role/status 被忽略且不会被登出
		expectNull(t, admin.post("/v1/admin/account", map[string]any{
			"originEmail": "admin@admin.com",
			"email":       "admin@admin.com",
			"role":        cronsun.Reporter,
			"status":      cronsun.UserBanned,
		}), http.StatusOK)
		selfAccount, err := cronsun.GetAccountByEmail("admin@admin.com")
		require.NoError(t, err)
		assert.Equal(t, cronsun.Administrator, selfAccount.Role)
		assert.Equal(t, cronsun.UserActived, selfAccount.Status)
		admin.get("/v1/jobs").expect(t, http.StatusOK)

		// updating self logs the current session out
		u, err := url.Parse(testServer.URL)
		require.NoError(t, err)
		var sessionID string
		for _, c := range admin.client.Jar.Cookies(u) {
			if c.Name == conf.Get().Web.Session.CookieName {
				sessionID = c.Value
			}
		}
		require.NotEmpty(t, sessionID)
		expectNull(t, admin.post("/v1/admin/account", map[string]any{
			"originEmail": "admin@admin.com",
			"email":       "admin@admin.com",
			"role":        cronsun.Administrator,
			"status":      cronsun.UserActived,
			"password":    "changed",
		}), http.StatusUnauthorized)
		_, err = cronsun.DefaultRepository().Sessions.Get(context.Background(),
			conf.Get().Web.Session.StorePrefixPath+sessionID)
		assert.ErrorIs(t, err, cronsun.ErrNotFound, "登出后不应把空会话重新写回存储")
		expectJSONString(t, admin.get("/v1/jobs"), http.StatusUnauthorized, "please login.")
		loginAs(t, "admin@admin.com", "changed")
	})
}

func TestIntegrationConfigurations(t *testing.T) {
	resetTestState(t)
	admin := loginAdmin(t)

	r := admin.get("/v1/configurations")
	r.expect(t, http.StatusOK)
	var cfgResp configurationResponse
	decodeJSON(t, r, &cfgResp)
	assert.False(t, cfgResp.Alarm)
	assert.Zero(t, cfgResp.LogExpirationDays)
	require.NotNil(t, cfgResp.Security)
	assert.Equal(t, conf.Get().Security.Open, cfgResp.Security.Open)
	assert.Equal(t, conf.Get().Security.Users, cfgResp.Security.Users)
	assert.Equal(t, conf.Get().Security.Ext, cfgResp.Security.Ext)

	oldMail := conf.Get().Mail.Enable
	oldEvery := conf.Get().Web.LogCleaner.EveryMinute
	oldDays := conf.Get().Web.LogCleaner.ExpirationDays
	oldOpen := conf.Get().Security.Open
	t.Cleanup(func() {
		conf.Get().Mail.Enable = oldMail
		conf.Get().Web.LogCleaner.EveryMinute = oldEvery
		conf.Get().Web.LogCleaner.ExpirationDays = oldDays
		conf.Get().Security.Open = oldOpen
	})

	conf.Get().Mail.Enable = true
	conf.Get().Web.LogCleaner.EveryMinute = 10
	conf.Get().Web.LogCleaner.ExpirationDays = 5
	conf.Get().Security.Open = true

	r = admin.get("/v1/configurations")
	r.expect(t, http.StatusOK)
	cfgResp = configurationResponse{}
	decodeJSON(t, r, &cfgResp)
	assert.True(t, cfgResp.Alarm)
	assert.Equal(t, 5, cfgResp.LogExpirationDays)
	assert.True(t, cfgResp.Security.Open)
}
