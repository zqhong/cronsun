package web

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/web/session"
)

type testSessionStore struct {
	mu   sync.Mutex
	data map[string][]byte
}

func newTestSessionStore() *testSessionStore {
	return &testSessionStore{data: map[string][]byte{}}
}

func (s *testSessionStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.data[key]
	if !ok {
		return nil, cronsun.ErrNotFound
	}
	return append([]byte(nil), b...), nil
}

func (s *testSessionStore) Put(ctx context.Context, key string, data []byte, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = append([]byte(nil), data...)
	return nil
}

func (s *testSessionStore) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.data[key]
	return ok, nil
}

func (s *testSessionStore) Delete(ctx context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, key)
	return nil
}

func setupWebTestSession(t *testing.T) *session.StoreManager {
	t.Helper()
	oldCfg := conf.Get()
	if oldCfg.Web == nil {
		dir := t.TempDir()
		confFile := filepath.Join(dir, "base.json")
		content := `{
			"Web": {
				"Auth": {"Enabled": true},
				"Session": {"Expiration": 3600, "CookieName": "test_sid", "StorePrefixPath": "/sess/"}
			},
			"Sql": {"Driver": "sqlite3", "DSN": ":memory:"},
			"Ttl": 10,
			"ProcTtl": 60,
			"Mail": {"Enable": false}
		}`
		require.NoError(t, os.WriteFile(confFile, []byte(content), 0o600))
		conf.Reset()
		require.NoError(t, conf.Init(confFile, false))
		t.Cleanup(func() {
			conf.Set(oldCfg)
			conf.Reset()
		})
	} else {
		oldEnabled := oldCfg.Web.Auth.Enabled
		oldCfg.Web.Auth.Enabled = true
		t.Cleanup(func() { oldCfg.Web.Auth.Enabled = oldEnabled })
	}

	oldManager := sessManager
	mgr := session.NewManager(newTestSessionStore(), conf.Get().Web.Session)
	sessManager = mgr
	t.Cleanup(func() { sessManager = oldManager })
	return mgr
}

func newTestSessionCookie(t *testing.T, mgr *session.StoreManager, email string, data map[any]any) *http.Cookie {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	sess, err := mgr.Get(rec, req)
	require.NoError(t, err)
	sess.Email = email
	maps.Copy(sess.Data, data)
	require.NoError(t, sess.Store())
	cookies := rec.Result().Cookies()
	require.NotEmpty(t, cookies)
	return cookies[0]
}

func TestBaseHandlerRecoversPanic(t *testing.T) {
	setupWebTestSession(t)
	h := NewBaseHandler(func(ctx *Context) {
		panic("boom")
	})
	req := httptest.NewRequest(http.MethodGet, "/panic", nil)
	rec := httptest.NewRecorder()
	require.NotPanics(t, func() { h.ServeHTTP(rec, req) })
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Contains(t, rec.Body.String(), "Internal Server Error")
}

func TestAuthHandlerRejectsMissingOrInvalidRole(t *testing.T) {
	mgr := setupWebTestSession(t)
	okHandler := NewAuthHandler(func(ctx *Context) {
		outJSONWithCode(ctx.W, http.StatusOK, nil)
	}, cronsun.Reporter)
	permittedHandler := func(t *testing.T, cookie *http.Cookie) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.AddCookie(cookie)
		rec := httptest.NewRecorder()
		okHandler.ServeHTTP(rec, req)
		return rec
	}

	t.Run("missing role", func(t *testing.T) {
		cookie := newTestSessionCookie(t, mgr, "u@example.com", nil)
		rec := permittedHandler(t, cookie)
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.Contains(t, rec.Body.String(), "role unknow.")
	})

	t.Run("invalid role type", func(t *testing.T) {
		cookie := newTestSessionCookie(t, mgr, "u@example.com", map[any]any{"role": "Administrator"})
		rec := permittedHandler(t, cookie)
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.Contains(t, rec.Body.String(), "role unknow.")
	})

	t.Run("missing login", func(t *testing.T) {
		cookie := newTestSessionCookie(t, mgr, "", map[any]any{"role": cronsun.Administrator})
		rec := permittedHandler(t, cookie)
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.Contains(t, rec.Body.String(), "please login.")
	})

	t.Run("valid role", func(t *testing.T) {
		cookie := newTestSessionCookie(t, mgr, "u@example.com", map[any]any{"role": cronsun.Administrator})
		rec := permittedHandler(t, cookie)
		assert.Equal(t, http.StatusOK, rec.Code)
	})
}

func TestGetPageSizeBounds(t *testing.T) {
	assert.Equal(t, 50, getPageSize(""))
	assert.Equal(t, 50, getPageSize("bad"))
	assert.Equal(t, 50, getPageSize("0"))
	assert.Equal(t, 50, getPageSize("-5"))
	assert.Equal(t, 5, getPageSize("5"))
	assert.Equal(t, 200, getPageSize("200"))
	assert.Equal(t, 200, getPageSize("201"))
	assert.Equal(t, 200, getPageSize("10000"))
}
