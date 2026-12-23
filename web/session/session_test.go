package session

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

type memorySessionStore struct {
	mu         sync.Mutex
	data       map[string][]byte
	ttl        time.Duration
	touchCalls int
}

func newMemorySessionStore() *memorySessionStore {
	return &memorySessionStore{data: make(map[string][]byte)}
}

func (s *memorySessionStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.data[key]
	if !ok {
		return nil, cronsun.ErrNotFound
	}
	return data, nil
}

func (s *memorySessionStore) Put(ctx context.Context, key string, data []byte, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = append([]byte(nil), data...)
	s.ttl = ttl
	return nil
}

func (s *memorySessionStore) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.data[key]; !ok {
		return false, nil
	}
	s.touchCalls++
	s.ttl = ttl
	return true, nil
}

func (s *memorySessionStore) Delete(ctx context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, key)
	return nil
}

func testSessionConfig() conf.SessionConfig {
	return conf.SessionConfig{
		StorePrefixPath: "/sess/",
		CookieName:      "test_sid",
		Expiration:      3600,
	}
}

func TestSessionManagerCreateAndLoad(t *testing.T) {
	store := newMemorySessionStore()
	mgr := NewManager(store, testSessionConfig())

	// 无 cookie 时创建新会话
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	sess, err := mgr.Get(rec, req)
	require.NoError(t, err)
	require.NotNil(t, sess)
	assert.Len(t, sess.ID(), 32)
	assert.Contains(t, rec.Result().Header.Get("Set-Cookie"), "test_sid="+sess.ID())

	// 保存会话
	sess.Email = "a@b.c"
	sess.Data["role"] = cronsun.Developer
	require.NoError(t, sess.Store())
	assert.Equal(t, "/sess/"+sess.ID(), keyOf(store))
	assert.Equal(t, time.Hour, store.ttl)

	// 携带 cookie 读取会话
	req2 := httptest.NewRequest(http.MethodGet, "/", nil)
	req2.AddCookie(&http.Cookie{Name: "test_sid", Value: sess.ID()})
	got, err := mgr.Get(httptest.NewRecorder(), req2)
	require.NoError(t, err)
	assert.Equal(t, sess.ID(), got.ID())
	assert.Equal(t, "a@b.c", got.Email)
	assert.Equal(t, cronsun.Developer, got.Data["role"])
}

func TestSessionManagerMissingCookieSession(t *testing.T) {
	store := newMemorySessionStore()
	mgr := NewManager(store, testSessionConfig())

	unknown := strings.Repeat("a", 32)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.AddCookie(&http.Cookie{Name: "test_sid", Value: unknown})
	sess, err := mgr.Get(httptest.NewRecorder(), req)
	require.NoError(t, err)
	require.NotNil(t, sess)
	assert.Equal(t, unknown, sess.ID())
	assert.Empty(t, sess.Email)
}

func TestSessionManagerInvalidCookieGeneratesNewKey(t *testing.T) {
	store := newMemorySessionStore()
	mgr := NewManager(store, testSessionConfig())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.AddCookie(&http.Cookie{Name: "test_sid", Value: "bad-key"})
	sess, err := mgr.Get(rec, req)
	require.NoError(t, err)
	require.NotNil(t, sess)
	assert.Len(t, sess.ID(), 32)
	assert.NotEqual(t, "bad-key", sess.ID())
	assert.Contains(t, rec.Result().Header.Get("Set-Cookie"), "test_sid="+sess.ID())
}

func TestSessionDirtyTracksChanges(t *testing.T) {
	store := newMemorySessionStore()
	mgr := NewManager(store, testSessionConfig())

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	sess, err := mgr.Get(httptest.NewRecorder(), req)
	require.NoError(t, err)
	assert.False(t, sess.Dirty())

	sess.Email = "a@b.c"
	assert.True(t, sess.Dirty())

	require.NoError(t, sess.Store())
	assert.False(t, sess.Dirty())

	sess.Data["role"] = cronsun.Developer
	assert.True(t, sess.Dirty())
	require.NoError(t, sess.Store())
	assert.False(t, sess.Dirty())
}

func TestSessionManagerRenewRotatesSession(t *testing.T) {
	store := newMemorySessionStore()
	mgr := NewManager(store, testSessionConfig())
	fixed := strings.Repeat("a", 32)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.AddCookie(&http.Cookie{Name: "test_sid", Value: fixed})
	rec := httptest.NewRecorder()
	sess, err := mgr.Get(rec, req)
	require.NoError(t, err)
	assert.Equal(t, fixed, sess.ID())

	sess.Email = "old@example.com"
	require.NoError(t, sess.Store())

	renewRec := httptest.NewRecorder()
	require.NoError(t, mgr.Renew(renewRec, req, sess))

	assert.NotEqual(t, fixed, sess.ID())
	assert.Len(t, sess.ID(), 32)
	assert.Empty(t, sess.Email)
	_, err = store.Get(context.Background(), "/sess/"+fixed)
	assert.ErrorIs(t, err, cronsun.ErrNotFound)

	cookies := renewRec.Result().Cookies()
	require.NotEmpty(t, cookies)
	assert.Equal(t, "test_sid", cookies[0].Name)
	assert.Equal(t, sess.ID(), cookies[0].Value)

	sess.Email = "new@example.com"
	require.NoError(t, sess.Store())
	_, err = store.Get(context.Background(), "/sess/"+sess.ID())
	require.NoError(t, err)
}

func TestSessionDiscardPreventsRewrite(t *testing.T) {
	store := newMemorySessionStore()
	mgr := NewManager(store, testSessionConfig())
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	sess, err := mgr.Get(rec, req)
	require.NoError(t, err)
	sess.Email = "a@b.c"
	require.True(t, sess.Dirty())
	require.NoError(t, sess.Store())
	require.False(t, sess.Dirty())

	sess.Email = "changed@example.com"
	require.True(t, sess.Dirty())
	sess.Discard()
	assert.False(t, sess.Dirty())
	assert.Empty(t, sess.Email)
}

func TestSessionManagerClean(t *testing.T) {
	store := newMemorySessionStore()
	mgr := NewManager(store, testSessionConfig())
	require.NoError(t, store.Put(context.Background(), "/sess/abc", []byte("x"), time.Minute))

	mgr.CleanSeesionData("abc")
	_, err := store.Get(context.Background(), "/sess/abc")
	assert.ErrorIs(t, err, cronsun.ErrNotFound)

	// Destroy 也清理 cookie 对应会话
	require.NoError(t, store.Put(context.Background(), "/sess/xyz", []byte("x"), time.Minute))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.AddCookie(&http.Cookie{Name: "test_sid", Value: "xyz"})
	mgr.Destroy(httptest.NewRecorder(), req)
	_, err = store.Get(context.Background(), "/sess/xyz")
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
}

func keyOf(store *memorySessionStore) string {
	store.mu.Lock()
	defer store.mu.Unlock()
	for k := range store.data {
		return k
	}
	return ""
}

func TestSessionManagerNotInitializedStore(t *testing.T) {
	mgr := NewManager(nil, testSessionConfig())
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	sess, err := mgr.Get(rec, req)
	require.NoError(t, err)
	assert.NotNil(t, sess)
	assert.ErrorIs(t, mgr.Store(sess), cronsun.ErrNotInitialized)

	// store key prefix sanity
	assert.True(t, strings.HasPrefix(mgr.storeKey("k"), "/sess/"))
}

func TestSessionTouchThrottlesAndDoesNotResurrect(t *testing.T) {
	store := newMemorySessionStore()
	mgr := NewManager(store, testSessionConfig())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	sess, err := mgr.Get(rec, req)
	require.NoError(t, err)
	sess.Email = "a@b.c"
	require.NoError(t, sess.Store())

	// Store 已刷新会话过期时间并记录节流时间戳，紧随其后的 Touch 不再重复写存储
	require.NoError(t, sess.Touch())
	require.NoError(t, sess.Touch())
	store.mu.Lock()
	assert.Equal(t, 0, store.touchCalls)
	store.mu.Unlock()

	// 节流窗口过期后（模拟新实例无 lastTouch 记录）Touch 会写一次且限流
	mgr2 := NewManager(store, testSessionConfig())
	require.NoError(t, mgr2.Touch(sess))
	require.NoError(t, mgr2.Touch(sess))
	store.mu.Lock()
	assert.Equal(t, 1, store.touchCalls)
	store.mu.Unlock()

	// 模拟会话被管理员删除：新 Manager 首次 Touch 不应重建会话
	require.NoError(t, store.Delete(context.Background(), "/sess/"+sess.ID()))
	mgr3 := NewManager(store, testSessionConfig())
	require.NoError(t, mgr3.Touch(sess))
	_, err = store.Get(context.Background(), "/sess/"+sess.ID())
	assert.ErrorIs(t, err, cronsun.ErrNotFound)
}
