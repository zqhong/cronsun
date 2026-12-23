package conf

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSQLConfigNormalize(t *testing.T) {
	t.Run("sqlite defaults", func(t *testing.T) {
		c := &SQLConfig{Driver: "sqlite"}
		driver, dsn, err := c.Normalize()
		require.NoError(t, err)
		assert.Equal(t, "sqlite3", driver)
		assert.Equal(t, "cronsun.db", dsn)
		assert.Equal(t, 1, c.MaxOpenConns)
	})

	t.Run("sqlite custom dsn", func(t *testing.T) {
		c := &SQLConfig{Driver: "sqlite3", DSN: "/tmp/a.db"}
		driver, dsn, err := c.Normalize()
		require.NoError(t, err)
		assert.Equal(t, "sqlite3", driver)
		assert.Equal(t, "/tmp/a.db", dsn)
	})

	t.Run("mysql from fields", func(t *testing.T) {
		c := &SQLConfig{Driver: "mysql", Host: "db", Port: 3307, User: "u", Password: "p", Database: "cronsun"}
		driver, dsn, err := c.Normalize()
		require.NoError(t, err)
		assert.Equal(t, "mysql", driver)
		assert.Contains(t, dsn, "u:p@tcp(db:3307)/cronsun")
		assert.Contains(t, dsn, "parseTime=true")
		parsed, err := mysql.ParseDSN(dsn)
		require.NoError(t, err)
		assert.Equal(t, time.UTC, parsed.Loc)
	})

	t.Run("mysql dsn adds parseTime and loc", func(t *testing.T) {
		c := &SQLConfig{Driver: "mysql", DSN: "u:p@tcp(db:3306)/cronsun"}
		_, dsn, err := c.Normalize()
		require.NoError(t, err)
		assert.Contains(t, dsn, "parseTime=true")
		assert.Contains(t, dsn, "loc=UTC")
		parsed, err := mysql.ParseDSN(dsn)
		require.NoError(t, err)
		assert.Equal(t, time.UTC, parsed.Loc)
	})

	t.Run("mysql dsn keeps explicit loc", func(t *testing.T) {
		c := &SQLConfig{Driver: "mysql", DSN: "u:p@tcp(db:3306)/cronsun?parseTime=true&loc=UTC"}
		_, dsn, err := c.Normalize()
		require.NoError(t, err)
		assert.NotContains(t, dsn, "loc=Local")
		parsed, err := mysql.ParseDSN(dsn)
		require.NoError(t, err)
		assert.Equal(t, time.UTC, parsed.Loc)
	})

	t.Run("postgres from fields", func(t *testing.T) {
		c := &SQLConfig{Driver: "pg", Host: "db", Port: 5433, User: "u", Password: "p", Database: "cronsun"}
		driver, dsn, err := c.Normalize()
		require.NoError(t, err)
		assert.Equal(t, "postgres", driver)
		assert.Equal(t, "postgres://u:p@db:5433/cronsun?sslmode=disable", dsn)
	})

	t.Run("missing config", func(t *testing.T) {
		var c *SQLConfig
		_, _, err := c.Normalize()
		assert.Error(t, err)
	})

	t.Run("unsupported driver", func(t *testing.T) {
		c := &SQLConfig{Driver: "oracle"}
		_, _, err := c.Normalize()
		assert.Error(t, err)
	})
}

func TestConfParseRejectsSQLiteInClusterMode(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "base.json")
	data := `{
		"Sql": {"Driver": "sqlite3", "DSN": "test.db"},
		"Cluster": true,
		"Mail": {"Enable": false}
	}`
	require.NoError(t, os.WriteFile(file, []byte(data), 0o600))

	c := new(Conf)
	err := c.parse(file)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "sqlite3")
}

func TestSQLConfigMySQLSpecialChars(t *testing.T) {
	c := &SQLConfig{
		Driver:   "mysql",
		Host:     "db",
		Port:     3306,
		User:     "user",
		Password: "p@:/?#%",
		Database: "cronsun",
	}
	driver, dsn, err := c.Normalize()
	require.NoError(t, err)
	assert.Equal(t, "mysql", driver)

	parsed, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	assert.Equal(t, "user", parsed.User)
	assert.Equal(t, "p@:/?#%", parsed.Passwd)
	assert.Equal(t, "db:3306", parsed.Addr)
	assert.Equal(t, "cronsun", parsed.DBName)
	assert.True(t, parsed.ParseTime)
}

func TestConfReloadPublishesNewSnapshot(t *testing.T) {
	old := Get()
	t.Cleanup(func() {
		config.Store(old)
		Reset()
	})

	cur := new(Conf)
	cur.Node = "/old/node/"
	cur.SQL = &SQLConfig{Driver: "sqlite3", DSN: "a.db"}
	cur.Sql = cur.SQL
	cur.TTL = 10
	config.Store(cur)

	dir := t.TempDir()
	file := filepath.Join(dir, "base.json")
	data := `{
		"Node": "/new/node/",
		"Ttl": 20,
		"Sql": {"Driver": "sqlite3", "DSN": "b.db"},
		"Mail": {"Enable": false}
	}`
	require.NoError(t, os.WriteFile(file, []byte(data), 0o600))

	reloader := new(Conf)
	reloader.reload(file)

	reloaded := Get()
	assert.NotSame(t, cur, reloaded)
	assert.Equal(t, int64(20), reloaded.TTL)
	// 路径前缀保持旧值，需要重启生效
	assert.Equal(t, "/old/node/", reloaded.Node)
	// 旧快照不被修改
	assert.Equal(t, int64(10), cur.TTL)
}

func writeValidConfFile(t *testing.T, dir string) string {
	t.Helper()
	file := filepath.Join(dir, "base.json")
	data := `{
		"Node": "/node/",
		"Sql": {"Driver": "sqlite3", "DSN": "test.db"},
		"Mail": {"Enable": false}
	}`
	require.NoError(t, os.WriteFile(file, []byte(data), 0o600))
	return file
}

func TestResetStopsWatcherAndAllowsReinit(t *testing.T) {
	oldConf := Get()
	t.Cleanup(func() {
		Reset()
		config.Store(oldConf)
	})

	file := writeValidConfFile(t, t.TempDir())
	require.NoError(t, Init(file, true))

	watcherMu.Lock()
	w1 := watcher
	watcherMu.Unlock()
	require.NotNil(t, w1)

	Reset()
	watcherMu.Lock()
	assert.Nil(t, watcher)
	watcherMu.Unlock()

	require.NoError(t, Init(file, true))
	watcherMu.Lock()
	w2 := watcher
	watcherMu.Unlock()
	require.NotNil(t, w2)
	assert.NotSame(t, w1, w2)
}

func TestExitIsIdempotent(t *testing.T) {
	t.Cleanup(Reset)
	require.NotPanics(t, func() {
		Exit(nil)
		Exit(nil)
	})
}

func writeConfFile(t *testing.T, file, ttl string) {
	t.Helper()
	data := `{
		"Node": "/node/",
		"Ttl": ` + ttl + `,
		"Sql": {"Driver": "sqlite3", "DSN": "test.db"},
		"Mail": {"Enable": false}
	}`
	require.NoError(t, os.WriteFile(file, []byte(data), 0o600))
}

func atomicReplaceConf(t *testing.T, file, ttl string) {
	t.Helper()
	tmp := file + ".tmp"
	writeConfFile(t, tmp, ttl)
	require.NoError(t, os.Rename(tmp, file))
}

func TestConfWatchReloadsAfterAtomicReplace(t *testing.T) {
	oldDebounce := confWatchDebounce
	confWatchDebounce = 40 * time.Millisecond
	oldCfg := Get()
	t.Cleanup(func() {
		confWatchDebounce = oldDebounce
		Reset()
		config.Store(oldCfg)
	})

	file := filepath.Join(t.TempDir(), "base.json")
	writeConfFile(t, file, "10")
	Reset()
	require.NoError(t, Init(file, true))

	// 编辑器/ConfigMap 通过 rename 原子替换文件后仍应触发热加载
	atomicReplaceConf(t, file, "20")
	require.Eventually(t, func() bool { return Get().TTL == 20 }, time.Second, 10*time.Millisecond)

	// 替换 inode 后 watch 依然有效，后续变更继续生效
	atomicReplaceConf(t, file, "30")
	require.Eventually(t, func() bool { return Get().TTL == 30 }, time.Second, 10*time.Millisecond)
}

func TestConfWatchDebouncesBurstWrites(t *testing.T) {
	oldDebounce := confWatchDebounce
	confWatchDebounce = 80 * time.Millisecond
	oldCfg := Get()
	t.Cleanup(func() {
		confWatchDebounce = oldDebounce
		Reset()
		config.Store(oldCfg)
	})

	file := filepath.Join(t.TempDir(), "base.json")
	writeConfFile(t, file, "10")
	Reset()
	require.NoError(t, Init(file, true))

	// 连续多次写入应合并为一次重载
	atomicReplaceConf(t, file, "11")
	time.Sleep(5 * time.Millisecond)
	atomicReplaceConf(t, file, "12")
	time.Sleep(5 * time.Millisecond)
	atomicReplaceConf(t, file, "13")
	require.Eventually(t, func() bool { return Get().TTL == 13 }, time.Second, 10*time.Millisecond)
}

func TestConfWatchStopsAfterExit(t *testing.T) {
	oldDebounce := confWatchDebounce
	confWatchDebounce = 20 * time.Millisecond
	oldCfg := Get()
	t.Cleanup(func() {
		confWatchDebounce = oldDebounce
		Reset()
		config.Store(oldCfg)
	})

	file := filepath.Join(t.TempDir(), "base.json")
	writeConfFile(t, file, "10")
	Reset()
	require.NoError(t, Init(file, true))

	Exit(nil)
	atomicReplaceConf(t, file, "99")
	time.Sleep(120 * time.Millisecond)
	assert.Equal(t, int64(10), Get().TTL, "Exit 后 watcher 应停止，不再热加载")
}

func TestConfAllowsNodeConfigWithoutSQL(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "base.json")
	data := `{
		"Server": {"Addr": "http://127.0.0.1:9090", "Token": "node-token"},
		"Ttl": 10
	}`
	require.NoError(t, os.WriteFile(file, []byte(data), 0o600))

	c := new(Conf)
	require.NoError(t, c.parse(file))
	assert.Nil(t, c.SQL)
	require.NotNil(t, c.Server)
	assert.Equal(t, "http://127.0.0.1:9090", c.Server.Addr)
	assert.Equal(t, "node-token", c.Server.Token)
}

func TestConfParsesNodeAPIConfig(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "base.json")
	data := `{
		"Sql": {"Driver": "sqlite3", "DSN": "test.db"},
		"NodeAPI": {"BindAddr": "127.0.0.1:9090", "Token": "api-token"}
	}`
	require.NoError(t, os.WriteFile(file, []byte(data), 0o600))

	c := new(Conf)
	require.NoError(t, c.parse(file))
	require.NotNil(t, c.NodeAPI)
	assert.Equal(t, "127.0.0.1:9090", c.NodeAPI.BindAddr)
	assert.Equal(t, "api-token", c.NodeAPI.Token)
}
