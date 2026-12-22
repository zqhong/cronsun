package conf

import (
	"os"
	"path/filepath"
	"testing"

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
	})

	t.Run("mysql dsn adds parseTime", func(t *testing.T) {
		c := &SQLConfig{Driver: "mysql", DSN: "u:p@tcp(db:3306)/cronsun"}
		_, dsn, err := c.Normalize()
		require.NoError(t, err)
		assert.Contains(t, dsn, "parseTime=true")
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
