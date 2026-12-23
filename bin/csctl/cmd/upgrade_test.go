package cmd

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVersionCompare(t *testing.T) {
	assert.True(t, versionLess("0.2.9", "0.3.0"))
	assert.True(t, versionLess("0.3.0", "0.3.1"))
	assert.False(t, versionLess("0.3.0", "0.3.0"))
	assert.False(t, versionLess("0.10.0", "0.3.0"))
	assert.True(t, versionLess("0.9.9", "0.10.0"))
	assert.True(t, versionLess("1", "1.0.1"))
	assert.False(t, versionLess("1.0", "1"))

	_, ok := parseVersion("0.3.0")
	require.True(t, ok)
	_, ok = parseVersion("bad")
	assert.False(t, ok)
	_, ok = parseVersion("")
	assert.False(t, ok)
}
