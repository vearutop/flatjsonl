package flatjsonl_test

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vearutop/flatjsonl/flatjsonl"
)

func TestInspect(t *testing.T) {
	fn := filepath.Join(t.TempDir(), "in.jsonl")
	require.NoError(t, os.WriteFile(fn, []byte(
		`{"a":1,"b":"x","c":{"d":1.5,"e":true},"l":[1,2]}`+"\n"+
			`{"a":2,"b":"","c":{"d":2.5},"n":null}`+"\n"+
			`{"a":3,"b":"zz"}`+"\n"), 0o600))

	res, err := flatjsonl.Inspect(flatjsonl.Flags{}, flatjsonl.Config{}, flatjsonl.Input{FileName: fn})
	require.NoError(t, err)

	assert.Equal(t, int64(3), res.Lines)

	got := map[string]flatjsonl.KeyInfo{}
	for _, k := range res.Keys {
		got[k.Key] = k
	}

	check := func(key, typ string, count int64, examples ...string) {
		t.Helper()

		assert.Equal(t, typ, got[key].Type, key)
		assert.Equal(t, count, got[key].Count, key)
		assert.Contains(t, examples, got[key].Example, key) // Lines are read concurrently, any example will do.
	}

	check(".a", "int", 3, "1", "2", "3")
	check(".b", "string", 3, "x", "zz") // The empty string is counted but never an example.
	check(".c.d", "float", 2, "1.5", "2.5")
	check(".c.e", "bool", 1, "true")
	assert.Equal(t, int64(1), got[".l.[0]"].Count)
	assert.Contains(t, got, ".n")
	assert.NotContains(t, got, ".c", "objects are not columns")
}

func TestInspect_maxLinesKeys(t *testing.T) {
	fn := filepath.Join(t.TempDir(), "in.jsonl")
	require.NoError(t, os.WriteFile(fn, []byte(`{"a":1}`+"\n"+`{"late":1}`+"\n"), 0o600))

	res, err := flatjsonl.Inspect(flatjsonl.Flags{MaxLinesKeys: 1}, flatjsonl.Config{}, flatjsonl.Input{FileName: fn})
	require.NoError(t, err)
	require.Len(t, res.Keys, 1)
	assert.Equal(t, ".a", res.Keys[0].Key)
}

// Lines must be the number of scanned lines, so that Count/Lines is a share of at most 100%.
func TestInspect_lines(t *testing.T) {
	fn := filepath.Join(t.TempDir(), "in.log")
	require.NoError(t, os.WriteFile(fn, []byte(strings.Repeat(`{"tag":"install"}`+"\n", 5000)), 0o600))

	res, err := flatjsonl.Inspect(flatjsonl.Flags{}, flatjsonl.Config{}, flatjsonl.Input{FileName: fn})
	require.NoError(t, err)
	assert.Equal(t, int64(1000), res.Lines)
	assert.Equal(t, int64(1000), res.Keys[0].Count)
}

func TestProcessor_Close(t *testing.T) {
	// Counts memory watcher goroutines, other tests do not affect the count when they close their processors.
	watchers := func() int {
		var b bytes.Buffer

		require.NoError(t, pprof.Lookup("goroutine").WriteTo(&b, 1))

		return strings.Count(b.String(), "watchMemUsage")
	}

	before := watchers()

	p, err := flatjsonl.NewProcessor(flatjsonl.Flags{MemLimit: 1000}, flatjsonl.Config{})
	require.NoError(t, err)

	assert.Eventually(t, func() bool { return watchers() > before }, 2*time.Second, 5*time.Millisecond, "watcher must start")

	require.NoError(t, p.Close())
	require.NoError(t, p.Close(), "closing twice is fine")

	assert.Eventually(t, func() bool { return watchers() <= before }, 2*time.Second, 5*time.Millisecond, "watcher must stop")
}
