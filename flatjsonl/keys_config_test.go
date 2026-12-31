package flatjsonl_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vearutop/flatjsonl/flatjsonl"
)

type passCounter struct {
	strings.Reader
	data   string
	passes int
}

func (r *passCounter) Reset() {
	r.passes++
	r.Reader.Reset(r.data)
}

func (*passCounter) Compression() string { return "" }

func TestShowKeysConfig(t *testing.T) {
	dir := t.TempDir()
	reader := &passCounter{data: `{"drop":0,"nested":{"a":1},"id":2,"list":[3]}` + "\n"}
	cfg := flatjsonl.Config{
		IncludeKeys:      []string{".id"},
		IncludeKeysRegex: []string{`^\.`},
		ExcludeKeys:      []string{".drop"},
		ReplaceKeys:      map[string]string{".nested.a": "renamed"},
	}

	var output bytes.Buffer

	run := func(cfg flatjsonl.Config, name string, show bool) string {
		t.Helper()

		f := flatjsonl.Flags{ShowKeysConfig: show, CSV: filepath.Join(dir, name), Concurrency: 1}
		p, err := flatjsonl.NewProcessor(f, cfg, flatjsonl.Input{Reader: reader})
		require.NoError(t, err)

		p.Stdout = &output
		require.NoError(t, p.Process())
		require.NoError(t, p.Close())

		data, err := os.ReadFile(f.CSV)
		require.NoError(t, err)

		return string(data)
	}

	first := run(cfg, "first.csv", true)

	assert.Equal(t, 2, reader.passes)

	var saved flatjsonl.Config

	require.NoError(t, json.Unmarshal(output.Bytes(), &saved))
	assert.Equal(t, []string{".id", ".nested.a", ".list.[0]"}, saved.IncludeKeys)
	assert.Empty(t, saved.IncludeKeysRegex)
	assert.Equal(t, cfg.ReplaceKeys, saved.ReplaceKeys)

	reader.passes = 0

	assert.Equal(t, first, run(saved, "again.csv", false))
	assert.Equal(t, 1, reader.passes)
}

func TestShowKeysConfig_scanOnly(t *testing.T) {
	args, flags := os.Args, flag.CommandLine

	t.Cleanup(func() { os.Args, flag.CommandLine = args, flags })

	os.Args = []string{"flatjsonl", "-show-keys-config", "events.jsonl"}
	flag.CommandLine = flag.NewFlagSet("flatjsonl", flag.PanicOnError)

	var f flatjsonl.Flags

	f.Register()
	f.Parse()
	require.True(t, f.ShowKeysConfig)
	require.Empty(t, f.CSV)

	dir := t.TempDir()
	src := filepath.Join(dir, "events.jsonl")
	require.NoError(t, os.WriteFile(src, []byte(`{"left":"x","right":"y"}`+"\n"), 0o600))

	p, err := flatjsonl.NewProcessor(f,
		flatjsonl.Config{ReplaceKeys: map[string]string{".left": "both", ".right": "both"}},
		flatjsonl.Input{FileName: src})
	require.NoError(t, err)

	var output bytes.Buffer
	p.Stdout = &output
	require.NoError(t, p.Process())
	require.NoError(t, p.Close())
	require.NoError(t, os.Remove(src))

	var saved flatjsonl.Config

	require.NoError(t, json.Unmarshal(output.Bytes(), &saved))
	assert.Equal(t, []string{".left", ".right"}, saved.IncludeKeys)
}

func TestShowKeysConfig_errors(t *testing.T) {
	run := func(data string) error {
		t.Helper()

		p, err := flatjsonl.NewProcessor(flatjsonl.Flags{ShowKeysConfig: true, Concurrency: 1},
			flatjsonl.Config{}, flatjsonl.Input{Reader: &passCounter{data: data}})
		require.NoError(t, err)

		r, w := io.Pipe()
		require.NoError(t, r.Close())

		p.Stdout = w
		err = p.Process()

		require.NoError(t, w.Close())
		require.NoError(t, p.Close())

		return err
	}

	require.ErrorContains(t, run("{}\n"), "no keys selected")
	require.ErrorIs(t, run("{\"a\":1}\n"), io.ErrClosedPipe)
}
