package executor

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testManifestOutPath = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-nixos-system-shard-example"
	testManifestCache   = "https://cache.example"
)

func manifestSource(outPath string) *protobuf.Source {
	return &protobuf.Source{Source: &protobuf.Source_Manifest{Manifest: &protobuf.Manifest{
		Hostname:  "shard",
		Rev:       "0123456789abcdef0123456789abcdef01234567",
		StorePath: outPath,
	}}}
}

// mkSwitchableOutput fakes a copied system closure and its GC root.
func mkSwitchableOutput(t *testing.T, executable bool) (outPath, rootPath string) {
	t.Helper()
	dir := t.TempDir()
	outPath = filepath.Join(dir, "system")
	require.NoError(t, os.MkdirAll(filepath.Join(outPath, "bin"), 0755))
	mode := os.FileMode(0644)
	if executable {
		mode = 0755
	}
	require.NoError(t, os.WriteFile(filepath.Join(outPath, "bin", "switch-to-configuration"), []byte("#!/bin/sh\n"), mode))
	rootPath = filepath.Join(dir, "gcroots", "last-built-generation")
	require.NoError(t, os.MkdirAll(filepath.Dir(rootPath), 0755))
	require.NoError(t, os.Symlink(outPath, rootPath))
	return outPath, rootPath
}

func TestManifestEvalReturnsOutputWithoutSubprocess(t *testing.T) {
	// The PATH of this test has no nix: a subprocess would fail the assertion.
	t.Setenv("PATH", t.TempDir())
	m := NewManifest(testManifestCache, "/nix/var/lib/comin/gcroots/last-built-generation")

	drvPath, outPath, machineId, err := m.Eval(context.Background(), manifestSource(testManifestOutPath), os.Stdout, os.Stderr)
	require.NoError(t, err)
	assert.Empty(t, drvPath)
	assert.Empty(t, machineId)
	assert.Equal(t, testManifestOutPath, outPath)
}

func TestManifestEvalRejectsGitSource(t *testing.T) {
	m := NewManifest(testManifestCache, "/tmp/root")
	_, _, _, err := m.Eval(context.Background(), &protobuf.Source{Source: &protobuf.Source_Git{Git: &protobuf.Git{}}}, os.Stdout, os.Stderr)
	require.Error(t, err)
}

func TestManifestBuildCopiesWithSeparateArgv(t *testing.T) {
	outPath, rootPath := mkSwitchableOutput(t, true)
	m := NewManifest(testManifestCache, rootPath)
	var gotCommand string
	var gotArgs []string
	m.run = func(_ context.Context, command string, args []string, _, _ io.WriteCloser) error {
		gotCommand = command
		gotArgs = args
		return nil
	}

	require.NoError(t, m.Build(context.Background(), "", outPath, os.Stdout, os.Stderr))
	assert.Equal(t, "nix", gotCommand)
	assert.Equal(t, []string{
		"--extra-experimental-features", "nix-command",
		"copy",
		"--from", testManifestCache,
		"--out-link", rootPath,
		outPath,
	}, gotArgs)
}

func TestManifestBuildFailsOnCopyError(t *testing.T) {
	outPath, rootPath := mkSwitchableOutput(t, true)
	m := NewManifest(testManifestCache, rootPath)
	m.run = func(context.Context, string, []string, io.WriteCloser, io.WriteCloser) error {
		return errors.New("cache unreachable")
	}

	err := m.Build(context.Background(), "", outPath, os.Stdout, os.Stderr)
	require.ErrorContains(t, err, "cache unreachable")
}

func TestManifestBuildVerifiesOutput(t *testing.T) {
	fakeRun := func(context.Context, string, []string, io.WriteCloser, io.WriteCloser) error { return nil }

	t.Run("switch script is not executable", func(t *testing.T) {
		outPath, rootPath := mkSwitchableOutput(t, false)
		m := NewManifest(testManifestCache, rootPath)
		m.run = fakeRun
		err := m.Build(context.Background(), "", outPath, os.Stdout, os.Stderr)
		require.ErrorContains(t, err, "not an executable file")
	})

	t.Run("missing switch script", func(t *testing.T) {
		outPath, rootPath := mkSwitchableOutput(t, true)
		require.NoError(t, os.Remove(filepath.Join(outPath, "bin", "switch-to-configuration")))
		m := NewManifest(testManifestCache, rootPath)
		m.run = fakeRun
		err := m.Build(context.Background(), "", outPath, os.Stdout, os.Stderr)
		require.ErrorContains(t, err, "switch-to-configuration")
	})

	t.Run("unregistered root", func(t *testing.T) {
		outPath, rootPath := mkSwitchableOutput(t, true)
		require.NoError(t, os.Remove(rootPath))
		m := NewManifest(testManifestCache, rootPath)
		m.run = fakeRun
		err := m.Build(context.Background(), "", outPath, os.Stdout, os.Stderr)
		require.ErrorContains(t, err, "not registered")
	})

	t.Run("root points at another output", func(t *testing.T) {
		outPath, rootPath := mkSwitchableOutput(t, true)
		other, _ := mkSwitchableOutput(t, true)
		require.NoError(t, os.Remove(rootPath))
		require.NoError(t, os.Symlink(other, rootPath))
		m := NewManifest(testManifestCache, rootPath)
		m.run = fakeRun
		err := m.Build(context.Background(), "", outPath, os.Stdout, os.Stderr)
		require.ErrorContains(t, err, "instead of")
	})
}

func TestManifestBuildRejectsEmptyOutput(t *testing.T) {
	m := NewManifest(testManifestCache, "/tmp/root")
	require.ErrorContains(t, m.Build(context.Background(), "", "", os.Stdout, os.Stderr), "no output path")
}

// TestManifestDeployVerifiesBeforeActivation proves the deployer is not reached
// for an unverifiable output: a real activation would run
// switch-to-configuration, which the test binary must never do.
func TestManifestDeployVerifiesBeforeActivation(t *testing.T) {
	outPath, rootPath := mkSwitchableOutput(t, false)
	m := NewManifest(testManifestCache, rootPath)

	_, _, err := m.Deploy(context.Background(), outPath, "test", nil, os.Stdout, os.Stderr)
	require.ErrorContains(t, err, "not an executable file")
}
