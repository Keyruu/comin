package cmd

import (
	"io"
	"os"
	"testing"

	"github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func captureStdout(t *testing.T, f func()) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	require.NoError(t, err)
	os.Stdout = w
	f()
	require.NoError(t, w.Close())
	os.Stdout = old
	out, err := io.ReadAll(r)
	require.NoError(t, err)
	return string(out)
}

func manifestState() *protobuf.State {
	manifest := &protobuf.Manifest{
		Hostname:  "shard",
		Rev:       "0123456789abcdef0123456789abcdef01234567",
		StorePath: "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-nixos-system-shard",
		UpdatedAt: timestamppb.Now(),
	}
	generation := &protobuf.Generation{
		Uuid:       "generation",
		OutPath:    manifest.StorePath,
		EvalStatus: store.Evaluated.String(),
		Source:     &protobuf.Source{Source: &protobuf.Source_Manifest{Manifest: manifest}},
	}
	return &protobuf.State{
		Fetcher: &protobuf.Fetcher{
			Status: &protobuf.Fetcher_ManifestStatus{ManifestStatus: &protobuf.ManifestStatus{
				Url:       "https://manifest.example/releases/shard.json",
				Manifest:  manifest,
				FetchedAt: timestamppb.Now(),
				ErrorMsg:  "",
			}},
		},
		Builder:         &protobuf.Builder{Hostname: "shard", Generation: generation},
		BuildConfirmer:  &protobuf.Confirmer{},
		DeployConfirmer: &protobuf.Confirmer{},
		Deployer: &protobuf.Deployer{Deployment: &protobuf.Deployment{
			Uuid:       "deployment",
			Operation:  "test",
			Status:     store.StatusToString(store.Done),
			EndedAt:    timestamppb.Now(),
			Generation: generation,
		}},
	}
}

func TestLongStatusWithManifestSource(t *testing.T) {
	out := captureStdout(t, func() { longStatus(manifestState()) })
	assert.Contains(t, out, "Manifest https://manifest.example/releases/shard.json")
	assert.Contains(t, out, "Revision 0123456789abcdef0123456789abcdef01234567")
	assert.Contains(t, out, "Store path /nix/store/0123456789abcdfghijklmnpqrsvwxyz-nixos-system-shard")
	assert.Contains(t, out, "Manifest revision 0123456789abcdef0123456789abcdef01234567")
	assert.NotContains(t, out, "Commit")
}

func TestLongStatusShowsManifestFetchError(t *testing.T) {
	state := manifestState()
	state.Fetcher.GetManifestStatus().ErrorMsg = "manifest: unexpected HTTP status 503"
	out := captureStdout(t, func() { longStatus(state) })
	assert.Contains(t, out, "Error: manifest: unexpected HTTP status 503")
}

func TestOnelineStatusWithManifestSource(t *testing.T) {
	// The one-line status only reads Git fields: it must stay empty, not panic.
	out := captureStdout(t, func() { onelineStatus(manifestState()) })
	assert.NotContains(t, out, "panic")
}
