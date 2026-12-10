package utils

import (
	"testing"

	pb "github.com/nlewo/comin/pkg/protobuf"
	"github.com/stretchr/testify/assert"
)

func TestRunPostCommand(t *testing.T) {
	g := &pb.Generation{Uuid: "uuid"}

	out, err := RunPostCommand("env", "build", g, "built", "")
	assert.NoError(t, err)
	assert.Contains(t, out, "COMIN_PHASE=build")
	assert.Contains(t, out, "COMIN_GIT_SHA=")
	assert.Contains(t, out, "COMIN_GENERATION=uuid")
	assert.Contains(t, out, "COMIN_STATUS=built")

	out, err = RunPostCommand("env", "deploy", g, "done", "")
	assert.NoError(t, err)
	assert.Contains(t, out, "COMIN_PHASE=deploy")
	assert.Contains(t, out, "COMIN_STATUS=done")
}

func TestRunPostCommandExtras(t *testing.T) {
	g := &pb.Generation{Uuid: "uuid"}

	out, err := RunPostCommand("env", "build", g, "built", "", "COMIN_DRV_PATH=/nix/store/abc")
	assert.NoError(t, err)
	assert.Contains(t, out, "COMIN_DRV_PATH=/nix/store/abc")
}

func TestRunPostCommandManifestSource(t *testing.T) {
	g := &pb.Generation{
		Uuid: "uuid",
		Source: &pb.Source{Source: &pb.Source_Manifest{Manifest: &pb.Manifest{
			Hostname:  "shard",
			Rev:       "0123456789abcdef0123456789abcdef01234567",
			StorePath: "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-nixos-system-shard",
		}}},
	}

	out, err := RunPostCommand("env", "deploy", g, "done", "")
	assert.NoError(t, err)
	assert.Contains(t, out, "COMIN_REVISION=0123456789abcdef0123456789abcdef01234567")
	assert.Contains(t, out, "COMIN_HOSTNAME=shard")
	// There is no commit, branch or message in manifest mode: they stay empty
	// instead of being invented.
	assert.Contains(t, out, "COMIN_GIT_SHA=\n")
	assert.Contains(t, out, "COMIN_GIT_REF=\n")
	assert.Contains(t, out, "COMIN_GIT_MSG=\n")
}

func TestRunPostCommandKeepsGitVariables(t *testing.T) {
	g := &pb.Generation{
		Uuid: "uuid",
		Source: &pb.Source{Source: &pb.Source_Git{Git: &pb.Git{
			Hostname:           "machine",
			SelectedCommitId:   "commit-id",
			SelectedRemoteName: "origin",
			SelectedBranchName: "main",
			SelectedCommitMsg:  "the message\n",
		}}},
	}

	out, err := RunPostCommand("env", "deploy", g, "done", "")
	assert.NoError(t, err)
	assert.Contains(t, out, "COMIN_GIT_SHA=commit-id")
	assert.Contains(t, out, "COMIN_GIT_REF=origin/main")
	assert.Contains(t, out, "COMIN_GIT_MSG=the message")
	assert.Contains(t, out, "COMIN_REVISION=commit-id")
	assert.Contains(t, out, "COMIN_HOSTNAME=machine")
}
