package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nlewo/comin/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig(t *testing.T) {
	configPath := "./configuration.yaml"
	expected := types.Configuration{
		Hostname:              "machine",
		StateDir:              "/var/lib/comin",
		StateFilepath:         "/var/lib/comin/state.json",
		PostDeploymentCommand: "/some/path",
		RepositoryType:        "flake",
		RepositorySubdir:      ".",
		Remotes: []types.Remote{
			{
				Name: "origin",
				URL:  "https://framagit.org/owner/infra",
				Auth: types.Auth{
					AccessToken:     "",
					AccessTokenPath: "./secret",
					Username:        "comin",
				},
				Timeout: 300,
				Branches: types.Branches{
					Main:    types.Branch{Operation: "switch"},
					Testing: types.Branch{Operation: "test"},
				},
			},
			{
				Name: "local",
				URL:  "/home/owner/git/infra",
				Auth: types.Auth{
					AccessToken:     "",
					AccessTokenPath: "",
					Username:        "comin",
				},
				Timeout: 300,
				Branches: types.Branches{
					Main:    types.Branch{Operation: "switch"},
					Testing: types.Branch{Operation: "test"},
				},
			},
		},
		ApiServer: types.HttpServer{
			ListenAddress: "127.0.0.1",
			Port:          4242,
		},
		Exporter: types.HttpServer{
			ListenAddress: "0.0.0.0",
			Port:          4243,
		},
		Grpc: types.Grpc{
			UnixSocketPath:  "/run/comin-grpc.sock",
			UnixSocketMode:  "0770",
			UnixSocketGroup: "",
		},
		EvalTimeout:     1800,
		BuildTimeout:    1800,
		BuildRetryTimer: 30,
	}
	config, err := Read(configPath)
	assert.Nil(t, err)
	assert.Equal(t, expected, config)
}

func TestConfigWithMissingTokenFile(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "missing-token")
	configPath := filepath.Join(dir, "configuration.yaml")
	content := fmt.Sprintf("repository_type: flake\nremotes:\n  - auth:\n      access_token_path: %q\n", tokenPath)
	if err := os.WriteFile(configPath, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}

	config, err := Read(configPath)
	if err != nil {
		t.Fatalf("Read(%q) with missing token file = %v, want no error", configPath, err)
	}
	if len(config.Remotes) != 1 {
		t.Fatalf("Read(%q) remote count = %d, want 1", configPath, len(config.Remotes))
	}
	if got := config.Remotes[0].Auth.AccessTokenPath; got != tokenPath {
		t.Errorf("Read(%q) token path = %q, want %q", configPath, got, tokenPath)
	}
	if got := config.Remotes[0].Auth.AccessToken; got != "" {
		t.Errorf("Read(%q) cached token = %q, want empty", configPath, got)
	}
}

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "configuration.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0600))
	return path
}

func manifestConfigYAML(manifestURL, cacheURL, extra string) string {
	return fmt.Sprintf(
		"hostname: shard\nstate_dir: /var/lib/comin-manifest\nmanifest:\n  url: %q\n  cache_url: %q\n%s",
		manifestURL, cacheURL, extra)
}

func TestConfigManifest(t *testing.T) {
	config, err := Read(writeConfig(t, manifestConfigYAML(
		"https://manifest.example/releases/shard.json", "https://cache.example", "")))
	require.NoError(t, err)
	assert.Equal(t, &types.Manifest{
		URL:          "https://manifest.example/releases/shard.json",
		CacheURL:     "https://cache.example",
		PollInterval: 60,
		Operation:    types.OperationTest,
	}, config.Manifest)
	assert.Equal(t, "/var/lib/comin-manifest/state.json", config.StateFilepath)
	assert.Empty(t, config.Remotes)
}

func TestConfigManifestSwitchOperation(t *testing.T) {
	config, err := Read(writeConfig(t, manifestConfigYAML(
		"https://manifest.example/releases/shard.json", "https://cache.example",
		"  poll_interval: 30\n  operation: switch\n")))
	require.NoError(t, err)
	assert.Equal(t, 30, config.Manifest.PollInterval)
	assert.Equal(t, types.OperationSwitch, config.Manifest.Operation)
}

func TestConfigManifestInvalid(t *testing.T) {
	validURL := "https://manifest.example/releases/shard.json"
	validCacheURL := "https://cache.example"
	tests := []struct {
		name    string
		content string
		wantErr string
		// leak is a payload that must never appear in the error.
		leak string
	}{
		{
			name:    "plain http url",
			content: manifestConfigYAML("http://manifest.example/releases/shard.json", validCacheURL, ""),
			wantErr: "must be an HTTPS URL",
			leak:    "manifest.example",
		},
		{
			name:    "missing url",
			content: manifestConfigYAML("", validCacheURL, ""),
			wantErr: "must be an HTTPS URL",
		},
		{
			name:    "credentials in url",
			content: manifestConfigYAML("https://user:s3cr3t@manifest.example/releases/shard.json", validCacheURL, ""),
			wantErr: "must not contain credentials",
			leak:    "s3cr3t",
		},
		{
			name:    "query string",
			content: manifestConfigYAML("https://manifest.example/releases/shard.json?token=s3cr3t", validCacheURL, ""),
			wantErr: "must not have a query string",
			leak:    "s3cr3t",
		},
		{
			name:    "bare question mark",
			content: manifestConfigYAML("https://manifest.example/releases/shard.json?", validCacheURL, ""),
			wantErr: "must not have a query string",
			leak:    "manifest.example",
		},
		{
			name:    "fragment",
			content: manifestConfigYAML("https://manifest.example/releases/shard.json#s3cr3t", validCacheURL, ""),
			wantErr: "must not have a fragment",
			leak:    "s3cr3t",
		},
		{
			name:    "unparseable url",
			content: manifestConfigYAML("https://manifest.example:bad/releases/shard.json", validCacheURL, ""),
			wantErr: "is not a valid URL",
			leak:    "manifest.example",
		},
		{
			name:    "plain http cache url",
			content: manifestConfigYAML(validURL, "http://cache.example", ""),
			wantErr: "must be an HTTPS URL",
			leak:    "cache.example",
		},
		{
			name:    "missing cache url",
			content: manifestConfigYAML(validURL, "", ""),
			wantErr: "must be an HTTPS URL",
		},
		{
			name:    "cache url query string",
			content: manifestConfigYAML(validURL, "https://cache.example?token=s3cr3t", ""),
			wantErr: "must not have a query string",
			leak:    "s3cr3t",
		},
		{
			name:    "cache url fragment",
			content: manifestConfigYAML(validURL, "https://cache.example#s3cr3t", ""),
			wantErr: "must not have a fragment",
			leak:    "s3cr3t",
		},
		{
			name:    "boot operation",
			content: manifestConfigYAML(validURL, validCacheURL, "  operation: boot\n"),
			wantErr: "must be 'test' or 'switch'",
		},
		{
			name:    "negative poll interval",
			content: manifestConfigYAML(validURL, validCacheURL, "  poll_interval: -1\n"),
			wantErr: "must not be negative",
		},
		{
			name: "git remotes",
			content: manifestConfigYAML(validURL, validCacheURL,
				"remotes:\n  - name: origin\n    url: https://example.com/infra\n"),
			wantErr: "does not support remotes",
		},
		{
			name:    "git submodules",
			content: manifestConfigYAML(validURL, validCacheURL, "submodules: true\n"),
			wantErr: "does not support submodules",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Read(writeConfig(t, tt.content))
			require.Error(t, err)
			assert.True(t, strings.Contains(err.Error(), tt.wantErr), "error %q does not contain %q", err, tt.wantErr)
			if tt.leak != "" {
				assert.NotContains(t, err.Error(), tt.leak, "the error echoes the rejected URL payload")
			}
		})
	}
}

func TestConfigGitModeStillValidatesRepositoryType(t *testing.T) {
	_, err := Read(writeConfig(t, "hostname: machine\nstate_dir: /var/lib/comin\nrepository_type: git\n"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "repository type")
}
