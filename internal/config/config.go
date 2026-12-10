package config

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"

	"github.com/nlewo/comin/internal/types"
	"github.com/sirupsen/logrus"
	"gopkg.in/yaml.v2"
)

func Read(path string) (config types.Configuration, err error) {
	file, err := os.Open(path)
	if err != nil {
		return
	}
	defer file.Close() // nolint

	d := yaml.NewDecoder(file)
	if err := d.Decode(&config); err != nil {
		return config, err
	}
	for i, remote := range config.Remotes {
		// On GitLab and GitHub, any non blank username is working
		if remote.Auth.Username == "" {
			config.Remotes[i].Auth.Username = "comin"
		}
		if remote.Timeout == 0 {
			config.Remotes[i].Timeout = 300
		}
		if remote.Branches.Main.Operation == "" {
			config.Remotes[i].Branches.Main.Operation = "switch"
		}
		if remote.Branches.Testing.Operation == "" {
			config.Remotes[i].Branches.Testing.Operation = "test"
		}

	}

	if config.ApiServer.ListenAddress == "" {
		config.ApiServer.ListenAddress = "127.0.0.1"
	}
	if config.ApiServer.Port == 0 {
		config.ApiServer.Port = 4242
	}
	if config.Exporter.ListenAddress == "" {
		config.Exporter.ListenAddress = "0.0.0.0"
	}
	if config.Exporter.Port == 0 {
		config.Exporter.Port = 4243
	}
	if config.StateFilepath == "" {
		config.StateFilepath = filepath.Join(config.StateDir, "state.json")
	}
	if config.RepositorySubdir == "" {
		config.RepositorySubdir = "."
	}
	if config.Manifest != nil {
		if err := validateManifest(config.Manifest); err != nil {
			return config, err
		}
		if len(config.Remotes) > 0 {
			return config, fmt.Errorf("config: manifest mode does not support remotes")
		}
		if config.Submodules {
			return config, fmt.Errorf("config: manifest mode does not support submodules")
		}
	} else {
		// Manifest mode neither clones a repository nor evaluates a flake, so
		// the repository type only matters in Git mode.
		supportedRepositoryTypes := []string{"flake", "nix"}
		if !slices.Contains(supportedRepositoryTypes, config.RepositoryType) {
			return config, fmt.Errorf("config: repository type is '%s' while it be one of '%s'", config.RepositoryType, supportedRepositoryTypes)
		}
	}
	if config.Grpc.UnixSocketPath == "" {
		config.Grpc.UnixSocketPath = "/run/comin-grpc.sock"
	}
	if config.Grpc.UnixSocketMode == "" {
		config.Grpc.UnixSocketMode = "0770"
	}
	if config.EvalTimeout == 0 {
		config.EvalTimeout = 1800
	}
	if config.BuildTimeout == 0 {
		config.BuildTimeout = 1800
	}
	if config.BuildRetryTimer == 0 {
		config.BuildRetryTimer = 30
	}
	logrus.Debugf("Config is '%#v'", config)
	return
}

// validateManifest checks the manifest mode settings and applies the v1
// defaults. The manifest response can never change any of these values.
func validateManifest(manifest *types.Manifest) error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{"url", manifest.URL},
		{"cache_url", manifest.CacheURL},
	} {
		parsed, err := url.Parse(field.value)
		// Never echo the rejected value: a URL can carry a token in its query
		// or credentials, and these errors end up in logs.
		if err != nil {
			return fmt.Errorf("config: manifest %s is not a valid URL", field.name)
		}
		if parsed.Scheme != "https" || parsed.Host == "" {
			return fmt.Errorf("config: manifest %s must be an HTTPS URL", field.name)
		}
		if parsed.User != nil {
			return fmt.Errorf("config: manifest %s must not contain credentials", field.name)
		}
		if parsed.RawQuery != "" || parsed.ForceQuery {
			return fmt.Errorf("config: manifest %s must not have a query string", field.name)
		}
		if parsed.Fragment != "" {
			return fmt.Errorf("config: manifest %s must not have a fragment", field.name)
		}
	}
	if manifest.PollInterval < 0 {
		return fmt.Errorf("config: manifest poll_interval must not be negative, got %d", manifest.PollInterval)
	}
	if manifest.PollInterval == 0 {
		manifest.PollInterval = 60
	}
	switch manifest.Operation {
	case "":
		manifest.Operation = types.OperationTest
	case types.OperationTest, types.OperationSwitch:
	default:
		return fmt.Errorf("config: manifest operation must be '%s' or '%s', got '%s'", types.OperationTest, types.OperationSwitch, manifest.Operation)
	}
	return nil
}

func MkGitConfig(config types.Configuration) types.GitConfig {
	return types.GitConfig{
		Path:                  filepath.Join(config.StateDir, "repository"),
		Dir:                   config.RepositorySubdir,
		Remotes:               config.Remotes,
		GpgPublicKeyPaths:     config.GpgPublicKeyPaths,
		SshAllowedSignersPath: config.SshAllowedSignersPath,
		Submodules:            config.Submodules,
	}
}
