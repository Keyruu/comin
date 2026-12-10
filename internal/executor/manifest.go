package executor

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/nlewo/comin/internal/utils"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/sirupsen/logrus"
)

// Manifest executes a manifest output. The output is already built: it is only
// copied from the configured cache, never evaluated or built locally.
type Manifest struct {
	cacheURL   string
	gcRootPath string
	// run executes the nix command. It is replaceable in tests.
	run func(ctx context.Context, command string, args []string, stdout, stderr io.WriteCloser) error
}

func NewManifest(cacheURL, gcRootPath string) *Manifest {
	logrus.Info("executor: creating a manifest executor")
	return &Manifest{
		cacheURL:   cacheURL,
		gcRootPath: gcRootPath,
		run:        runNixCommand,
	}
}

func (m *Manifest) ReadMachineId() (string, error) {
	return utils.ReadMachineIdLinux()
}

// IsStorePathExist always reports false so a manifest output that is already in
// the store still goes through the copy, which registers the GC root.
func (m *Manifest) IsStorePathExist(string) bool {
	return false
}

func (m *Manifest) NeedToReboot(outPath, operation string) bool {
	return utils.NeedToRebootLinux(outPath, operation)
}

// Eval returns the output path the manifest selects. It runs no subprocess and
// has no derivation or machine-id, both of which are Git concepts.
func (m *Manifest) Eval(_ context.Context, source *protobuf.Source, _, _ io.WriteCloser) (string, string, string, error) {
	manifest := source.GetManifest()
	if manifest == nil {
		return "", "", "", fmt.Errorf("manifest: expected a manifest source")
	}
	return "", manifest.StorePath, "", nil
}

// Build copies the output from the configured cache and registers it as a GC
// root. Every value is a separate argv entry, so a manifest can only name a
// store path and never a command or an option.
func (m *Manifest) Build(ctx context.Context, _, outPath string, stdout, stderr io.WriteCloser) error {
	if outPath == "" {
		return fmt.Errorf("manifest: no output path to copy")
	}
	args := []string{
		"--extra-experimental-features", "nix-command",
		"copy",
		"--from", m.cacheURL,
		"--out-link", m.gcRootPath,
		outPath,
	}
	if err := m.run(ctx, "nix", args, stdout, stderr); err != nil {
		return fmt.Errorf("manifest: copying %s: %s", outPath, err)
	}
	return m.verify(outPath)
}

// Deploy verifies the output again because a deployment can be resubmitted
// without a build.
func (m *Manifest) Deploy(ctx context.Context, outPath, operation string, profilePaths []string, stdout, stderr io.WriteCloser) (bool, string, error) {
	if err := m.verify(outPath); err != nil {
		return false, "", err
	}
	return deployLinux(ctx, outPath, operation, profilePaths, stdout, stderr)
}

// verify checks the switch script and the GC root of a copied output before the
// existing NixOS deployer runs.
func (m *Manifest) verify(outPath string) error {
	switcher := filepath.Join(outPath, "bin", "switch-to-configuration")
	info, err := os.Stat(switcher)
	if err != nil {
		return fmt.Errorf("manifest: the output %s has no bin/switch-to-configuration: %s", outPath, err)
	}
	if !info.Mode().IsRegular() || info.Mode()&0111 == 0 {
		return fmt.Errorf("manifest: %s is not an executable file", switcher)
	}
	rooted, err := filepath.EvalSymlinks(m.gcRootPath)
	if err != nil {
		return fmt.Errorf("manifest: the GC root %s is not registered: %s", m.gcRootPath, err)
	}
	if rooted != outPath {
		return fmt.Errorf("manifest: the GC root %s points at %s instead of %s", m.gcRootPath, rooted, outPath)
	}
	return nil
}
