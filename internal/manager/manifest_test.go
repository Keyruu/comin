package manager

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/internal/builder"
	"github.com/nlewo/comin/internal/deployer"
	"github.com/nlewo/comin/internal/fetcher"
	"github.com/nlewo/comin/internal/prometheus"
	"github.com/nlewo/comin/internal/scheduler"
	"github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/internal/types"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	manifestOutA = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-nixos-system-shard-a"
	manifestOutB = "/nix/store/0123456789abcdfghijklmnpqrsvwxy0-nixos-system-shard-b"
	// manifestOutC is a system that is not part of any deployment, as after a
	// rollback to a previous generation.
	manifestOutC = "/nix/store/0123456789abcdfghijklmnpqrsvwxy1-nixos-system-shard-c"
	manifestRev  = "0123456789abcdef0123456789abcdef01234567"
)

// manifestExecutorMock mimics the manifest executor: Eval returns the output
// the source selects, Build copies it, with hooks to observe and delay copies.
type manifestExecutorMock struct {
	evals  chan string
	builds chan string
	build  func(outPath string) error
	reboot func(outPath, operation string) bool
}

func newManifestExecutorMock() *manifestExecutorMock {
	return &manifestExecutorMock{
		evals:  make(chan string, 10),
		builds: make(chan string, 10),
		build:  func(string) error { return nil },
		reboot: func(string, string) bool { return false },
	}
}

func (n *manifestExecutorMock) ReadMachineId() (string, error) { return "", nil }
func (n *manifestExecutorMock) NeedToReboot(outPath, operation string) bool {
	return n.reboot(outPath, operation)
}
func (n *manifestExecutorMock) IsStorePathExist(string) bool { return false }
func (n *manifestExecutorMock) Deploy(context.Context, string, string, []string, io.WriteCloser, io.WriteCloser) (bool, string, error) {
	return false, "", nil
}

func (n *manifestExecutorMock) Eval(_ context.Context, source *protobuf.Source, _, _ io.WriteCloser) (string, string, string, error) {
	manifest := source.GetManifest()
	if manifest == nil {
		return "", "", "", fmt.Errorf("manifest source expected")
	}
	n.evals <- manifest.StorePath
	return "", manifest.StorePath, "", nil
}

func (n *manifestExecutorMock) Build(_ context.Context, _, outPath string, _, _ io.WriteCloser) error {
	n.builds <- outPath
	return n.build(outPath)
}

// mockedHost is the host state the tests describe. The daemon reads it from its
// own goroutine while the fake deployer updates it, hence the lock.
type mockedHost struct {
	mu      sync.Mutex
	current string
	profile string
}

func (h *mockedHost) Current() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.current
}

func (h *mockedHost) Profile() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.profile
}

func (h *mockedHost) SetProfile(storePath string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.profile = storePath
}

func (h *mockedHost) SetCurrent(storePath string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.current = storePath
}

type manifestHarnessOptions struct {
	manifest      types.Manifest
	executor      *manifestExecutorMock
	previous      *protobuf.Deployment
	host          *mockedHost
	confirmMode   Mode
	buildAttempts int
	// currentStorepath is the system the deployer compares switch inhibitors
	// with. Empty means the real host.
	currentStorepath string
	// deployErr makes a deployment fail for the given output.
	deployErr func(outPath, operation string) error
	// afterDeploy updates the mocked host after a successful deployment. It
	// defaults to what switch-to-configuration does: test sets the running
	// system, switch and boot also set the system profile.
	afterDeploy func(host *mockedHost, outPath, operation string)
}

type manifestHarness struct {
	manager     *Manager
	broker      *broker.Broker
	executor    *manifestExecutorMock
	evals       chan string
	builds      chan string
	activations chan string
	// finished carries deployments from the event stream. Reading them there is
	// ordered after the deployer finished writing them.
	finished chan *protobuf.Deployment
}

// newManifestHarness wires the daemon as manifest mode does, with the existing
// confirmers and deployer and no Git repository.
func newManifestHarness(t *testing.T, opts manifestHarnessOptions) *manifestHarness {
	t.Helper()
	executor := opts.executor
	if executor == nil {
		executor = newManifestExecutorMock()
	}
	tmp := t.TempDir()
	bk := broker.New()
	bk.Start()
	t.Cleanup(bk.Stop)

	s, err := store.New(bk, tmp+"/state.json", tmp+"/gcroots", 1, 1, 1)
	require.NoError(t, err)
	require.NoError(t, s.Load())

	h := &manifestHarness{
		broker:      bk,
		executor:    executor,
		evals:       executor.evals,
		builds:      executor.builds,
		activations: make(chan string, 10),
		finished:    make(chan *protobuf.Deployment, 10),
	}
	host := opts.host
	if host == nil {
		host = &mockedHost{}
	}
	afterDeploy := opts.afterDeploy
	if afterDeploy == nil {
		afterDeploy = func(host *mockedHost, outPath, operation string) {
			host.SetCurrent(outPath)
			if operation == types.OperationSwitch || operation == types.OperationBoot {
				host.SetProfile(outPath)
			}
		}
	}
	deployFunc := func(_ context.Context, outPath, operation string, _ []string, _, _ io.WriteCloser) (bool, string, error) {
		h.activations <- outPath + " " + operation
		if opts.deployErr != nil {
			if err := opts.deployErr(outPath, operation); err != nil {
				return false, "", err
			}
		}
		afterDeploy(host, outPath, operation)
		return false, "/nix/var/nix/profiles/system-profiles/comin-1-link", nil
	}
	b := builder.New(s, executor, bk, "", "", "", "shard", false, time.Minute, time.Minute, opts.buildAttempts, time.Hour, "")
	d := deployer.New(s, deployFunc, opts.previous, "", bk)
	if opts.currentStorepath != "" {
		d.CurrentStorepaths = func() (string, string) {
			return opts.currentStorepath, opts.currentStorepath
		}
	}
	bc := NewConfirmer(bk, opts.confirmMode, 0, "build")
	bc.ForgetCancelledSubmission()
	bc.Start()
	dc := NewConfirmer(bk, opts.confirmMode, 0, "deploy")
	dc.ForgetCancelledSubmission()
	dc.Start()
	finishedEvents := bk.SubscribeWithFilter("manifest-test", func(e *protobuf.Event) bool {
		return e.GetDeploymentFinishedType() != nil
	})
	go func() {
		for e := range finishedEvents {
			h.finished <- e.GetDeploymentFinishedType().GetDeployment()
		}
	}()
	// The fetcher is never started: the tests publish fetch events directly.
	f := fetcher.NewManifestFetcher(opts.manifest, "shard", bk)
	manifest := opts.manifest
	h.manager = New(s, prometheus.New(), scheduler.New(), f, b, d, "", "shard", executor, bc, dc, bk, ConfigurationOperations{}, &manifest)
	// Tests describe the host instead of reading it.
	h.manager.currentSystem = host.Current
	h.manager.systemProfile = host.Profile
	go h.manager.Run(t.Context())
	t.Cleanup(func() {
		// The daemon goroutines end with the test context but may still commit
		// the store: wait for them to be idle so the temp dir is not removed
		// under a write.
		assert.Eventually(t, func() bool {
			state := h.manager.Builder.State()
			return !state.IsBuilding.GetValue() && !state.IsEvaluating.GetValue() && !h.manager.deployer.IsDeploying()
		}, 5*time.Second, 10*time.Millisecond)
		time.Sleep(20 * time.Millisecond)
	})
	return h
}

func (h *manifestHarness) publish(outPath string) {
	h.broker.Publish(&protobuf.Event{
		Type: &protobuf.Event_Fetched_{Fetched: &protobuf.Event_Fetched{
			Type: &protobuf.Event_Fetched_ManifestStatus{ManifestStatus: &protobuf.ManifestStatus{
				Url: "https://manifest.example/releases/shard.json",
				Manifest: &protobuf.Manifest{
					Hostname:  "shard",
					Rev:       manifestRev,
					StorePath: outPath,
					UpdatedAt: timestamppb.Now(),
				},
				FetchedAt: timestamppb.Now(),
			}},
			Verified: true,
		}},
		CreatedAt: timestamppb.Now(),
	})
}

func (h *manifestHarness) expectActivation(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-h.activations:
		assert.Equal(t, want, got)
	case <-time.After(15 * time.Second):
		h.dump(t)
		t.Fatalf("no activation, expected %s", want)
	}
}

func (h *manifestHarness) expectEvaluation(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-h.evals:
		assert.Equal(t, want, got)
	case <-time.After(15 * time.Second):
		h.dump(t)
		t.Fatalf("no evaluation of %s", want)
	}
}

func (h *manifestHarness) expectBuild(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-h.builds:
		assert.Equal(t, want, got)
	case <-time.After(15 * time.Second):
		h.dump(t)
		t.Fatalf("no build of %s", want)
	}
}

func (h *manifestHarness) expectNoActivation(t *testing.T) {
	t.Helper()
	select {
	case got := <-h.activations:
		t.Fatalf("unexpected activation %s", got)
	case <-time.After(300 * time.Millisecond):
	}
}

// expectNoEvaluation proves the daemon did not start another generation for a
// short while: a retry must wait for the next poll, not loop.
func (h *manifestHarness) expectNoEvaluation(t *testing.T) {
	t.Helper()
	select {
	case got := <-h.evals:
		t.Fatalf("unexpected evaluation of %s", got)
	case <-time.After(300 * time.Millisecond):
	}
}

func (h *manifestHarness) expectNoBuild(t *testing.T) {
	t.Helper()
	select {
	case got := <-h.builds:
		t.Fatalf("unexpected build of %s", got)
	case <-time.After(300 * time.Millisecond):
	}
}

func (h *manifestHarness) waitDeploymentStatus(t *testing.T, want string) {
	t.Helper()
	select {
	case deployment := <-h.finished:
		assert.Equal(t, want, deployment.Status)
	case <-time.After(15 * time.Second):
		h.dump(t)
		t.Fatalf("no finished deployment, expected %s", want)
	}
}

func (h *manifestHarness) waitDeploymentDone(t *testing.T) {
	t.Helper()
	h.waitDeploymentStatus(t, store.StatusToString(store.Done))
}

// waitSubmittedGeneration returns the generation waiting for a confirmation,
// ignoring the given stale uuid.
func waitSubmittedGeneration(t *testing.T, c *Confirmer, stale string) string {
	t.Helper()
	var uuid string
	require.Eventually(t, func() bool {
		uuid = c.status().Submitted
		return uuid != "" && uuid != stale
	}, 15*time.Second, 10*time.Millisecond)
	return uuid
}

// dump reports the daemon state when a wait fails. It is bounded because it
// may need a manager lock that a stuck goroutine is holding.
func (h *manifestHarness) dump(t *testing.T) {
	t.Helper()
	state := make(chan string, 1)
	go func() {
		var b strings.Builder
		for _, g := range h.manager.storage.GetState().Generations {
			fmt.Fprintf(&b, "generation %s out=%s eval=%s build=%s err=%q buildErr=%q\n",
				g.Uuid, g.OutPath, g.EvalStatus, g.BuildStatus, g.EvalErr, g.BuildErr)
		}
		fmt.Fprintf(&b, "builder-evaluating=%v building=%v\n", h.manager.Builder.IsEvaluating(), h.manager.deployer.IsDeploying())
		state <- b.String()
	}()
	select {
	case s := <-state:
		t.Log(s)
	case <-time.After(3 * time.Second):
		t.Log("state dump timed out: a daemon lock is held")
	}
}

func TestManifestDeploysPublishedOutput(t *testing.T) {
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectActivation(t, manifestOutA+" test")
	h.waitDeploymentDone(t)
	h.expectEvaluation(t, manifestOutA)
	h.expectBuild(t, manifestOutA)
}

func TestManifestUnchangedOutputIsNotEnqueuedTwice(t *testing.T) {
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		confirmMode: Without,
		host:        &mockedHost{current: manifestOutA},
	})

	h.publish(manifestOutA)
	h.publish(manifestOutA)
	// The running system is the published output: nothing is evaluated.
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)
}

func TestManifestBusyPollReconcilesNewerOutput(t *testing.T) {
	executor := newManifestExecutorMock()
	gate := make(chan struct{})
	executor.build = func(outPath string) error {
		if outPath == manifestOutA {
			<-gate
		}
		return nil
	}
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		executor:    executor,
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectBuild(t, manifestOutA)
	// A newer output is published while the copy of A is running: it must not
	// preempt the in-flight generation.
	h.publish(manifestOutB)
	h.expectNoBuild(t)

	close(gate)
	h.expectActivation(t, manifestOutA+" test")
	h.expectActivation(t, manifestOutB+" test")
	h.waitDeploymentDone(t)
}

func TestManifestCopyErrorDoesNotActivateAndNewerOutputWorks(t *testing.T) {
	executor := newManifestExecutorMock()
	executor.build = func(outPath string) error {
		if outPath == manifestOutA {
			return fmt.Errorf("path not in cache")
		}
		return nil
	}
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		executor:    executor,
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectBuild(t, manifestOutA)
	h.expectNoActivation(t)

	// The publisher keeps only two releases: the obsolete output is not retried
	// and the new desired output is deployed.
	h.publish(manifestOutB)
	h.expectBuild(t, manifestOutB)
	h.expectActivation(t, manifestOutB+" test")
	h.waitDeploymentDone(t)
}

func TestManifestCanceledCopyIsRetriedOnNextPoll(t *testing.T) {
	executor := newManifestExecutorMock()
	var attempts atomic.Int32
	executor.build = func(string) error {
		if attempts.Add(1) == 1 {
			// The copy timed out: the builder does not retry a canceled build.
			return context.Canceled
		}
		return nil
	}
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		executor:    executor,
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectBuild(t, manifestOutA)
	h.expectNoBuild(t)
	h.expectNoActivation(t)

	// The next poll of the same output tries the copy again instead of staying
	// serialized on the canceled generation.
	h.publish(manifestOutA)
	h.expectBuild(t, manifestOutA)
	h.expectActivation(t, manifestOutA+" test")
	h.waitDeploymentDone(t)
}

func TestManifestExhaustedCopyRetriesOnNextPoll(t *testing.T) {
	executor := newManifestExecutorMock()
	var attempts atomic.Int32
	executor.build = func(string) error {
		if attempts.Add(1) == 1 {
			return fmt.Errorf("path not in cache")
		}
		return nil
	}
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:      types.Manifest{Operation: types.OperationTest},
		executor:      executor,
		confirmMode:   Without,
		buildAttempts: 1,
	})

	h.publish(manifestOutA)
	h.expectBuild(t, manifestOutA)
	// The retry limit is reached: the builder retries nothing, and the daemon
	// must not loop on its own.
	h.expectNoBuild(t)
	h.expectNoActivation(t)

	// A later poll may retry the same output.
	h.publish(manifestOutA)
	h.expectBuild(t, manifestOutA)
	h.expectActivation(t, manifestOutA+" test")
	h.waitDeploymentDone(t)
}

func TestManifestFailedActivationIsRetriedOnNextPoll(t *testing.T) {
	var attempts atomic.Int32
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		confirmMode: Without,
		deployErr: func(string, string) error {
			if attempts.Add(1) == 1 {
				return fmt.Errorf("switch-to-configuration failed")
			}
			return nil
		},
	})

	h.publish(manifestOutA)
	h.expectActivation(t, manifestOutA+" test")
	h.waitDeploymentStatus(t, store.StatusToString(store.Failed))
	h.expectEvaluation(t, manifestOutA)
	h.expectBuild(t, manifestOutA)
	// A failed activation is not retried immediately.
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)

	// A later poll retries the same output: the deployer's same-output skip must
	// not strand it.
	h.publish(manifestOutA)
	h.expectActivation(t, manifestOutA+" test")
	h.waitDeploymentDone(t)
}

func TestManifestFailedSwitchRetriesWithMatchingHostPaths(t *testing.T) {
	// NixOS can update both links before reporting failed systemd units.
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationSwitch},
		previous:    manifestDeployment(types.OperationSwitch, store.Failed, manifestOutA),
		host:        &mockedHost{current: manifestOutA, profile: manifestOutA},
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectActivation(t, manifestOutA+" switch")
	h.waitDeploymentDone(t)
	h.expectEvaluation(t, manifestOutA)
	h.publish(manifestOutA)
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)
}

func TestManifestRestartUsesHostState(t *testing.T) {
	// The output is the running system while the store has no deployment for
	// it, as after a restart with a lost or older state file.
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		host:        &mockedHost{current: manifestOutA},
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)
}

func TestManifestStaleDoneDoesNotMaskRollback(t *testing.T) {
	// The saved result says the output is deployed, but the host runs another
	// system: the published output must be deployed again.
	previous := manifestDeployment(types.OperationTest, store.Done, manifestOutA)
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		previous:    previous,
		host:        &mockedHost{current: manifestOutC},
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectActivation(t, manifestOutA+" test")
	h.waitDeploymentDone(t)
}

func TestManifestSwitchProfileAloneIsNotActivation(t *testing.T) {
	// The Linux deployer writes the system profile before it runs
	// switch-to-configuration: a profile pointing at the output after a failed
	// or rolled back switch must not be taken as a successful activation.
	previous := manifestDeployment(types.OperationSwitch, store.Done, manifestOutA)
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationSwitch},
		previous:    previous,
		host:        &mockedHost{current: manifestOutC, profile: manifestOutA},
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectActivation(t, manifestOutA+" switch")
	h.waitDeploymentDone(t)
}

func TestManifestBootStagingIsPendingRebootNotRepeated(t *testing.T) {
	// switch-inhibitors downgraded the switch to boot: the output is the next
	// boot default, pending reboot, neither active nor repeated now.
	previous := manifestDeployment(types.OperationBoot, store.Done, manifestOutA)
	executor := newManifestExecutorMock()
	executor.reboot = func(_, operation string) bool { return operation == types.OperationBoot }
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationSwitch},
		executor:    executor,
		previous:    previous,
		host:        &mockedHost{current: manifestOutC, profile: manifestOutA},
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)
	assert.True(t, h.manager.GetState().NeedToReboot.GetValue(), "a boot staged switch is a pending reboot")
}

func TestManifestSwitchPromotesTestedOutputOnce(t *testing.T) {
	previous := manifestDeployment(types.OperationTest, store.Done, manifestOutA)
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationSwitch},
		previous:    previous,
		host:        &mockedHost{current: manifestOutA},
		confirmMode: Without,
	})

	h.publish(manifestOutA)
	h.expectActivation(t, manifestOutA+" switch")
	h.waitDeploymentDone(t)
	h.expectEvaluation(t, manifestOutA)
	h.expectBuild(t, manifestOutA)
	// The switch is now effective: the same output is not promoted again.
	h.publish(manifestOutA)
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)
}

func TestManifestOperatorResubmitIsRefused(t *testing.T) {
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		confirmMode: Without,
	})

	// A manual activation would race the copy that repoints the shared GC root
	// and bypass the manifest serialization: it fails explicitly instead.
	err := h.manager.DeploymentLatestSubmit("switch")
	require.ErrorContains(t, err, "not supported in manifest mode")
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)
}

func TestManifestCancellationReleasesNewerOutput(t *testing.T) {
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		confirmMode: Manual,
	})

	// Build A and leave its deployment confirmation pending.
	h.publish(manifestOutA)
	h.expectEvaluation(t, manifestOutA)
	generationA := waitSubmittedGeneration(t, h.manager.BuildConfirmer, "")
	h.manager.BuildConfirmer.Confirm(generationA)
	h.expectBuild(t, manifestOutA)
	require.Equal(t, generationA, waitSubmittedGeneration(t, h.manager.DeployConfirmer, ""))

	// A newer published output waits for the in-flight generation.
	h.publish(manifestOutB)
	h.expectNoEvaluation(t)

	// Cancelling A must release the slot so B proceeds, and must not undo the
	// cancellation by deploying A.
	h.manager.DeployConfirmer.Cancel()
	h.expectEvaluation(t, manifestOutB)
	h.expectNoActivation(t)

	generationB := waitSubmittedGeneration(t, h.manager.BuildConfirmer, generationA)
	h.manager.BuildConfirmer.Confirm(generationB)
	h.expectBuild(t, manifestOutB)
	h.manager.DeployConfirmer.Confirm(waitSubmittedGeneration(t, h.manager.DeployConfirmer, generationA))
	h.expectActivation(t, manifestOutB+" test")
	h.waitDeploymentDone(t)
}

func TestManifestCancellationDoesNotRetryCancelledOutputImmediately(t *testing.T) {
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		confirmMode: Manual,
	})

	h.publish(manifestOutA)
	h.expectEvaluation(t, manifestOutA)
	generationA := waitSubmittedGeneration(t, h.manager.BuildConfirmer, "")
	h.manager.BuildConfirmer.Confirm(generationA)
	h.expectBuild(t, manifestOutA)
	waitSubmittedGeneration(t, h.manager.DeployConfirmer, "")

	h.manager.DeployConfirmer.Cancel()
	// The operator cancelled this output: the daemon does not immediately
	// recreate and resubmit it.
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)

	// A later poll of the same output starts a new generation.
	h.publish(manifestOutA)
	h.expectEvaluation(t, manifestOutA)
}

// inhibitedHost returns a current system whose switch inhibitors differ from
// the given output, which turns a test operation into a null one.
func inhibitedHost(t *testing.T, outPath string) (currentStorepath string) {
	t.Helper()
	currentStorepath = t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(currentStorepath, "switch-inhibitors"), []byte(`{"dbus": "2"}`), 0644))
	require.NoError(t, os.MkdirAll(outPath, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(outPath, "switch-inhibitors"), []byte(`{"dbus": "1"}`), 0644))
	return currentStorepath
}

func TestManifestInhibitedTestIsNotRetriedImmediately(t *testing.T) {
	// switch-inhibitors turn the test operation into a null one: the deployer
	// records a done deployment without running any activation.
	outPath := filepath.Join(t.TempDir(), "system")
	current := inhibitedHost(t, outPath)

	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:         types.Manifest{Operation: types.OperationTest},
		confirmMode:      Without,
		currentStorepath: current,
	})

	h.publish(outPath)
	h.expectEvaluation(t, outPath)
	h.expectBuild(t, outPath)
	h.waitDeploymentStatus(t, store.StatusToString(store.Done))
	// The output was not activated: a later poll tries again, the daemon does
	// not loop by itself.
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)

	h.publish(outPath)
	h.expectEvaluation(t, outPath)
	h.expectBuild(t, outPath)
	h.waitDeploymentStatus(t, store.StatusToString(store.Done))
	h.expectNoEvaluation(t)
	h.expectNoActivation(t)
}

func TestManifestInhibitedDeploymentContinuesWithNewerOutput(t *testing.T) {
	// A is published, then B while A is copied. A is inhibited (null operation)
	// and never activates; the daemon must still move on to B.
	outA := filepath.Join(t.TempDir(), "system-a")
	current := inhibitedHost(t, outA)
	outB := filepath.Join(t.TempDir(), "system-b")
	require.NoError(t, os.MkdirAll(outB, 0755))

	executor := newManifestExecutorMock()
	gate := make(chan struct{})
	executor.build = func(outPath string) error {
		if outPath == outA {
			<-gate
		}
		return nil
	}
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:         types.Manifest{Operation: types.OperationTest},
		executor:         executor,
		confirmMode:      Without,
		currentStorepath: current,
	})

	h.publish(outA)
	h.expectEvaluation(t, outA)
	h.expectBuild(t, outA)
	h.publish(outB)
	h.expectNoBuild(t)

	close(gate)
	h.waitDeploymentStatus(t, store.StatusToString(store.Done))
	h.expectEvaluation(t, outB)
	h.expectBuild(t, outB)
	h.expectActivation(t, outB+" test")
	h.waitDeploymentDone(t)
	h.expectNoActivation(t)
}

func TestManifestLateDeployConfirmationOfCancelledGenerationIsIgnored(t *testing.T) {
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		confirmMode: Manual,
	})

	// Build A and leave its deployment confirmation pending.
	h.publish(manifestOutA)
	h.expectEvaluation(t, manifestOutA)
	generationA := waitSubmittedGeneration(t, h.manager.BuildConfirmer, "")
	h.manager.BuildConfirmer.Confirm(generationA)
	h.expectBuild(t, manifestOutA)
	require.Equal(t, generationA, waitSubmittedGeneration(t, h.manager.DeployConfirmer, ""))

	// A newer output waits for the in-flight generation, then the operator
	// cancels A and B proceeds.
	h.publish(manifestOutB)
	h.expectNoEvaluation(t)
	h.manager.DeployConfirmer.Cancel()
	h.expectEvaluation(t, manifestOutB)

	// A late confirmation of the cancelled generation must neither deploy A nor
	// disturb the newer generation.
	h.manager.DeployConfirmer.Confirm(generationA)
	h.expectNoActivation(t)

	// The newer output still works.
	generationB := waitSubmittedGeneration(t, h.manager.BuildConfirmer, generationA)
	h.manager.BuildConfirmer.Confirm(generationB)
	h.expectBuild(t, manifestOutB)
	h.manager.DeployConfirmer.Confirm(waitSubmittedGeneration(t, h.manager.DeployConfirmer, generationA))
	h.expectActivation(t, manifestOutB+" test")
	h.waitDeploymentDone(t)
}

func TestManifestLateBuildConfirmationOfCancelledGenerationIsIgnored(t *testing.T) {
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		confirmMode: Manual,
	})

	h.publish(manifestOutA)
	h.expectEvaluation(t, manifestOutA)
	generationA := waitSubmittedGeneration(t, h.manager.BuildConfirmer, "")
	h.manager.BuildConfirmer.Cancel()

	// A late confirmation of the cancelled generation must not build it.
	h.manager.BuildConfirmer.Confirm(generationA)
	h.expectNoBuild(t)

	// The next poll starts a new generation, which works.
	h.publish(manifestOutA)
	h.expectEvaluation(t, manifestOutA)
	generationB := waitSubmittedGeneration(t, h.manager.BuildConfirmer, generationA)
	h.manager.BuildConfirmer.Confirm(generationB)
	h.expectBuild(t, manifestOutA)
	h.manager.DeployConfirmer.Confirm(waitSubmittedGeneration(t, h.manager.DeployConfirmer, generationA))
	h.expectActivation(t, manifestOutA+" test")
	h.waitDeploymentDone(t)
}

func TestManifestFetchErrorKeepsLastValidOutput(t *testing.T) {
	h := newManifestHarness(t, manifestHarnessOptions{
		manifest:    types.Manifest{Operation: types.OperationTest},
		confirmMode: Without,
	})

	h.broker.Publish(&protobuf.Event{
		Type: &protobuf.Event_Fetched_{Fetched: &protobuf.Event_Fetched{
			Type: &protobuf.Event_Fetched_ManifestStatus{ManifestStatus: &protobuf.ManifestStatus{
				Url:      "https://manifest.example/releases/shard.json",
				ErrorMsg: "manifest: unexpected HTTP status 503",
			}},
			Verified: true,
		}},
		CreatedAt: timestamppb.Now(),
	})
	h.expectNoActivation(t)
}

// manifestDeployment builds a saved deployment for a manifest output.
func manifestDeployment(operation string, status store.Status, outPath string) *protobuf.Deployment {
	return &protobuf.Deployment{
		Uuid:      "previous",
		Operation: operation,
		Status:    store.StatusToString(status),
		Generation: &protobuf.Generation{
			Uuid:    "previous-generation",
			OutPath: outPath,
			Source: &protobuf.Source{Source: &protobuf.Source_Manifest{Manifest: &protobuf.Manifest{
				StorePath: outPath,
				Rev:       manifestRev,
			}}},
		},
	}
}
