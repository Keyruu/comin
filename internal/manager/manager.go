// The manager is in charge of managing relationship between
// components. Basically, it receives new commits from the fetcher,
// call the builder to evaluate and build them. Finally, it submits
// these builds to the deployer.

package manager

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/internal/builder"
	"github.com/nlewo/comin/internal/deployer"
	"github.com/nlewo/comin/internal/executor"
	"github.com/nlewo/comin/internal/fetcher"
	"github.com/nlewo/comin/internal/profile"
	"github.com/nlewo/comin/internal/prometheus"
	"github.com/nlewo/comin/internal/scheduler"
	"github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/internal/types"
	"github.com/nlewo/comin/internal/utils"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type Manager struct {
	// The machine id of the current host. It is used to ensure
	// the optionnal machine-id found at evaluation time
	// corresponds to the machine-id of this host.
	machineId string

	// The hostname of the current host.
	Hostname string

	stateRequestCh chan struct{}
	stateResultCh  chan *protobuf.State

	needToReboot bool

	prometheus      prometheus.Prometheus
	storage         *store.Store
	scheduler       scheduler.Scheduler
	Fetcher         fetcher.Fetcher
	Builder         *builder.Builder
	deployer        *deployer.Deployer
	executor        executor.Executor
	BuildConfirmer  *Confirmer
	DeployConfirmer *Confirmer

	configurationOperations ConfigurationOperations

	// manifest is nil in Git mode. It selects the only mode where the output
	// comes from a published document instead of a Git commit.
	manifest *types.Manifest
	// manifestDesired is the last valid published output. Work is serialized
	// until activation, so a newer poll only replaces this value.
	manifestDesired *protobuf.Manifest
	// manifestActiveUUID is the manifest generation in flight from evaluation
	// until its deployment is done.
	manifestActiveUUID string
	// deploymentDoneCh hands finished deployments to the event loop, so the
	// manifest state above is only touched by that goroutine.
	deploymentDoneCh chan *protobuf.Deployment
	// currentSystem and systemProfile report the actual host state. They are
	// fields so tests can describe a host without NixOS.
	currentSystem func() string
	systemProfile func() string

	isSuspended bool

	// Store the last fetched repository state to detect updates
	lastFetchedCommitId        string
	lastFetchedBranchIsTesting *wrapperspb.BoolValue

	broker       *broker.Broker
	brokerEvents chan *protobuf.Event
}

func filterEvents(event *protobuf.Event) bool {
	switch event.Type.(type) {
	case *protobuf.Event_Fetched_, *protobuf.Event_ConfirmationCancelledType:
		return true
	}
	return false
}

func New(s *store.Store,
	p prometheus.Prometheus,
	sched scheduler.Scheduler,
	fetcher fetcher.Fetcher,
	builder *builder.Builder,
	deployer *deployer.Deployer,
	machineId string,
	hostname string,
	executor executor.Executor,
	buildConfirmer *Confirmer,
	deployConfirmer *Confirmer,
	broker *broker.Broker,
	configurationOperations ConfigurationOperations,
	manifest *types.Manifest,
) *Manager {

	m := &Manager{
		machineId: machineId,
		Hostname:  hostname,

		stateRequestCh:          make(chan struct{}),
		stateResultCh:           make(chan *protobuf.State),
		prometheus:              p,
		storage:                 s,
		scheduler:               sched,
		Fetcher:                 fetcher,
		Builder:                 builder,
		deployer:                deployer,
		executor:                executor,
		BuildConfirmer:          buildConfirmer,
		DeployConfirmer:         deployConfirmer,
		broker:                  broker,
		configurationOperations: configurationOperations,
		manifest:                manifest,
		deploymentDoneCh:        make(chan *protobuf.Deployment),
		currentSystem:           utils.CurrentSystem,
		systemProfile:           profile.SystemProfile,
		brokerEvents:            broker.SubscribeWithFilter("manager", filterEvents),
	}
	return m
}

func (m *Manager) GetState() *protobuf.State {
	m.stateRequestCh <- struct{}{}
	return <-m.stateResultCh
}

func (m *Manager) toState() *protobuf.State {
	return &protobuf.State{
		NeedToReboot:    wrapperspb.Bool(m.needToReboot),
		IsSuspended:     wrapperspb.Bool(m.isSuspended),
		Builder:         m.Builder.State(),
		Deployer:        m.deployer.State(),
		Fetcher:         m.Fetcher.GetState(),
		Store:           m.storage.GetState(),
		BuildConfirmer:  m.BuildConfirmer.status(),
		DeployConfirmer: m.DeployConfirmer.status(),
	}
}

func (m *Manager) DeploymentLatestSubmit(operation string) error {
	if m.manifest != nil {
		// A manual activation would race the copy that repoints the shared GC
		// root and bypass the serialization of the manifest loop. A manifest
		// release is retried by the next poll: 'comin fetch' triggers one.
		return fmt.Errorf("manager: resubmitting a deployment is not supported in manifest mode, the published manifest is reconciled by a fetch")
	}
	latest := m.storage.GetDeploymentLastest()
	if latest == nil {
		return fmt.Errorf("manager: no previous deployment")
	}
	if operation == "" {
		operation = latest.OperationSubmitted
	}
	reason := fmt.Sprintf("The latest deployment %s has been resubmitted with operation %s", latest.Uuid, operation)
	m.deployer.Submit(latest.Generation, operation, true, reason)
	return nil
}

func (m *Manager) Suspend() error {
	if m.isSuspended {
		return fmt.Errorf("the manager is already suspended")
	}
	if err := m.Builder.Suspend(); err != nil {
		return err
	}
	m.deployer.Suspend("manager has been manually suspended")
	m.isSuspended = true
	m.broker.Publish(&protobuf.Event{Type: &protobuf.Event_Suspend_{Suspend: &protobuf.Event_Suspend{}}, CreatedAt: timestamppb.New(time.Now().UTC())})
	return nil
}

func (m *Manager) Resume(ctx context.Context) error {
	if !m.isSuspended {
		return fmt.Errorf("the manager is not suspended")
	}
	if err := m.Builder.Resume(ctx); err != nil {
		return err
	}
	m.deployer.Resume()
	m.isSuspended = false
	m.broker.Publish(&protobuf.Event{Type: &protobuf.Event_Resume_{Resume: &protobuf.Event_Resume{}}, CreatedAt: timestamppb.New(time.Now().UTC())})
	return nil
}

// FetchAndBuild fetches new commits. If a new commit is available, it
// evaluates and builds the derivation. Once built, it pushes the
// generation on a channel which is consumed by the deployer.
func (m *Manager) FetchAndBuild(ctx context.Context) {
	go func() {
		for {
			select {
			case e := <-m.brokerEvents:
				if cancelled := e.GetConfirmationCancelledType(); cancelled != nil {
					m.onManifestConfirmationCancelled(ctx, cancelled.GetUuid())
					continue
				}
				if fetched := e.GetFetched(); fetched != nil {
					if fetched.GetManifestStatus() != nil {
						m.onManifestFetched(ctx, fetched)
						continue
					}
					rs := fetched.GetGitRepositoryStatus()
					if rs == nil {
						continue
					}
					// Check if the repository has been updated by comparing with last fetched state
					updated := m.lastFetchedCommitId != rs.SelectedCommitId ||
						(m.lastFetchedBranchIsTesting != nil && rs.SelectedBranchIsTesting != nil &&
							m.lastFetchedBranchIsTesting.GetValue() != rs.SelectedBranchIsTesting.GetValue())
					if !updated {
						continue
					}
					// Update the stored state for next comparison
					m.lastFetchedCommitId = rs.SelectedCommitId
					m.lastFetchedBranchIsTesting = rs.SelectedBranchIsTesting
					if fetched.Verified {
						logrus.Infof("manager: a generation is evaluating for commit %s", rs.SelectedCommitId)
						generation := m.storage.NewGeneration(m.Builder.GetHostname(), m.Builder.GetRepositoryDir(), m.Builder.GetSystemAttr(), rs, m.Builder.GetBuildAttemptsLimit())
						err := m.Builder.Eval(ctx, &generation)
						if err != nil {
							logrus.Error(err)
						}
					} else {
						logrus.Infof("manager: the commit %s is not evaluated because it is not signed", rs.SelectedCommitId)
					}
				}
			case generationUUID := <-m.Builder.EvaluationDone:
				generation, err := m.storage.GenerationGet(generationUUID)
				if err != nil {
					logrus.Error(err)
					continue
				}
				if generation.EvalErr != "" {
					// A manifest evaluation has no subprocess that could fail slowly:
					// do not stay serialized on it.
					m.clearManifestGeneration(generationUUID)
					m.reconcileManifest(ctx)
					continue
				}
				if generation.MachineId != "" && m.machineId != generation.MachineId {
					logrus.Infof("manager: the comin.machineId %s is not the host machine-id %s", generation.MachineId, m.machineId)
				} else {
					logrus.Infof("manager: the build of the generation %s is submitted", generation.Uuid)
					m.BuildConfirmer.Submit(generationUUID)
				}
			case generationUUID := <-m.BuildConfirmer.confirmed:
				if m.manifest != nil && generationUUID != m.manifestActiveUUID {
					// A cancelled or superseded generation must not be built, even
					// when its confirmation arrives late.
					logrus.Infof("manager: the build confirmation of the generation %s is ignored: it is not the in-flight generation", generationUUID)
					continue
				}
				m.Builder.SubmitBuild(ctx, generationUUID)

			case generationUUID := <-m.Builder.BuildDone:
				generation, err := m.storage.GenerationGet(generationUUID)
				if err != nil {
					logrus.Error(err)
					continue
				}
				if generation.BuildErr == "" {
					operation := m.getOperation(&generation)
					if git := generation.Source.GetGit(); git != nil {
						logrus.Infof("manager: a generation is available for deployment with commit %s", git.SelectedCommitId)
						if !m.deployer.IsAlreadyDeployed(&generation, operation) {
							m.DeployConfirmer.Submit(generationUUID)
						}
					} else {
						logrus.Infof("manager: a generation is available for deployment with the manifest output %s", generation.OutPath)
						if !m.manifestDeployed(generation.OutPath, operation) {
							m.DeployConfirmer.Submit(generationUUID)
							continue
						}
						m.clearManifestGeneration(generationUUID)
						m.reconcileManifest(ctx)
					}
				} else {
					logrus.Debugf("manager: the generation %s is not being deployed because it has the error: %s", generationUUID, generation.BuildErr)
					m.onManifestBuildFailure(ctx, &generation, generationUUID)
				}
			case dpl := <-m.deploymentDoneCh:
				m.onManifestDeploymentDone(ctx, dpl)
			case generationUUID := <-m.DeployConfirmer.confirmed:
				generation, err := m.storage.GenerationGet(generationUUID)
				if err != nil {
					logrus.Error(err)
					continue
				}
				operation := m.getOperation(&generation)
				if m.manifest != nil && generationUUID != m.manifestActiveUUID {
					// A cancelled or superseded generation must not be deployed,
					// even when its confirmation arrives late.
					logrus.Infof("manager: the deploy confirmation of the generation %s is ignored: it is not the in-flight generation", generationUUID)
					continue
				}
				if m.manifest != nil && m.manifestDeployed(generation.OutPath, operation) {
					// Something else (or a rollback) already decided this output.
					m.clearManifestGeneration(generationUUID)
					m.reconcileManifest(ctx)
					continue
				}
				reason := fmt.Sprintf("The generation %s needs to be deployed", generationUUID)
				// In manifest mode the check above is the dedup: the deployer's
				// same-output skip ignores the result and would strand a retry.
				m.deployer.Submit(&generation, operation, m.manifest != nil, reason)
			}
		}
	}()
}

// ConfigurationOperations is a map describing the operation associated
// to each remote/branch. It is a map looking such as:
// { origin: { main: switch, testing: test }, local { main: switch }
type ConfigurationOperations map[string](map[string]string)

func (m *Manager) getOperationFromConfigurationOperations(remote, branch string) (operation string) {
	operation = "test"
	branches, ok := m.configurationOperations[remote]
	if !ok {
		logrus.Errorf("manager: could not get the remote %s. Assuming 'test' operation", remote)
		return
	}
	operation, ok = branches[branch]
	if !ok {
		logrus.Errorf("manager: could not get the operation for the branch %s/%s. Assuming test operation", remote, branch)
		return
	}
	return
}

// getOperation returns the operation a generation is deployed with. Manifest
// mode only has the operation configured next to the manifest URL.
func (m *Manager) getOperation(g *protobuf.Generation) string {
	if m.manifest != nil {
		return m.manifest.Operation
	}
	git := g.Source.GetGit()
	if git == nil {
		return types.OperationTest
	}
	return m.getOperationFromConfigurationOperations(git.SelectedRemoteName, git.SelectedBranchName)
}

func (m *Manager) onManifestFetched(ctx context.Context, fetched *protobuf.Event_Fetched) {
	status := fetched.GetManifestStatus()
	if status.GetManifest() == nil {
		// A fetch error only updates the fetch status: keep the last valid
		// manifest and let the retry happen on the next poll.
		return
	}
	if !fetched.Verified {
		logrus.Infof("manager: the manifest of %s is ignored because it is not verified", status.Url)
		return
	}
	m.manifestDesired = status.GetManifest()
	m.dropObsoleteManifestBuild()
	m.reconcileManifest(ctx)
}

// reconcileManifest starts the work for the latest published output. Work is
// serialized until activation: while a manifest generation is in flight a poll
// only replaces the desired output, which is reconciled once that generation
// has been activated or skipped (upstream #224).
func (m *Manager) reconcileManifest(ctx context.Context) {
	if m.manifest == nil || m.manifestDesired == nil || m.manifestActiveUUID != "" || m.deployer.IsDeploying() {
		return
	}
	manifest := m.manifestDesired
	if m.manifestDeployed(manifest.StorePath, m.manifest.Operation) {
		logrus.Infof("manager: the manifest output %s is already deployed with operation %s", manifest.StorePath, m.manifest.Operation)
		return
	}
	logrus.Infof("manager: a generation is evaluating for the manifest output %s (%s)", manifest.StorePath, manifest.Rev)
	generation := m.storage.NewManifestGeneration(manifest, m.Builder.GetBuildAttemptsLimit())
	m.manifestActiveUUID = generation.Uuid
	if err := m.Builder.Eval(ctx, &generation); err != nil {
		logrus.Error(err)
		m.manifestActiveUUID = ""
	}
}

// manifestDeployed reports whether the published output is in effect, or is
// staged for the next boot, so it must not be enqueued again.
func (m *Manager) manifestDeployed(outPath, operation string) bool {
	if m.currentSystem() != outPath {
		return m.manifestStagedForReboot(outPath, operation)
	}
	// switch-to-configuration can update both host links before reporting
	// failed units. Let the next verified poll retry that activation.
	previous := m.deployer.Deployment()
	if previous != nil && previous.Status == store.StatusToString(store.Failed) &&
		previous.Operation == operation && previous.Generation.GetOutPath() == outPath {
		return false
	}
	if operation == types.OperationSwitch {
		return m.systemProfile() == outPath
	}
	return true
}

// manifestStagedForReboot reports a switch that switch-inhibitors downgraded to
// boot: the output is in the system profile and takes effect on the next boot.
// That is pending reboot, not an active system, and repeating it now would
// loop because the inhibitors are still there.
func (m *Manager) manifestStagedForReboot(outPath, operation string) bool {
	if operation != types.OperationSwitch || m.systemProfile() != outPath {
		return false
	}
	previous := m.deployer.Deployment()
	return previous != nil &&
		previous.Generation.GetOutPath() == outPath &&
		previous.Operation == types.OperationBoot &&
		previous.Status == store.StatusToString(store.Done)
}

// onManifestBuildFailure stops waiting on manifest work the builder will not
// retry, so a later poll can try the published output again.
func (m *Manager) onManifestBuildFailure(ctx context.Context, generation *protobuf.Generation, uuid string) {
	if generation.Source.GetManifest() == nil {
		return
	}
	if m.dropObsoleteManifestBuild() {
		// The published output moved on: never retry an obsolete path.
		m.reconcileManifest(ctx)
		return
	}
	if generation.BuildStatus == store.BuildCanceled.String() || buildRetriesExhausted(generation) {
		// The builder will not retry this copy: release the serialization and let
		// the next poll try the same output again. Reconciling now would spin.
		logrus.Infof("manager: the copy of the manifest output %s is not retried by the builder, waiting for the next poll", generation.OutPath)
		m.clearManifestGeneration(uuid)
	}
}

// buildRetriesExhausted mirrors the builder's own retry limit check.
func buildRetriesExhausted(generation *protobuf.Generation) bool {
	return generation.BuildAttemptsLimit > 0 && generation.AttemptNumber >= generation.BuildAttemptsLimit
}

// onManifestDeploymentDone releases the in-flight output. Only a newer release
// published meanwhile is reconciled now: a failed, skipped (switch inhibitors
// turn the operation into a null one) or rolled back activation of the current
// published output waits for the next poll instead of looping.
func (m *Manager) onManifestDeploymentDone(ctx context.Context, dpl *protobuf.Deployment) {
	if m.manifest == nil || dpl.Generation.GetUuid() != m.manifestActiveUUID {
		return
	}
	m.clearManifestGeneration(dpl.Generation.GetUuid())
	outPath := dpl.Generation.GetOutPath()
	if m.manifestDesired.GetStorePath() != outPath {
		// A newer release was published meanwhile: continue with it now.
		m.reconcileManifest(ctx)
		return
	}
	if dpl.Status != store.StatusToString(store.Done) {
		// A failed activation is retried on the next poll, not now.
		logrus.Infof("manager: the deployment of the manifest output %s failed, waiting for the next poll", outPath)
		return
	}
	if !m.manifestDeployed(outPath, m.manifest.Operation) {
		// The deployer skips the activation when switch inhibitors turn the
		// operation into a null one, and still records a done deployment.
		logrus.Infof("manager: the deployment of the manifest output %s did not activate it, waiting for the next poll", outPath)
	}
}

// onManifestConfirmationCancelled releases a cancelled generation so newer
// manifests are not blocked. The cancelled output is not retried until the next
// poll: a cancellation must not be undone immediately.
func (m *Manager) onManifestConfirmationCancelled(ctx context.Context, uuid string) {
	if m.manifest == nil || uuid == "" || uuid != m.manifestActiveUUID {
		return
	}
	logrus.Infof("manager: the confirmation of the generation %s has been cancelled", uuid)
	generation, err := m.storage.GenerationGet(uuid)
	m.clearManifestGeneration(uuid)
	if err == nil && m.manifestDesired.GetStorePath() != generation.OutPath {
		m.reconcileManifest(ctx)
	}
}

// dropObsoleteManifestBuild releases a failed or canceled copy whose output is
// no longer the published one, so the next attempt targets the new output
// instead of retrying a path the publisher may have already dropped.
func (m *Manager) dropObsoleteManifestBuild() bool {
	if m.manifestActiveUUID == "" || m.manifestDesired == nil {
		return false
	}
	generation, err := m.storage.GenerationGet(m.manifestActiveUUID)
	if err != nil {
		m.manifestActiveUUID = ""
		return false
	}
	if generation.OutPath == m.manifestDesired.GetStorePath() {
		return false
	}
	if generation.BuildStatus != store.BuildFailed.String() && generation.BuildStatus != store.BuildCanceled.String() {
		return false
	}
	logrus.Infof("manager: the manifest output %s has been replaced by %s, the failed copy is not retried", generation.OutPath, m.manifestDesired.GetStorePath())
	m.clearManifestGeneration(generation.Uuid)
	return true
}

func (m *Manager) clearManifestGeneration(uuid string) {
	if m.manifest != nil && uuid == m.manifestActiveUUID {
		m.manifestActiveUUID = ""
	}
}

func (m *Manager) Run(ctx context.Context) {
	logrus.Infof("manager: starting with machineId=%s", m.machineId)
	lastDpl := m.deployer.State().Deployment
	if lastDpl != nil {
		m.needToReboot = m.executor.NeedToReboot(lastDpl.Generation.OutPath, lastDpl.Operation)
	}

	m.FetchAndBuild(ctx)
	m.deployer.Run(ctx)

	for {
		select {
		case <-m.stateRequestCh:
			m.stateResultCh <- m.toState()
		case dpl := <-m.deployer.DeploymentDoneCh:
			m.needToReboot = m.executor.NeedToReboot(dpl.Generation.OutPath, dpl.Operation)
			if m.needToReboot {
				e := &protobuf.Event_RebootRequired{Deployment: dpl}
				m.broker.Publish(&protobuf.Event{Type: &protobuf.Event_RebootRequired_{RebootRequired: e}, CreatedAt: timestamppb.New(time.Now().UTC())})
			}
			// The event loop decides what a finished deployment means for the
			// published output. It is the only goroutine touching that state.
			m.deploymentDoneCh <- dpl
			if dpl.RestartComin.GetValue() {
				// TODO: stop contexts
				logrus.Infof("manager: comin needs to be restarted")
				logrus.Infof("manager: exiting comin to let the service manager restart it")
				os.Exit(0)
			}
		}
	}
}
