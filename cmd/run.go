package cmd

import (
	"os"
	"path"
	"time"

	brokerPkg "github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/internal/builder"
	"github.com/nlewo/comin/internal/config"
	"github.com/nlewo/comin/internal/deployer"
	executorPkg "github.com/nlewo/comin/internal/executor"
	"github.com/nlewo/comin/internal/fetcher"
	"github.com/nlewo/comin/internal/http"
	"github.com/nlewo/comin/internal/manager"
	"github.com/nlewo/comin/internal/prometheus"
	"github.com/nlewo/comin/internal/repository"
	"github.com/nlewo/comin/internal/scheduler"
	"github.com/nlewo/comin/internal/server"
	storePkg "github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

// getGitFromGeneration is a helper function to safely extract Git source from a Generation
func getGitFromGeneration(g *protobuf.Generation) *protobuf.Git {
	if g != nil && g.Source != nil {
		// A manifest generation has no Git source: its fields stay empty.
		if git := g.Source.GetGit(); git != nil {
			return git
		}
	}
	return &protobuf.Git{}
}

var configFilepath string

var runCmd = &cobra.Command{
	Use:   "run",
	Short: "Run comin to deploy your published configurations",
	Run: func(cmd *cobra.Command, args []string) {
		cfg, err := config.Read(configFilepath)
		if err != nil {
			logrus.Error(err)
			os.Exit(1)
		}

		gitConfig := config.MkGitConfig(cfg)

		if err := os.MkdirAll(cfg.StateDir, os.ModePerm); err != nil {
			logrus.Errorf("Failed to create the state dir %s: %s", cfg.StateDir, err)
			return
		}
		// TODO: this could be removed from release > 0.9.0.
		//
		// Previous comin versions didn't correctly set the
		// permissions of the /var/lib/comin folder. This
		// means we need to explicitly chown them to fix this
		// for existing comin deployments.
		if err := os.Chmod(cfg.StateDir, 0755); err != nil {
			logrus.Errorf("Failed to chmod the state dir %s: %s", cfg.StateDir, err)
			return
		}

		var executor executorPkg.Executor
		metrics := prometheus.New()
		storeFilename := path.Join(cfg.StateDir, "store.json")
		gcRootsDir := path.Join(cfg.StateDir, "gcroots")
		broker := brokerPkg.New()
		broker.Start()
		store, err := storePkg.New(broker, storeFilename, gcRootsDir, cfg.Retention.DeploymentBootEntryCapacity, cfg.Retention.DeploymentSuccessfulCapacity, cfg.Retention.DeploymentAnyCapacity)
		if err != nil {
			logrus.Error(err)
			os.Exit(1)
		}
		if err := store.Load(); err != nil {
			logrus.Errorf("Ignoring the state file %s because of the loading error: %s", storeFilename, err)
		}
		metrics.SetBuildInfo(cmd.Version)

		if cfg.Manifest != nil {
			executor = executorPkg.NewManifest(cfg.Manifest.CacheURL, store.GenerationGcRootPath())
		} else {
			executor, err = executorPkg.New(cfg.RepositoryType, gitConfig.Path, gitConfig.Submodules)
			if err != nil {
				logrus.Error(err)
				os.Exit(1)
			}
		}

		machineId, err := executor.ReadMachineId()
		if err != nil {
			logrus.Error(err)
			os.Exit(1)
		}

		// We get the last mainCommitId to avoid useless
		// redeployment as well as non fast forward checkouts
		var mainCommitId string
		var lastDeployment *protobuf.Deployment
		if ok, ld := store.LastDeployment(); ok {
			mainCommitId = getGitFromGeneration(ld.Generation).MainCommitId
			lastDeployment = ld
			metrics.SetDeploymentInfo(protobuf.Revision(ld.Generation), ld.Status)
		}

		var sourceFetcher fetcher.Fetcher
		sched := scheduler.New()
		if cfg.Manifest != nil {
			// Manifest mode clones no repository, configures no authentication and
			// starts no Git polling. The first poll is triggered below, once the
			// broker subscribers are ready.
			manifestFetcher := fetcher.NewManifestFetcher(*cfg.Manifest, cfg.Hostname, broker)
			manifestFetcher.Start(cmd.Context())
			sourceFetcher = manifestFetcher
		} else {
			repository, err := repository.New(gitConfig, mainCommitId, metrics)
			if err != nil {
				logrus.Errorf("Failed to initialize the repository: %s", err)
				os.Exit(1)
			}
			gitFetcher := fetcher.NewGitFetcher(repository, broker)
			gitFetcher.Start(cmd.Context())
			sched.FetchRemotes(gitFetcher, cfg.Remotes)
			sourceFetcher = gitFetcher
		}

		builderRepositoryPath, builderRepositoryDir, builderSubmodules := gitConfig.Path, gitConfig.Dir, gitConfig.Submodules
		if cfg.Manifest != nil {
			// There is no repository in manifest mode.
			builderRepositoryPath, builderRepositoryDir, builderSubmodules = "", "", false
		}
		builder := builder.New(store, executor, broker, builderRepositoryPath, builderRepositoryDir, cfg.SystemAttr, cfg.Hostname, builderSubmodules, time.Duration(cfg.EvalTimeout)*time.Second, time.Duration(cfg.BuildTimeout)*time.Second, cfg.BuildAttemptsLimit, time.Duration(cfg.BuildRetryTimer)*time.Second, cfg.PostBuildCommand)
		deployer := deployer.New(store, executor.Deploy, lastDeployment, cfg.PostDeploymentCommand, broker)

		mode, err := manager.ParseMode(cfg.BuildConfirmer.Mode)
		if err != nil {
			logrus.Error(err)
			os.Exit(1)
		}
		buildConfirmer := manager.NewConfirmer(broker, mode, time.Duration(cfg.BuildConfirmer.AutoDuration)*time.Second, "build")
		if cfg.Manifest != nil {
			buildConfirmer.ForgetCancelledSubmission()
		}
		buildConfirmer.Start()
		mode, err = manager.ParseMode(cfg.DeployConfirmer.Mode)
		if err != nil {
			logrus.Error(err)
			os.Exit(1)
		}
		deployConfirmer := manager.NewConfirmer(broker, mode, time.Duration(cfg.DeployConfirmer.AutoDuration)*time.Second, "deploy")
		if cfg.Manifest != nil {
			deployConfirmer.ForgetCancelledSubmission()
		}
		deployConfirmer.Start()

		configurationOperations := manager.ConfigurationOperations{}
		for _, r := range cfg.Remotes {
			configurationOperations[r.Name] = make(map[string]string)
			configurationOperations[r.Name][r.Branches.Main.Name] = r.Branches.Main.Operation
			configurationOperations[r.Name][r.Branches.Testing.Name] = r.Branches.Testing.Operation
		}
		manager := manager.New(store, metrics, sched, sourceFetcher, builder, deployer, machineId, cfg.Hostname, executor, buildConfirmer, deployConfirmer, broker, configurationOperations, cfg.Manifest)

		http.Serve(manager,
			metrics,
			cfg.ApiServer.ListenAddress, cfg.ApiServer.Port,
			cfg.Exporter.ListenAddress, cfg.Exporter.Port)

		srv := server.New(broker, manager, cfg.Grpc.UnixSocketPath, cfg.Grpc.UnixSocketMode, cfg.Grpc.UnixSocketGroup)
		grpcServer, socket, err := srv.Init()
		if err != nil {
			logrus.Errorf("GRPC server didn't start because of initialisation error: %s", err)
		} else {
			go srv.Start(grpcServer, socket)
		}

		prometheus.Subscribe(broker, &metrics)

		if cfg.Manifest != nil {
			// Poll once now that the subscribers are ready, then on the configured
			// interval.
			sched.PollManifest(sourceFetcher.TriggerFetch, cfg.Manifest.PollInterval)
			sourceFetcher.TriggerFetch()
		}

		manager.Run(cmd.Context())
	},
}

func init() {
	runCmd.PersistentFlags().StringVarP(&configFilepath, "config", "", "", "the configuration file path")
	_ = runCmd.MarkPersistentFlagRequired("config")
	rootCmd.AddCommand(runCmd)
}
