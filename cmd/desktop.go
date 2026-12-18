package cmd

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/esiqveland/notify"
	"github.com/gen2brain/beeep"
	"github.com/godbus/dbus/v5"
	"github.com/nlewo/comin/internal/builder"
	"github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/pkg/client"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var title string

var desktopCmd = &cobra.Command{
	Use:   "desktop",
	Short: "Send desktop notifications ",
	Args:  cobra.MinimumNArgs(0),
	Run: func(cmd *cobra.Command, args []string) {
		unixSocketPath, _ := cmd.Flags().GetString("unix-socket-path")
		title, _ := cmd.Flags().GetString("title")
		if debug {
			logrus.SetLevel(logrus.DebugLevel)
		}
		setAppName(title)
		err := beeep.Notify(title, "Agent desktop notifications started.", "")
		if err != nil {
			logrus.Warnf("failed to send the startup notification: %s", err)
		}

		test, _ := cmd.Flags().GetBool("test")
		if test {
			scenario()
		} else {
			opts := client.ClientOpts{
				UnixSocketPath: unixSocketPath,
			}
			c, err := client.New(opts)
			if err != nil {
				logrus.Fatal(err)
			}
			defer c.Close()
			watchDesktop(c)
		}
	},
}

func watchDesktop(c client.Client) {
	actions := make(chan *notify.ActionInvokedSignal)
	prompt := deploymentPrompt{client: c}
	bus, err := dbus.ConnectSessionBus()
	if err == nil {
		defer func() { _ = bus.Close() }()
		prompt.desktop, err = notify.New(bus, notify.WithOnAction(func(a *notify.ActionInvokedSignal) {
			actions <- a
		}))
	}
	if err != nil {
		logrus.Warnf("desktop actions unavailable: %s", err)
	}

	events := c.Stream(context.Background())
	for {
		select {
		case action := <-actions:
			if err := prompt.act(action); err != nil {
				logrus.Errorf("deployment approval: %s", err)
			}
		case streamer := <-events:
			if streamer.FailureMsg != "" {
				log.Fatalf("failed to consume the event stream: %s", streamer.FailureMsg)
			}
			if err := prompt.update(streamer.Event); err != nil {
				logrus.Errorf("deployment prompt: %s", err)
			}
			if err := handler(streamer.Event); err != nil {
				log.Fatalf("handler error: %s", err)
			}
		}
	}
}

// setAppName sets the application name shown by the desktop environment
// for notifications. beeep uses "DefaultAppName" unless it is changed.
func setAppName(name string) {
	beeep.AppName = name
}

func scenario() {
	g := protobuf.Generation{
		BuildReason: builder.BuildReasonNeedBuild,
		Source: &protobuf.Source{
			Source: &protobuf.Source_Git{
				Git: &protobuf.Git{
					SelectedRemoteName: "origin",
					SelectedBranchName: "main",
				},
			},
		},
	}
	e := protobuf.Event{Type: &protobuf.Event_BuildStartedType{BuildStartedType: &protobuf.Event_BuildStarted{Generation: &g}}}
	handler(&e) // nolint: errcheck
	time.Sleep(time.Second)

	d := protobuf.Deployment{
		Status:     store.StatusToString(store.Init),
		Generation: &g,
	}
	e = protobuf.Event{Type: &protobuf.Event_DeploymentStartedType{DeploymentStartedType: &protobuf.Event_DeploymentStarted{Deployment: &d}}}
	handler(&e) // nolint: errcheck
	time.Sleep(time.Second)

	d = protobuf.Deployment{
		Status:     store.StatusToString(store.Done),
		Generation: &g,
	}
	e = protobuf.Event{Type: &protobuf.Event_DeploymentFinishedType{DeploymentFinishedType: &protobuf.Event_DeploymentFinished{Deployment: &d}}}
	handler(&e) // nolint: errcheck

	time.Sleep(time.Second)
	e = protobuf.Event{Type: &protobuf.Event_RebootRequired_{RebootRequired: &protobuf.Event_RebootRequired{Deployment: &d}}}
	handler(&e) // nolint: errcheck
}

const rebootRequiredMessage = "The machine needs to be rebooted to take the deployment into account."

// pendingRebootMessage returns the notification to show for the state
// received when the event stream starts, or an empty string if no reboot
// is pending.
func pendingRebootMessage(state *protobuf.State) string {
	if state.GetNeedToReboot().GetValue() {
		return rebootRequiredMessage
	}
	return ""
}

func handler(event *protobuf.Event) error {
	var message string
	logrus.Debugf("received event: %s", event)
	switch v := event.Type.(type) {
	default:
		logrus.Errorf("unexpected type %T", v)
	case *protobuf.Event_ConfirmationSubmittedType, *protobuf.Event_ConfirmationCancelledType, *protobuf.Event_ConfirmationConfirmedType:
		// Handled by the deployment prompt.
	case *protobuf.Event_Suspend_:
		message = "The agent is suspended."
	case *protobuf.Event_Resume_:
		message = "The agent is resumed."
	case *protobuf.Event_EvalStartedType:
	case *protobuf.Event_EvalFinishedType:
		dpl := event.Type.(*protobuf.Event_EvalFinishedType).EvalFinishedType.Generation
		switch dpl.EvalStatus {
		case "failed":
			message = "The evaluation has failed."
		case "evaluated":
		default:
			logrus.Errorf("unexpected evaluation status: %s", dpl.EvalStatus)
		}
	case *protobuf.Event_BuildStartedType:
		g := event.Type.(*protobuf.Event_BuildStartedType).BuildStartedType.Generation
		if g.BuildReason == builder.BuildReasonNeedBuild {
			if manifest := g.GetSource().GetManifest(); manifest != nil {
				message = fmt.Sprintf("The manifest revision %s is building.", manifest.Rev)
			} else {
				git := getGitFromGeneration(g)
				message = fmt.Sprintf("A new commit from %s/%s is building.", git.SelectedRemoteName, git.SelectedBranchName)
			}
		}
	case *protobuf.Event_BuildFinishedType:
		dpl := event.Type.(*protobuf.Event_BuildFinishedType).BuildFinishedType.Generation
		switch dpl.BuildStatus {
		case "failed":
			message = "The build has failed."
		case "built":
		default:
			logrus.Errorf("unexpected deployment status: %s", dpl.BuildStatus)
		}
	case *protobuf.Event_DeploymentStartedType:
		message = "A deployment started."
	case *protobuf.Event_DeploymentFinishedType:
		dpl := event.Type.(*protobuf.Event_DeploymentFinishedType).DeploymentFinishedType.Deployment
		switch dpl.Status {
		case "done":
			message = "The deployment is finished."
		case "failed":
			message = "The deployment has failed."
		default:
			logrus.Errorf("unexpected deployment status: %s", dpl.Status)
		}
	case *protobuf.Event_RebootRequired_:
		message = rebootRequiredMessage
	case *protobuf.Event_ManagerState_:
		// The agent sends its state once when the stream starts. The
		// RebootRequired event can be published while this client is not
		// connected (for instance when the deployment restarts comin), so
		// the state is the only place to learn that a reboot is pending.
		message = pendingRebootMessage(v.ManagerState.GetState())
	}
	if message != "" {
		err := beeep.Notify(title, message, "")
		if err != nil {
			logrus.Errorf("failed to send the notification: %s", err)
		}
	}
	return nil
}

func init() {
	desktopCmd.Flags().StringVarP(&title, "title", "", "comin", "the notification title")
	desktopCmd.Flags().StringP("unix-socket-path", "", "/run/comin-grpc.sock", "the GRPC Unix socket path")
	desktopCmd.Flags().BoolP("test", "", false, "do not get events from the agent but from predefined scenari")
	rootCmd.AddCommand(desktopCmd)
}
