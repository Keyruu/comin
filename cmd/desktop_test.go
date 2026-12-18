package cmd

import (
	"testing"

	"github.com/esiqveland/notify"
	"github.com/gen2brain/beeep"
	"github.com/nlewo/comin/internal/manager"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestSetAppName(t *testing.T) {
	old := beeep.AppName
	t.Cleanup(func() { beeep.AppName = old })

	t.Run("custom title", func(t *testing.T) {
		beeep.AppName = "DefaultAppName"
		setAppName("foo")
		assert.Equal(t, "foo", beeep.AppName)
	})

	t.Run("default title", func(t *testing.T) {
		beeep.AppName = "DefaultAppName"
		def := desktopCmd.Flags().Lookup("title").DefValue
		setAppName(def)
		assert.Equal(t, "comin", beeep.AppName)
	})
}

type fakeDesktop struct {
	notify.Notifier
	state     *protobuf.State
	notes     []notify.Notification
	confirmed []string
}

func (f *fakeDesktop) GetManagerState() (*protobuf.State, error) { return f.state, nil }

func (f *fakeDesktop) Confirm(uuid, operation string) error {
	f.confirmed = append(f.confirmed, uuid+":"+operation)
	return nil
}

func (f *fakeDesktop) SendNotification(n notify.Notification) (uint32, error) {
	f.notes = append(f.notes, n)
	return 42, nil
}

func (f *fakeDesktop) CloseNotification(uint32) (bool, error) { return true, nil }

func TestDeploymentPrompt(t *testing.T) {
	f := &fakeDesktop{state: manifestState()}
	p := deploymentPrompt{desktop: f, client: f}
	f.state.DeployConfirmer.Submitted = "generation"
	f.state.NeedToReboot = wrapperspb.Bool(true)
	login := &protobuf.Event{Type: &protobuf.Event_ManagerState_{ManagerState: &protobuf.Event_ManagerState{State: f.state}}}
	submit := &protobuf.Event{Type: &protobuf.Event_ConfirmationSubmittedType{ConfirmationSubmittedType: &protobuf.Event_ConfirmationSubmitted{Uuid: "generation"}}}
	require.NoError(t, p.update(login))
	require.NoError(t, p.update(submit))
	require.Len(t, f.notes, 1)
	assert.Equal(t, "nix-snowflake", f.notes[0].AppIcon)
	assert.Equal(t, "Switch to revision 012345678?\n"+rebootRequiredMessage, f.notes[0].Body)
	assert.Equal(t, []notify.Action{{Key: "default"}, {Key: "install:generation", Label: "Install now"}}, f.notes[0].Actions)

	click := func(id uint32, key string) {
		require.NoError(t, p.act(&notify.ActionInvokedSignal{ID: id, ActionKey: key}))
	}
	click(42, "default")
	click(42, "install:generation")
	assert.Empty(t, f.confirmed)
	assert.Equal(t, "generation", f.state.DeployConfirmer.Submitted)

	p = deploymentPrompt{desktop: f, client: f}
	f.state.NeedToReboot = wrapperspb.Bool(false)
	require.NoError(t, p.update(submit))
	require.Len(t, f.notes, 2)
	assert.Equal(t, "Switch to revision 012345678?", f.notes[1].Body)
	click(41, "install:generation")
	click(42, "install:old")
	f.state.DeployConfirmer.Submitted = "new"
	f.state.Builder.Generation.Uuid = "new"
	click(42, "install:generation")
	assert.Empty(t, f.confirmed)
	require.NoError(t, p.update(submit))
	click(42, "install:generation")
	click(42, "install:new")
	click(42, "install:new")
	assert.Equal(t, []string{"new:deploy"}, f.confirmed)
}

func TestPendingDeployment(t *testing.T) {
	s := manifestState()
	assert.Nil(t, pendingDeployment(s))
	s.DeployConfirmer.Submitted = "generation"
	s.DeployConfirmer.Mode = int64(manager.Auto)
	assert.Nil(t, pendingDeployment(s))
	s.DeployConfirmer.Mode = int64(manager.Manual)
	s.IsSuspended = wrapperspb.Bool(true)
	assert.Nil(t, pendingDeployment(s))
	s.IsSuspended = wrapperspb.Bool(false)
	assert.Same(t, s.Builder.Generation, pendingDeployment(s))
}

func TestPendingRebootMessage(t *testing.T) {
	t.Run("reboot pending", func(t *testing.T) {
		state := &protobuf.State{NeedToReboot: wrapperspb.Bool(true)}
		assert.Equal(t, rebootRequiredMessage, pendingRebootMessage(state))
	})

	t.Run("no reboot pending", func(t *testing.T) {
		state := &protobuf.State{NeedToReboot: wrapperspb.Bool(false)}
		assert.Empty(t, pendingRebootMessage(state))
	})

	t.Run("unset", func(t *testing.T) {
		assert.Empty(t, pendingRebootMessage(&protobuf.State{}))
		assert.Empty(t, pendingRebootMessage(nil))
	})
}
