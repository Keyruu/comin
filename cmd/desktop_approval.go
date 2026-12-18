package cmd

import (
	"fmt"

	"github.com/esiqveland/notify"
	"github.com/nlewo/comin/internal/manager"
	"github.com/nlewo/comin/pkg/protobuf"
)

type deploymentPrompt struct {
	client interface {
		GetManagerState() (*protobuf.State, error)
		Confirm(uuid, operation string) error
	}
	desktop notify.Notifier
	uuid    string
	note    uint32
}

func pendingDeployment(state *protobuf.State) *protobuf.Generation {
	c := state.GetDeployConfirmer()
	g := state.GetBuilder().GetGeneration()
	if state.GetIsSuspended().GetValue() || c.GetMode() != int64(manager.Manual) ||
		c.GetSubmitted() == "" || c.GetSubmitted() != g.GetUuid() || g.GetSource().GetManifest() == nil {
		return nil
	}
	return g
}

func (p *deploymentPrompt) close() {
	if p.note != 0 {
		// The desktop may already have dismissed this notification.
		_, _ = p.desktop.CloseNotification(p.note)
		p.note = 0
	}
}

func (p *deploymentPrompt) update(event *protobuf.Event) error {
	if p.desktop == nil {
		return nil
	}
	var state *protobuf.State
	switch e := event.Type.(type) {
	case *protobuf.Event_ManagerState_:
		// The download may have finished before login.
		state = e.ManagerState.GetState()
	case *protobuf.Event_ConfirmationSubmittedType, *protobuf.Event_Resume_:
		var err error
		state, err = p.client.GetManagerState()
		if err != nil {
			return err
		}
	case *protobuf.Event_ConfirmationCancelledType, *protobuf.Event_ConfirmationConfirmedType:
		if event.GetConfirmationCancelledType().GetUuid() != p.uuid && event.GetConfirmationConfirmedType().GetUuid() != p.uuid {
			return nil
		}
	case *protobuf.Event_Suspend_:
	default:
		return nil
	}

	g := pendingDeployment(state)
	if g.GetUuid() == p.uuid {
		return nil
	}
	p.close()
	p.uuid = g.GetUuid()
	if g == nil {
		return nil
	}
	body := fmt.Sprintf("Switch to revision %.9s?", g.GetSource().GetManifest().GetRev())
	if reminder := pendingRebootMessage(state); reminder != "" {
		body += "\n" + reminder
	}
	var err error
	p.note, err = p.desktop.SendNotification(notify.Notification{
		AppName: title,
		AppIcon: desktopIcon,
		Summary: "NixOS update ready",
		Body:    body,
		Actions: []notify.Action{
			// Dux hides an unlabeled default action and invokes it on body clicks.
			notify.NewDefaultAction(""),
			{Key: "install:" + p.uuid, Label: "Install now"},
		},
	})
	return err
}

func (p *deploymentPrompt) act(action *notify.ActionInvokedSignal) error {
	if p.note == 0 || p.note != action.ID {
		return nil
	}
	switch action.ActionKey {
	case "default":
		p.close()
	case "install:" + p.uuid:
		state, err := p.client.GetManagerState()
		if err != nil {
			return err
		}
		p.close()
		if pendingDeployment(state).GetUuid() == p.uuid {
			return p.client.Confirm(p.uuid, "deploy")
		}
	}
	return nil
}
