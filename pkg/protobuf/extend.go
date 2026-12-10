package protobuf

import "fmt"

// getGitFromGeneration is a helper function to safely extract Git source from a Generation
func getGitFromGeneration(g *Generation) *Git {
	if g != nil && g.Source != nil {
		// A manifest generation has no Git source: its fields stay empty.
		if git := g.Source.GetGit(); git != nil {
			return git
		}
	}
	return &Git{}
}

// Revision returns the revision a generation was built from: the Git commit or
// the manifest revision. Manifest mode has no commit and never invents one.
func Revision(g *Generation) string {
	if git := g.GetSource().GetGit(); git != nil {
		return git.SelectedCommitId
	}
	return g.GetSource().GetManifest().GetRev()
}

// Hostname returns the hostname a generation was defined for.
func Hostname(g *Generation) string {
	if git := g.GetSource().GetGit(); git != nil {
		return git.Hostname
	}
	return g.GetSource().GetManifest().GetHostname()
}

// Short return a short line for each logs.
// This function is experimental and subject to change.
func (event *Event) Short() string {
	var eventType, payload string
	switch t := event.Type.(type) {
	case *Event_EvalStartedType:
		eventType = "eval-started   "
		g := t.EvalStartedType.Generation
		git := getGitFromGeneration(g)
		payload = fmt.Sprintf("gen-uuid=%s ref-id=%s/%s/%s", g.Uuid, git.SelectedRemoteName, git.SelectedBranchName, git.SelectedCommitId)
	case *Event_EvalFinishedType:
		eventType = "eval-finished  "
		g := t.EvalFinishedType.Generation
		git := getGitFromGeneration(g)
		payload = fmt.Sprintf("gen-uuid=%s ref-id=%s/%s/%s status=%s", g.Uuid, git.SelectedRemoteName, git.SelectedBranchName, git.SelectedCommitId, g.EvalStatus)
	case *Event_BuildStartedType:
		eventType = "build-started  "
		g := t.BuildStartedType.Generation
		git := getGitFromGeneration(g)
		payload = fmt.Sprintf("gen-uuid=%s ref-id=%s/%s/%s", g.Uuid, git.SelectedRemoteName, git.SelectedBranchName, git.SelectedCommitId)
	case *Event_BuildFinishedType:
		eventType = "build-finished "
		g := t.BuildFinishedType.Generation
		git := getGitFromGeneration(g)
		payload = fmt.Sprintf("gen-uuid=%s ref-id=%s/%s/%s status=%s", g.Uuid, git.SelectedRemoteName, git.SelectedBranchName, git.SelectedCommitId, g.BuildStatus)
	case *Event_ConfirmationSubmittedType:
		eventType = "cf-submitted   "
	case *Event_ConfirmationCancelledType:
		eventType = "cf-cancelled   "
	case *Event_ConfirmationConfirmedType:
		eventType = "cf-confirmed   "
	case *Event_Resume_:
		eventType = "resume         "
	case *Event_Suspend_:
		eventType = "suspend        "
	case *Event_DeploymentStartedType:
		eventType = "dpl-started    "
		g := t.DeploymentStartedType.Deployment.Generation
		d := t.DeploymentStartedType.Deployment
		git := getGitFromGeneration(g)
		payload = fmt.Sprintf("gen-uuid=%s ref-id=%s/%s/%s op=%s", g.Uuid, git.SelectedRemoteName, git.SelectedBranchName, git.SelectedCommitId, d.Operation)
	case *Event_DeploymentFinishedType:
		eventType = "dpl-finished   "
		g := t.DeploymentFinishedType.Deployment.Generation
		d := t.DeploymentFinishedType.Deployment
		git := getGitFromGeneration(g)
		payload = fmt.Sprintf("gen-uuid=%s ref-id=%s/%s/%s op=%s status=%s", g.Uuid, git.SelectedRemoteName, git.SelectedBranchName, git.SelectedCommitId, d.Operation, d.Status)
	case *Event_RebootRequired_:
		eventType = "reboot-required"
	case *Event_ManagerState_:
		eventType = "manager-state  "
	case *Event_Fetched_:
		eventType = "fetched        "
	case *Event_Log_:
		eventType = "log            "
		switch l := t.Log.Type.(type) {
		case *Event_Log_Open_:
			payload = "open"
		case *Event_Log_Close_:
			payload = "close"
		case *Event_Log_Line_:
			payload = fmt.Sprintf("src=%s msg=%s", l.Line.Source, l.Line.Msg)
		}
	default:
		eventType = "unknown"
	}
	return fmt.Sprintf("%s %s", eventType, payload)
}
