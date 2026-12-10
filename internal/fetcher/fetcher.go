package fetcher

import "github.com/nlewo/comin/pkg/protobuf"

// Fetcher is the small part of a fetcher the daemon needs. Git and manifest
// fetchers differ in everything else: remotest, repository, polling source.
type Fetcher interface {
	// TriggerFetch asks for a poll. The Git fetcher polls all of its remotes,
	// the manifest fetcher its configured URL.
	TriggerFetch()
	GetState() *protobuf.Fetcher
}
