package fetcher

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/internal/types"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	manifestFetchTimeout = 10 * time.Second
	manifestMaxBytes     = 16 * 1024
	manifestVersion      = 1
	manifestStoreDir     = "/nix/store/"
)

var (
	// Full Git commit SHA: 40 hex digits for SHA-1, 64 for SHA-256.
	manifestRevRe = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)
	// Nix store hashes use this restricted base32 alphabet.
	manifestStoreHashRe = regexp.MustCompile(`^[0-9abcdfghijklmnpqrsvwxyz]{32}$`)
	manifestStoreNameRe = regexp.MustCompile(`^[a-zA-Z0-9+\-_?=.]+$`)
)

// manifestDocument is the only document shape accepted from the manifest
// endpoint. Unknown fields are rejected so a response can never add settings
// such as a cache URL, a command or an operation.
type manifestDocument struct {
	Version   int    `json:"version"`
	Hostname  string `json:"hostname"`
	Rev       string `json:"rev"`
	StorePath string `json:"store_path"`
	UpdatedAt string `json:"updated_at"`
}

// ManifestFetcher fetches and validates a manifest document. It never follows
// a redirect and never fetches any URL contained in a response.
type ManifestFetcher struct {
	manifest types.Manifest
	hostname string
	broker   *broker.Broker
	client   *http.Client

	isFetching atomic.Bool
	mu         sync.RWMutex
	status     *protobuf.ManifestStatus
	submit     chan struct{}
}

func NewManifestFetcher(manifest types.Manifest, hostname string, broker *broker.Broker) *ManifestFetcher {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	return &ManifestFetcher{
		manifest: manifest,
		hostname: hostname,
		broker:   broker,
		client: &http.Client{
			Timeout:   manifestFetchTimeout,
			Transport: transport,
			// The manifest URL is exact: a redirect is an error, not a hop.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		status: &protobuf.ManifestStatus{Url: manifest.URL},
		// One queued poll: triggering never blocks, while a fetch is in flight
		// the next poll is coalesced, and further triggers are dropped.
		submit: make(chan struct{}, 1),
	}
}

func (f *ManifestFetcher) IsFetching() bool {
	return f.isFetching.Load()
}

// TriggerFetch asks for a poll and never blocks: before Start, while a fetch
// is in flight and after the context is canceled, the request is queued once
// at most and then dropped.
func (f *ManifestFetcher) TriggerFetch() {
	select {
	case f.submit <- struct{}{}:
	default:
	}
}

func (f *ManifestFetcher) GetState() *protobuf.Fetcher {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return &protobuf.Fetcher{
		IsFetching: wrapperspb.Bool(f.isFetching.Load()),
		Status: &protobuf.Fetcher_ManifestStatus{
			ManifestStatus: f.status,
		},
	}
}

// Start fetches once per TriggerFetch. Polling is driven by the daemon so the
// first poll can happen after the broker subscribers are ready.
func (f *ManifestFetcher) Start(ctx context.Context) {
	logrus.Info("fetcher manifest: starting")
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-f.submit:
				f.isFetching.Store(true)
				manifest, err := f.fetch(ctx)
				f.isFetching.Store(false)
				status := &protobuf.ManifestStatus{Url: f.manifest.URL}
				if err != nil {
					logrus.Errorf("fetcher manifest: %s", err)
					status.ErrorMsg = err.Error()
				} else {
					status.Manifest = manifest
					status.FetchedAt = timestamppb.New(time.Now().UTC())
				}
				f.mu.Lock()
				f.status = status
				f.mu.Unlock()
				if err != nil {
					continue
				}
				// verified is true because the manifest only comes from the
				// configured HTTPS origin: there is no Git signature here.
				f.broker.Publish(&protobuf.Event{
					Type: &protobuf.Event_Fetched_{Fetched: &protobuf.Event_Fetched{
						Type:     &protobuf.Event_Fetched_ManifestStatus{ManifestStatus: status},
						Verified: true,
					}},
					CreatedAt: timestamppb.New(time.Now().UTC()),
				})
			}
		}
	}()
}

func (f *ManifestFetcher) fetch(ctx context.Context) (*protobuf.Manifest, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.manifest.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("manifest: %s", err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := f.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("manifest: %s", err)
	}
	defer resp.Body.Close() // nolint
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("manifest: unexpected HTTP status %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, manifestMaxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("manifest: reading response: %s", err)
	}
	if len(body) > manifestMaxBytes {
		return nil, fmt.Errorf("manifest: response is larger than %d bytes", manifestMaxBytes)
	}
	doc, err := decodeManifest(body)
	if err != nil {
		return nil, err
	}
	return f.validate(doc)
}

func decodeManifest(body []byte) (manifestDocument, error) {
	var doc manifestDocument
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return doc, fmt.Errorf("manifest: invalid JSON: %s", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return doc, errors.New("manifest: trailing data after the JSON document")
	}
	return doc, nil
}

func (f *ManifestFetcher) validate(doc manifestDocument) (*protobuf.Manifest, error) {
	if doc.Version != manifestVersion {
		return nil, fmt.Errorf("manifest: unsupported version %d, expected %d", doc.Version, manifestVersion)
	}
	if doc.Hostname != f.hostname {
		return nil, fmt.Errorf("manifest: hostname '%s' does not match this node '%s'", doc.Hostname, f.hostname)
	}
	if !manifestRevRe.MatchString(doc.Rev) {
		return nil, fmt.Errorf("manifest: rev '%s' is not a full commit SHA", doc.Rev)
	}
	updatedAt, err := time.Parse(time.RFC3339Nano, doc.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("manifest: updated_at is not an RFC 3339 timestamp: %s", err)
	}
	if err := validateManifestStorePath(doc.StorePath); err != nil {
		return nil, err
	}
	return &protobuf.Manifest{
		Hostname:  doc.Hostname,
		Rev:       doc.Rev,
		StorePath: doc.StorePath,
		UpdatedAt: timestamppb.New(updatedAt.UTC()),
	}, nil
}

// validateManifestStorePath accepts exactly one canonical Nix store path: a
// valid store hash and name, no subpath, no derivation and no traversal.
func validateManifestStorePath(storePath string) error {
	if !strings.HasPrefix(storePath, manifestStoreDir) {
		return fmt.Errorf("manifest: store_path '%s' is not in %s", storePath, manifestStoreDir)
	}
	if path.Clean(storePath) != storePath {
		return fmt.Errorf("manifest: store_path '%s' is not a canonical path", storePath)
	}
	base := strings.TrimPrefix(storePath, manifestStoreDir)
	if strings.Contains(base, "/") {
		return fmt.Errorf("manifest: store_path '%s' has a subpath", storePath)
	}
	if strings.HasSuffix(base, ".drv") {
		return fmt.Errorf("manifest: store_path '%s' is a derivation", storePath)
	}
	hash, name, found := strings.Cut(base, "-")
	if !found || !manifestStoreHashRe.MatchString(hash) || !manifestStoreNameRe.MatchString(name) {
		return fmt.Errorf("manifest: store_path '%s' does not have a valid Nix store name", storePath)
	}
	return nil
}
