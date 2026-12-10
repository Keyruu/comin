package fetcher

import (
	"context"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testManifestRev       = "0123456789abcdef0123456789abcdef01234567"
	testManifestStorePath = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-nixos-system-shard-example"
)

func manifestJSON(version int, hostname, rev, storePath, updatedAt string) string {
	return fmt.Sprintf(`{"version":%d,"hostname":%q,"rev":%q,"store_path":%q,"updated_at":%q}`,
		version, hostname, rev, storePath, updatedAt)
}

func validManifestJSON() string {
	return manifestJSON(1, "shard", testManifestRev, testManifestStorePath, "2026-12-10T12:34:56Z")
}

func readFixture(t *testing.T, name string) string {
	t.Helper()
	content, err := os.ReadFile("testdata/" + name)
	require.NoError(t, err)
	return string(content)
}

// newManifestTestServer serves the manifest over TLS. The test fetcher trusts
// only that server certificate, never an insecure transport.
func newManifestTestFetcher(t *testing.T, handler http.HandlerFunc) (*ManifestFetcher, *broker.Broker) {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)

	bk := broker.New()
	bk.Start()
	t.Cleanup(bk.Stop)

	f := NewManifestFetcher(types.Manifest{
		URL:          server.URL + "/releases/shard.json",
		CacheURL:     "https://cache.example",
		PollInterval: 60,
		Operation:    types.OperationTest,
	}, "shard", bk)

	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	f.client.Transport.(*http.Transport).TLSClientConfig.RootCAs = roots
	return f, bk
}

func TestManifestFetchValid(t *testing.T) {
	f, bk := newManifestTestFetcher(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/releases/shard.json", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, readFixture(t, "manifest-valid.json"))
	})
	events := bk.Subscribe("manifest-test")
	f.Start(t.Context())
	f.TriggerFetch()

	select {
	case e := <-events:
		fetched := e.GetFetched()
		require.NotNil(t, fetched)
		assert.True(t, fetched.Verified)
		status := fetched.GetManifestStatus()
		require.NotNil(t, status)
		assert.Empty(t, status.ErrorMsg)
		assert.Equal(t, "shard", status.Manifest.Hostname)
		assert.Equal(t, testManifestRev, status.Manifest.Rev)
		assert.Equal(t, testManifestStorePath, status.Manifest.StorePath)
		assert.Equal(t, "2026-12-10T12:34:56Z", status.Manifest.UpdatedAt.AsTime().Format(time.RFC3339))
		assert.NotNil(t, status.FetchedAt)
	case <-time.After(5 * time.Second):
		t.Fatal("no manifest fetched event")
	}

	assert.False(t, f.IsFetching())
	state := f.GetState().GetManifestStatus()
	require.NotNil(t, state)
	assert.Empty(t, state.ErrorMsg)
	assert.Equal(t, f.manifest.URL, state.Url)
}

func TestManifestFetchInvalidFixtureProducesNoCandidate(t *testing.T) {
	f, bk := newManifestTestFetcher(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, readFixture(t, "manifest-invalid.json"))
	})
	events := bk.Subscribe("manifest-test")
	f.Start(t.Context())
	f.TriggerFetch()

	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Contains(c, f.GetState().GetManifestStatus().GetErrorMsg(), "hostname")
	}, 5*time.Second, 10*time.Millisecond)

	select {
	case e := <-events:
		t.Fatalf("invalid manifest published an event: %v", e)
	case <-time.After(200 * time.Millisecond):
	}
	assert.False(t, f.IsFetching())
}

func TestManifestFetchRejectsBadResponses(t *testing.T) {
	tests := []struct {
		name     string
		status   int
		location string
		body     string
		wantErr  string
	}{
		{"non-200", http.StatusInternalServerError, "", validManifestJSON(), "unexpected HTTP status"},
		{"redirect", http.StatusFound, "/elsewhere.json", "", "unexpected HTTP status"},
		{"malformed", http.StatusOK, "", `{"version":1,`, "invalid JSON"},
		{"empty", http.StatusOK, "", "", "invalid JSON"},
		{"trailing", http.StatusOK, "", validManifestJSON() + "\n{}", "trailing data"},
		{"oversized", http.StatusOK, "", strings.Repeat(" ", manifestMaxBytes+1), "larger than"},
		{"unknown field", http.StatusOK, "", strings.TrimSuffix(validManifestJSON(), "}") + `,"cache_url":"https://evil"}`, "unknown field"},
		{"wrong version", http.StatusOK, "", manifestJSON(2, "shard", testManifestRev, testManifestStorePath, "2026-12-10T12:34:56Z"), "unsupported version"},
		{"missing version", http.StatusOK, "", `{"hostname":"shard"}`, "unsupported version"},
		{"wrong hostname", http.StatusOK, "", manifestJSON(1, "glass", testManifestRev, testManifestStorePath, "2026-12-10T12:34:56Z"), "hostname"},
		{"short rev", http.StatusOK, "", manifestJSON(1, "shard", "0123456", testManifestStorePath, "2026-12-10T12:34:56Z"), "not a full commit SHA"},
		{"bad timestamp", http.StatusOK, "", manifestJSON(1, "shard", testManifestRev, testManifestStorePath, "2026-12-10 12:34:56"), "RFC 3339"},
		{"not a store path", http.StatusOK, "", manifestJSON(1, "shard", testManifestRev, "/tmp/not-a-store-path", "2026-12-10T12:34:56Z"), "is not in /nix/store"},
		{"relative store path", http.StatusOK, "", manifestJSON(1, "shard", testManifestRev, "nix/store/0123456789abcdfghijklmnpqrsvwxyz-name", "2026-12-10T12:34:56Z"), "is not in /nix/store"},
		{"store subpath", http.StatusOK, "", manifestJSON(1, "shard", testManifestRev, testManifestStorePath+"/bin/switch-to-configuration", "2026-12-10T12:34:56Z"), "has a subpath"},
		{"derivation", http.StatusOK, "", manifestJSON(1, "shard", testManifestRev, "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-nixos-system-shard.drv", "2026-12-10T12:34:56Z"), "is a derivation"},
		{"traversal", http.StatusOK, "", manifestJSON(1, "shard", testManifestRev, "/nix/store/../../etc/passwd", "2026-12-10T12:34:56Z"), "not a canonical path"},
		{"bad store hash", http.StatusOK, "", manifestJSON(1, "shard", testManifestRev, "/nix/store/0123456789abcdfghijklmnpqrsvwxyzetc-nixos-system-shard", "2026-12-10T12:34:56Z"), "valid Nix store name"},
		{"empty store name", http.StatusOK, "", manifestJSON(1, "shard", testManifestRev, "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-", "2026-12-10T12:34:56Z"), "valid Nix store name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, _ := newManifestTestFetcher(t, func(w http.ResponseWriter, r *http.Request) {
				if tt.location != "" {
					w.Header().Set("Location", tt.location)
				}
				if tt.body != "" {
					w.WriteHeader(tt.status)
					_, _ = fmt.Fprint(w, tt.body)
					return
				}
				w.WriteHeader(tt.status)
			})
			_, err := f.fetch(t.Context())
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestManifestFetchTimeout(t *testing.T) {
	f, _ := newManifestTestFetcher(t, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	f.client.Timeout = 50 * time.Millisecond

	start := time.Now()
	_, err := f.fetch(t.Context())
	require.Error(t, err)
	assert.Less(t, time.Since(start), 5*time.Second, "the client timeout is not enforced")
}

func TestManifestFetchCanceledRequest(t *testing.T) {
	f, _ := newManifestTestFetcher(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, validManifestJSON())
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := f.fetch(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "context canceled")
}

// triggerFetch returns only when TriggerFetch returned, so a blocking
// implementation fails the test instead of hanging the suite.
func triggerFetch(t *testing.T, f *ManifestFetcher) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		f.TriggerFetch()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("TriggerFetch blocked")
	}
}

func TestManifestTriggerFetchBeforeStart(t *testing.T) {
	var requests atomic.Int32
	f, bk := newManifestTestFetcher(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = fmt.Fprint(w, validManifestJSON())
	})
	events := bk.Subscribe("manifest-test")

	// No Start yet: triggering must not hang, and only one poll is queued.
	triggerFetch(t, f)
	triggerFetch(t, f)

	f.Start(t.Context())
	select {
	case <-events:
	case <-time.After(5 * time.Second):
		t.Fatal("the queued poll was not fetched")
	}
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, int32(1), requests.Load(), "queued triggers must be coalesced into one poll")
}

func TestManifestTriggerFetchWhileFetchingIsCoalesced(t *testing.T) {
	release := make(chan struct{})
	var requests atomic.Int32
	f, _ := newManifestTestFetcher(t, func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			<-release
		}
		_, _ = fmt.Fprint(w, validManifestJSON())
	})
	f.Start(t.Context())
	triggerFetch(t, f)
	require.Eventually(t, func() bool { return requests.Load() == 1 }, 5*time.Second, 5*time.Millisecond)

	// The first fetch is blocked in the handler: triggering must not hang and
	// must queue exactly one follow-up poll.
	triggerFetch(t, f)
	triggerFetch(t, f)
	triggerFetch(t, f)
	close(release)

	require.Eventually(t, func() bool { return requests.Load() == 2 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, int32(2), requests.Load(), "only one poll may be queued while fetching")
}

func TestManifestTriggerFetchAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var requests atomic.Int32
	f, _ := newManifestTestFetcher(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		<-r.Context().Done()
	})
	f.Start(ctx)
	triggerFetch(t, f)
	require.Eventually(t, func() bool { return requests.Load() == 1 }, 5*time.Second, 5*time.Millisecond)

	cancel()
	require.Eventually(t, func() bool { return !f.IsFetching() }, 5*time.Second, 5*time.Millisecond)

	// Triggering after the fetch loop stopped must not hang and must not poll.
	for range 5 {
		triggerFetch(t, f)
	}
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, int32(1), requests.Load(), "a canceled fetcher must not poll anymore")
}
