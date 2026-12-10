package forward

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"buffr/internal/cassette"
	"buffr/internal/matcher"
)

func uuidRule() matcher.IgnoreRule {
	return matcher.IgnoreRule{
		In:          matcher.IgnoreInBody,
		Pattern:     regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}`),
		ReplaceWith: "<UUID>",
	}
}

// Hosts whose config names the same cassette file are one writer. Two writers
// would each flush only their own snapshot, so the later flush erased the
// earlier host's recording.
func TestHostsSharingACassetteRecordIntoOneFile(t *testing.T) {
	var arrived int32
	both := make(chan struct{})
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Hold both answers back until both hosts have a handler, so neither
		// records before the other one exists.
		if atomic.AddInt32(&arrived, 1) == 2 {
			close(both)
		}
		select {
		case <-both:
		case <-time.After(5 * time.Second):
		}
		_, _ = w.Write([]byte("answer:" + r.URL.Path))
	}))
	defer upstream.Close()

	ca := newCA(t)
	file := filepath.Join(t.TempDir(), "shared.json")
	setEgress(t, map[string]string{
		"a.test:443": hostPort(upstream.URL),
		"b.test:443": hostPort(upstream.URL),
	})
	proxyURL := startForward(t, Config{Mode: "auto", CA: ca, Hosts: []HostConfig{
		{Host: "a.test", Cassette: file},
		{Host: "b.test", Cassette: file},
	}})
	client := mitmClient(t, proxyURL, ca)

	var wg sync.WaitGroup
	for _, u := range []string{"https://a.test/from-a", "https://b.test/from-b"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if status, _ := getBody(t, client, u); status != 200 {
				t.Errorf("GET %s: status %d", u, status)
			}
		}()
	}
	wg.Wait()

	c, err := cassette.Load(file)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(c.Interactions) != 2 {
		t.Fatalf("shared cassette holds %d interactions, want 2 (one per host)", len(c.Interactions))
	}
}

// One shared file under equal rules is indexed once, and the index still never
// serves one host the entries another host recorded.
func TestReplayIndexesASharedCassetteOnce(t *testing.T) {
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("answer:" + r.URL.Path))
	}))
	defer upstream.Close()

	ca := newCA(t)
	file := filepath.Join(t.TempDir(), "shared.json")
	setEgress(t, map[string]string{
		"a.test:443": hostPort(upstream.URL),
		"b.test:443": hostPort(upstream.URL),
	})
	hosts := func() []HostConfig {
		return []HostConfig{
			{Host: "a.test", Cassette: file, Rules: []matcher.IgnoreRule{uuidRule()}},
			{Host: "b.test", Cassette: file, Rules: []matcher.IgnoreRule{uuidRule()}},
			{Host: "c.test", Cassette: file},
		}
	}

	recURL := startForward(t, Config{Mode: "auto", CA: ca, Hosts: hosts()})
	rc := mitmClient(t, recURL, ca)
	getBody(t, rc, "https://a.test/only-a")
	getBody(t, rc, "https://b.test/only-b")
	upstream.Close()

	fwd := New(Config{Mode: "replay", CA: ca, Hosts: hosts()})
	srv := httptest.NewServer(fwd.Handler())
	defer srv.Close()
	pc := mitmClient(t, srv.URL, ca)

	if status, body := getBody(t, pc, "https://a.test/only-a"); status != 200 || body != "answer:/only-a" {
		t.Fatalf("a.test own entry: %d %q", status, body)
	}
	if status, body := getBody(t, pc, "https://b.test/only-b"); status != 200 || body != "answer:/only-b" {
		t.Fatalf("b.test own entry: %d %q", status, body)
	}
	if status, _ := getBody(t, pc, "https://a.test/only-b"); status != 599 {
		t.Fatalf("a.test must not be served b.test's recording, got %d", status)
	}
	getBody(t, pc, "https://c.test/only-a")

	if len(fwd.cassettes) != 1 {
		t.Fatalf("%d cassette states for one file, want 1", len(fwd.cassettes))
	}
	cs := fwd.cassettes[filepath.Clean(file)]
	if len(cs.views) != 2 {
		t.Fatalf("%d match indexes, want 2 (equal rules share one, the rule-less host has its own)", len(cs.views))
	}
}

func TestRulesKeySeparatesWhatChangesMatching(t *testing.T) {
	base := uuidRule()
	other := uuidRule()
	other.ReplaceWith = "<ID>"
	synced := uuidRule()
	synced.SyncResponse = true

	if rulesKey([]matcher.IgnoreRule{base}) != rulesKey([]matcher.IgnoreRule{uuidRule()}) {
		t.Fatal("equal rules must share a key")
	}
	for name, rules := range map[string][]matcher.IgnoreRule{
		"no rules":          nil,
		"other replacement": {other},
		"sync_response":     {synced},
		"two rules":         {base, other},
	} {
		if rulesKey(rules) == rulesKey([]matcher.IgnoreRule{base}) {
			t.Errorf("%s must not share the key of the plain rule", name)
		}
	}
}
