package demo

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/api"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/observability"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/transport"
)

func setupBenchmarkClusterConsole(t *testing.T, faultsEnabled bool) (http.Handler, map[string]*transport.Faults, map[string]*state.Store) {
	t.Helper()
	return setupBenchmarkClusterConsoleWithGate(t, faultsEnabled, nil)
}

func setupBenchmarkClusterConsoleWithGate(t *testing.T, faultsEnabled bool, onBenchWrite func(context.Context)) (http.Handler, map[string]*transport.Faults, map[string]*state.Store) {
	t.Helper()
	dir := t.TempDir()
	hub := &faultMemHub{faults: map[string]*transport.Faults{}}
	nodes := map[string]*raft.Node{}
	stores := map[string]*state.Store{}
	peers := make([]raft.Peer, 0, 3)
	handlers := make([]*http.Handler, 3)

	for i, id := range []string{"n1", "n2", "n3"} {
		idx := i
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if onBenchWrite != nil && r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/kv/bench-") {
				onBenchWrite(r.Context())
			}
			if *handlers[idx] != nil {
				(*handlers[idx]).ServeHTTP(w, r)
			}
		}))
		t.Cleanup(srv.Close)
		peers = append(peers, raft.Peer{ID: id, HTTPAddress: srv.URL, GRPCAddress: srv.Listener.Addr().String()})
	}

	for i, p := range peers {
		nodeDir := filepath.Join(dir, p.ID)
		w, err := storage.OpenWAL(nodeDir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		sm := state.NewStore()
		stores[p.ID] = sm
		bus := raft.NewEventBus(256)
		t.Cleanup(bus.Close)
		traces := observability.NewTraceStore(64)
		t.Cleanup(traces.AttachBus(bus))
		f := &transport.Faults{Client: &faultMemClient{hub: hub}}
		n, err := raft.NewNode(raft.Config{
			ID:           p.ID,
			Peers:        peers,
			Storage:      w,
			StateMachine: sm,
			Transport:    f,
			TickInterval: 15 * time.Millisecond,
			Events:       bus,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(n.Stop)
		f.Server = n
		hub.mu.Lock()
		hub.faults[p.ID] = f
		hub.mu.Unlock()
		nodes[p.ID] = n
		h := observability.Handler(n, nodeDir, api.NewRaftHandler(n, traces), observability.WithWAL(w), observability.WithEventBus(bus), observability.WithTraceStore(traces))
		fh := NodeFaultHandler(h, f)
		handlers[i] = &fh
	}

	for _, n := range nodes {
		runCtx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go n.Run(runCtx)
	}
	if err := nodes["n1"].Campaign(context.Background()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if nodes["n1"].IsLeader() && nodes["n1"].Status().CommitIndex >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !nodes["n1"].IsLeader() {
		t.Fatal("leader failed to elect for benchmark test")
	}

	consoleCtx, consoleCancel := context.WithCancel(context.Background())
	t.Cleanup(consoleCancel)
	console := ClusterConsole(consoleCtx, state.NewStore(), peers, nil, false, faultsEnabled)
	return console, hub.faults, stores
}

func TestPhase7BenchmarkValidationAndComparison(t *testing.T) {
	// 1. Bounds & capability validation
	console, faults, stores := setupBenchmarkClusterConsole(t, true)
	capReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/demo/api/cluster/capabilities", nil)
	capW := httptest.NewRecorder()
	console.ServeHTTP(capW, capReq)
	var caps map[string]bool
	if err := json.Unmarshal(capW.Body.Bytes(), &caps); err != nil {
		t.Fatal(err)
	}
	if !caps["benchmark_runner"] {
		t.Fatalf("expected benchmark_runner capability true, got %+v", caps)
	}

	for _, tc := range []struct {
		name string
		body string
		code int
	}{
		{"ops_limit", `{"operations":999}`, http.StatusBadRequest},
		{"conc_limit", `{"concurrency":99}`, http.StatusBadRequest},
		{"bad_scenario", `{"scenario":"drop_everything"}`, http.StatusBadRequest},
		{"bad_mix", `{"mix":"invalid"}`, http.StatusBadRequest},
		{"delay_limit", `{"scenario":"artificial_latency","delay_ms":999}`, http.StatusBadRequest},
	} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/benchmark", strings.NewReader(tc.body))
		w := httptest.NewRecorder()
		console.ServeHTTP(w, req)
		if w.Code != tc.code {
			t.Fatalf("%s: expected HTTP %d, got %d (%s)", tc.name, tc.code, w.Code, w.Body.String())
		}
	}

	// Reject cross-origin benchmark trigger.
	bad := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/benchmark", strings.NewReader(`{"operations":5}`))
	bad.Header.Set("Origin", "https://evil.example")
	bad.Header.Set("Sec-Fetch-Site", "cross-site")
	badW := httptest.NewRecorder()
	console.ServeHTTP(badW, bad)
	if badW.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-origin benchmark, got %d", badW.Code)
	}

	// 2. Compare all three scenarios with mixed CRUD + key cleanup
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/benchmark", strings.NewReader(`{
		"scenario": "compare_all",
		"mix": "mixed_crud",
		"operations": 12,
		"concurrency": 3,
		"delay_ms": 20,
		"jitter_ms": 5
	}`))
	w := httptest.NewRecorder()
	console.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("compare_all failed: HTTP %d %s", w.Code, w.Body.String())
	}
	var rep benchmarkReport
	if err := json.Unmarshal(w.Body.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if len(rep.Runs) != 3 || len(rep.Comparisons) != 2 {
		t.Fatalf("expected 3 runs and 2 comparisons, got %d/%d", len(rep.Runs), len(rep.Comparisons))
	}
	for _, run := range rep.Runs {
		if run.Skipped || run.Succeeded == 0 || run.ThroughputOpsSec <= 0 {
			t.Fatalf("unexpected run result: %+v", run)
		}
		if run.Diagnostics.WALAppendAvgMs < 0 || run.Diagnostics.CommitAfter <= run.Diagnostics.CommitBefore {
			t.Fatalf("expected commit progress on run %s: %+v", run.Scenario, run.Diagnostics)
		}
	}
	if rep.CleanedKeys == 0 {
		t.Fatalf("expected dedicated benchmark keys to be cleaned up, got cleaned_keys=0")
	}
	snap, _ := stores["n1"].Snapshot()
	if strings.Contains(string(snap), `"bench-`) {
		t.Fatalf("benchmark keys leaked into state machine after cleanup: %s", snap)
	}
	for id, f := range faults {
		if f.Active().Active {
			t.Fatalf("fault still active on %s after compare_all finished", id)
		}
	}
	if !strings.Contains(rep.MarkdownReport, "# Dynamic Raft KV — Phase 7 Performance & Stress Benchmark Report") {
		t.Fatalf("missing Markdown report: %q", rep.MarkdownReport)
	}

	// 3. Raw Markdown download mode
	mdReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/benchmark?format=markdown", strings.NewReader(`{"scenario":"healthy","mix":"put_get","operations":8,"concurrency":2}`))
	mdW := httptest.NewRecorder()
	console.ServeHTTP(mdW, mdReq)
	if mdW.Code != http.StatusOK || !strings.Contains(mdW.Header().Get("Content-Type"), "text/markdown") {
		t.Fatalf("markdown export failed: HTTP %d %q", mdW.Code, mdW.Header().Get("Content-Type"))
	}
}

func TestPhase7BenchmarkCancellationHealsFaults(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var once sync.Once
	console, faults, _ := setupBenchmarkClusterConsoleWithGate(t, true, func(reqCtx context.Context) {
		once.Do(func() { close(entered) })
		select {
		case <-release:
		case <-reqCtx.Done():
		case <-time.After(3 * time.Second):
		}
	})
	srv := httptest.NewServer(console)
	defer srv.Close()

	done := make(chan struct{})
	var status int
	var rep benchmarkReport
	go func() {
		defer close(done)
		resp, err := http.Post(srv.URL+"/demo/api/cluster/benchmark", "application/json", strings.NewReader(`{
			"scenario": "artificial_latency",
			"mix": "put_only",
			"operations": 40,
			"concurrency": 1,
			"delay_ms": 60,
			"jitter_ms": 10
		}`))
		if err != nil {
			return
		}
		defer resp.Body.Close()
		status = resp.StatusCode
		_ = json.NewDecoder(resp.Body).Decode(&rep)
	}()

	select {
	case <-entered:
	case <-time.After(4 * time.Second):
		t.Fatal("benchmark did not dispatch initial KV write before cancel timeout")
	}
	cancelResp, err := http.Post(srv.URL+"/demo/api/cluster/benchmark/cancel", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = cancelResp.Body.Close()

	<-done
	if status != http.StatusOK || !rep.Cancelled {
		t.Fatalf("expected cancelled HTTP 200 report, got status=%d cancelled=%t", status, rep.Cancelled)
	}
	for id, f := range faults {
		if f.Active().Active {
			t.Fatalf("fault still active on %s after benchmark cancellation", id)
		}
	}
}
