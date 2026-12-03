package demo

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/api"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/observability"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

func TestClusterObservabilityUnitAndGuards(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Disable background TCP dialers by keeping autoWatch=false for unit guard checks.
	h := NewClusterConsole(ctx, state.NewStore(), []raft.Peer{{ID: "node1", HTTPAddress: "http://127.0.0.1:1"}}, nil, false)

	// Unknown node rejection on logs/wal/traces proxy routes.
	for _, path := range []string{
		"/demo/api/cluster/logs?node=unknown",
		"/demo/api/cluster/wal?node=unknown",
		"/demo/api/cluster/traces?node=unknown",
		"/demo/api/cluster/events/history?since=bad",
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s: got %d want 400 (%s)", path, w.Code, w.Body.String())
		}
	}

	// Test SSE line parser directly via consumeSSE.
	co := newClusterObservability(ctx, func() []raft.Peer { return nil }, func(string) (raft.Peer, bool) { return raft.Peer{}, false }, &http.Client{})
	sseStream := strings.Join([]string{
		": connected",
		"",
		"id: 42",
		"event: raft_event",
		`data: {"id":42,"node_id":"node1","type":"leader_elected","category":"election","term":3}`,
		"",
		"event: stream_gap",
		`data: {"requested_since":1,"evicted_before":10}`,
		"",
		"",
	}, "\n")
	var lastID string
	co.consumeSSE(ctx, "node1", strings.NewReader(sseStream), &lastID)
	if lastID != "42" {
		t.Fatalf("expected lastID=42, got %q", lastID)
	}
	if err := co.bus.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	events, _ := co.bus.History(0, 0)
	if len(events) != 2 || events[0].Type != "leader_elected" || events[0].Attributes["node_event_id"] != float64(42) && events[0].Attributes["node_event_id"] != uint64(42) {
		// Before JSON roundtrip Attributes holds uint64(42).
		raw, _ := json.Marshal(events)
		if !strings.Contains(string(raw), `"node_event_id":42`) || !strings.Contains(string(raw), `"bridge_stream_gap"`) {
			t.Fatalf("unexpected parsed cluster events: %s", raw)
		}
	}

	// Verify TraceStore integration via AttachBus.
	co.traces.BeginRequest("req-demo-1", "PUT", "hello", time.Now().UTC())
	co.traces.EndRequest("req-demo-1", 200, "", "", time.Now().UTC())
	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/demo/api/cluster/traces?request_id=req-demo-1", nil)
	// Ensure valid TraceStore query returns the trace.
	trResp := co.traces.List("req-demo-1", 1)
	if len(trResp) != 1 || trResp[0].Outcome != "committed" || trResp[0].Key != "hello" {
		t.Fatalf("unexpected trace: %+v", trResp)
	}
	_ = w
	_ = req
	_ = observability.TraceStage{}
}

type noopTestTransport struct{ raft.Transport }

func TestClusterConsoleLiveSSEAndProxies(t *testing.T) {
	dir := t.TempDir()
	disk, err := storage.OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()

	bus := raft.NewEventBus(256)
	defer bus.Close()
	traces := observability.NewTraceStore(64)
	stopTraces := traces.AttachBus(bus)
	defer stopTraces()

	n, err := raft.NewNode(raft.Config{
		ID:           "node1",
		Peers:        []raft.Peer{{ID: "node1"}},
		Storage:      disk,
		StateMachine: state.NewStore(),
		Transport:    noopTestTransport{},
		Events:       bus,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	if err := n.Campaign(context.Background()); err != nil {
		t.Fatal(err)
	}

	nodeSrv := httptest.NewServer(observability.Handler(n, dir, api.NewRaftHandler(n, traces), observability.WithWAL(disk), observability.WithEventBus(bus), observability.WithTraceStore(traces)))
	defer nodeSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consoleSrv := httptest.NewServer(NewClusterConsole(ctx, state.NewStore(), []raft.Peer{{ID: "node1", HTTPAddress: nodeSrv.URL}}, nil, true))
	defer consoleSrv.Close()

	// Wait for initial upstream events to land in aggregator.
	var histResp struct {
		Events []raft.Event       `json:"events"`
		Stats  raft.EventBusStats `json:"stats"`
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r, err := http.Get(consoleSrv.URL + "/demo/api/cluster/events/history")
		if err == nil {
			_ = json.NewDecoder(r.Body).Decode(&histResp)
			r.Body.Close()
			if len(histResp.Events) > 0 {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if len(histResp.Events) == 0 {
		t.Fatal("expected aggregated cluster events")
	}

	// Execute a command through the bridge and verify trace + SSE delivery.
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, "GET", consoleSrv.URL+"/demo/api/cluster/events?exclude_heartbeats=true", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	defer sseResp.Body.Close()

	cmdReq, _ := http.NewRequest("POST", consoleSrv.URL+"/demo/api/cluster/command", strings.NewReader(`{"node":"node1","operation":"PUT","key":"demo-key","value":"demo-val"}`))
	cmdReq.Header.Set("Content-Type", "application/json")
	cmdReq.Header.Set("X-Request-ID", "bridge-trace-1")
	cmdResp, err := http.DefaultClient.Do(cmdReq)
	if err != nil {
		t.Fatal(err)
	}
	cmdResp.Body.Close()
	if cmdResp.StatusCode != 200 || cmdResp.Header.Get("X-Request-ID") != "bridge-trace-1" {
		t.Fatalf("command failed: %d reqID=%q", cmdResp.StatusCode, cmdResp.Header.Get("X-Request-ID"))
	}

	scanner := bufio.NewScanner(sseResp.Body)
	var sawCommit bool
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), `"bridge-trace-1"`) && strings.Contains(scanner.Text(), `"request_committed"`) {
			sawCommit = true
			break
		}
	}
	if !sawCommit {
		t.Fatal("expected live aggregated commit event with X-Request-ID over /demo/api/cluster/events")
	}

	for _, tc := range []struct{ path, want string }{
		{"/demo/api/cluster/logs?node=node1", `"operation":"PUT"`},
		{"/demo/api/cluster/wal?node=node1", `"magic_header":"RAFTKV01"`},
		{"/demo/api/cluster/traces?request_id=bridge-trace-1", `"bridge-trace-1"`},
	} {
		resp, err := http.Get(consoleSrv.URL + tc.path)
		if err != nil {
			t.Fatal(err)
		}
		var buf [4096]byte
		nRead, _ := resp.Body.Read(buf[:])
		resp.Body.Close()
		body := string(buf[:nRead])
		if resp.StatusCode != 200 || !strings.Contains(body, tc.want) {
			t.Fatalf("%s: code=%d want=%q body=%s", tc.path, resp.StatusCode, tc.want, body)
		}
	}
}
