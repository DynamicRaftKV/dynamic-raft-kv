package observability

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/api"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

type noopTransport struct{ raft.Transport }

func TestObservabilityEndpointsTracesAndMetrics(t *testing.T) {
	dir := t.TempDir()
	disk, err := storage.OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()

	bus := raft.NewEventBus(512)
	defer bus.Close()
	traces := NewTraceStore(64)
	stopTraces := traces.AttachBus(bus)
	defer stopTraces()

	n, err := raft.NewNode(raft.Config{
		ID:           "node1",
		Peers:        []raft.Peer{{ID: "node1"}},
		Storage:      disk,
		StateMachine: state.NewStore(),
		Transport:    noopTransport{},
		Events:       bus,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()

	if err := n.Campaign(context.Background()); err != nil {
		t.Fatal(err)
	}

	h := Handler(n, dir, api.NewRaftHandler(n, traces), WithWAL(disk), WithEventBus(bus), WithTraceStore(traces))

	// PUT, GET (200), GET (404), DELETE all propagate X-Request-ID and record traces.
	req := httptest.NewRequest("PUT", "/kv/alpha", bytes.NewBufferString(`{"value":"one"}`))
	req.Header.Set("X-Request-ID", "trace-put-1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 || w.Header().Get("X-Request-ID") != "trace-put-1" {
		t.Fatalf("put failed: %d %s", w.Code, w.Body.String())
	}

	for _, tc := range []struct {
		method, path, id string
		want             int
	}{
		{"GET", "/kv/alpha", "trace-get-1", 200},
		{"DELETE", "/kv/alpha", "trace-del-1", 200},
		{"GET", "/kv/alpha", "trace-get-404", 404},
	} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("X-Request-ID", tc.id)
		rw := httptest.NewRecorder()
		h.ServeHTTP(rw, r)
		if rw.Code != tc.want || rw.Header().Get("X-Request-ID") != tc.id {
			t.Fatalf("%s %s: %d %s", tc.method, tc.path, rw.Code, rw.Body.String())
		}
	}

	if err := bus.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Allow AttachBus goroutine to drain trace correlation.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got := traces.List("trace-put-1", 1)
		if len(got) == 1 && len(got[0].Stages) >= 6 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	tw := httptest.NewRecorder()
	h.ServeHTTP(tw, httptest.NewRequest("GET", "/debug/raft/traces?request_id=trace-put-1", nil))
	if tw.Code != 200 {
		t.Fatalf("traces HTTP %d", tw.Code)
	}
	var traceResp struct {
		Traces []RequestTrace `json:"traces"`
	}
	if err := json.Unmarshal(tw.Body.Bytes(), &traceResp); err != nil || len(traceResp.Traces) != 1 {
		t.Fatalf("unexpected traces payload: %s %v", tw.Body.String(), err)
	}
	stageSet := map[string]bool{}
	for _, st := range traceResp.Traces[0].Stages {
		stageSet[st.Stage] = true
	}
	for _, want := range []string{"received", "encoded", "wal_appended", "proposed", "committed", "applied", "responded"} {
		if !stageSet[want] {
			t.Fatalf("trace missing stage %q: %+v", want, traceResp.Traces[0].Stages)
		}
	}

	// Read-only log, WAL, events, and extended metrics endpoints.
	for _, tc := range []struct{ path, want string }{
		{"/debug/raft/log", `"operation":"PUT"`},
		{"/debug/raft/wal", `"magic_header":"RAFTKV01"`},
		{"/debug/raft/events", `"emitted_total"`},
		{"/metrics", "raftkv_wal_sync_total "},
		{"/metrics", "raftkv_events_emitted_total "},
		{"/metrics", "raftkv_commit_latency_avg_nanoseconds "},
	} {
		rw := httptest.NewRecorder()
		h.ServeHTTP(rw, httptest.NewRequest("GET", tc.path, nil))
		if rw.Code != 200 || !strings.Contains(rw.Body.String(), tc.want) {
			t.Fatalf("%s: code=%d want=%q body=%s", tc.path, rw.Code, tc.want, rw.Body.String())
		}
	}
}

func TestSSESurvivesWriteTimeoutAndSupportsReplay(t *testing.T) {
	bus := raft.NewEventBus(128)
	defer bus.Close()

	bus.Emit(raft.Event{NodeID: "node1", Type: "election_started", Category: "election", Term: 1})
	bus.Emit(raft.Event{NodeID: "node1", Type: "leader_elected", Category: "election", Term: 1})
	if err := bus.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	disk, err := storage.OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	n, err := raft.NewNode(raft.Config{ID: "node1", Peers: []raft.Peer{{ID: "node1"}}, Storage: disk, StateMachine: state.NewStore(), Transport: noopTransport{}, Events: bus})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()

	h := Handler(n, dir, http.NotFoundHandler(), WithEventBus(bus), WithHeartbeatInterval(40*time.Millisecond))

	// Check replay via Last-Event-ID directly on handler (works without TCP sockets).
	rec := httptest.NewRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("GET", "/events", nil).WithContext(ctx)
	req.Header.Set("Last-Event-ID", "1")
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(rec, req)
	}()
	time.Sleep(110 * time.Millisecond)
	bus.Emit(raft.Event{NodeID: "node1", Type: "commit_advanced", Category: "commit", Term: 1})
	time.Sleep(60 * time.Millisecond)
	cancel()
	<-done

	body := rec.Body.String()
	if strings.Contains(body, `"election_started"`) {
		t.Fatalf("replayed event ID 1 when Last-Event-ID=1: %s", body)
	}
	if !strings.Contains(body, `"leader_elected"`) || !strings.Contains(body, `"commit_advanced"`) || !strings.Contains(body, "event: heartbeat") {
		t.Fatalf("SSE output missing expected replay/live/heartbeat frames: %s", body)
	}
	// Verify valid SSE id/event/data framing.
	scanner := bufio.NewScanner(strings.NewReader(body))
	var sawData bool
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data: ") {
			sawData = true
			break
		}
	}
	if !sawData {
		t.Fatalf("invalid SSE frame structure: %s", body)
	}
}

func TestSSELongLivedWithServerWriteTimeout(t *testing.T) {
	bus := raft.NewEventBus(64)
	defer bus.Close()

	dir := t.TempDir()
	disk, err := storage.OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	n, err := raft.NewNode(raft.Config{ID: "node1", Peers: []raft.Peer{{ID: "node1"}}, Storage: disk, StateMachine: state.NewStore(), Transport: noopTransport{}, Events: bus})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()

	h := Handler(n, dir, http.NotFoundHandler(), WithEventBus(bus), WithHeartbeatInterval(60*time.Millisecond))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 2 * time.Second,
		WriteTimeout:      120 * time.Millisecond, // Shorter than test duration to prove SetWriteDeadline(zero) works!
	}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", "http://"+ln.Addr().String()+"/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	time.Sleep(260 * time.Millisecond) // > 2x WriteTimeout
	bus.Emit(raft.Event{NodeID: "node1", Type: "after_write_timeout", Category: "lifecycle", Term: 1})

	scanner := bufio.NewScanner(resp.Body)
	var sawHeartbeat, sawLateEvent bool
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, "event: heartbeat") {
			sawHeartbeat = true
		}
		if strings.Contains(line, `"after_write_timeout"`) {
			sawLateEvent = true
			break
		}
	}
	if err := scanner.Err(); err != nil && !sawLateEvent {
		t.Fatalf("SSE stream died prematurely (likely WriteTimeout): %v", err)
	}
	if !sawHeartbeat || !sawLateEvent {
		t.Fatalf("expected heartbeat=%v and late event=%v beyond WriteTimeout", sawHeartbeat, sawLateEvent)
	}
}

func TestTraceStoreSortsAsyncStagesChronologicallyAndCausally(t *testing.T) {
	store := NewTraceStore(16)
	t0 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)

	// Simulate bridge finishing HTTP response before async SSE delivers Raft events,
	// including tied nanosecond timestamps between WAL append / commit / apply / respond.
	store.BeginRequest("req-order-1", "PUT", "k1", t0)
	store.EndRequest("req-order-1", 200, "", "", t0.Add(5*time.Millisecond))
	store.IngestEvent(raft.Event{
		Timestamp:  t0.Add(1 * time.Millisecond),
		NodeID:     "node1",
		Type:       "wal_entries_appended",
		DurationNs: 800_000,
		Attributes: map[string]any{"first_index": uint64(3), "last_index": uint64(3)},
	})
	store.IngestEvent(raft.Event{
		Timestamp:  t0.Add(2 * time.Millisecond),
		NodeID:     "node1",
		Type:       "proposal_accepted",
		Term:       1,
		RequestID:  "req-order-1",
		Attributes: map[string]any{"log_index": uint64(3)},
	})
	store.IngestEvent(raft.Event{
		Timestamp:  t0.Add(3 * time.Millisecond),
		NodeID:     "node1",
		PeerID:     "node2",
		Type:       "append_entries_sent",
		RequestID:  "req-order-1",
		Attributes: map[string]any{"entry_count": 1},
	})
	store.IngestEvent(raft.Event{
		Timestamp:  t0.Add(4 * time.Millisecond),
		NodeID:     "node1",
		PeerID:     "node2",
		Type:       "append_entries_response",
		RequestID:  "req-order-1",
		DurationNs: 900_000,
		Attributes: map[string]any{"success": true, "matched_index": uint64(3)},
	})
	store.IngestEvent(raft.Event{
		Timestamp:  t0.Add(4 * time.Millisecond),
		NodeID:     "node1",
		Type:       "request_committed",
		RequestID:  "req-order-1",
		DurationNs: 2_000_000,
		Attributes: map[string]any{"log_index": uint64(3), "source": "quorum"},
	})
	store.IngestEvent(raft.Event{
		Timestamp:  t0.Add(5 * time.Millisecond),
		NodeID:     "node1",
		Type:       "entry_applied",
		RequestID:  "req-order-1",
		Attributes: map[string]any{"index": uint64(3), "kind": "command"},
	})

	traces := store.List("req-order-1", 1)
	if len(traces) != 1 {
		t.Fatalf("expected 1 trace, got %d", len(traces))
	}
	want := []string{"received", "wal_appended", "proposed", "replication_sent", "replicated", "committed", "applied", "responded"}
	if len(traces[0].Stages) != len(want) {
		t.Fatalf("got %d stages (%+v), want %v", len(traces[0].Stages), traces[0].Stages, want)
	}
	for i, w := range want {
		if traces[0].Stages[i].Stage != w {
			t.Fatalf("stage[%d] = %q, want %q (all=%+v)", i, traces[0].Stages[i].Stage, w, traces[0].Stages)
		}
	}

	// Non-KV events carrying RequestID must not spawn ghost in_flight traces, and
	// repeated append_entries_sent retries per peer must aggregate cleanly.
	store.IngestEvent(raft.Event{Timestamp: t0, NodeID: "node1", Type: "membership_proposed", RequestID: "req-membership-ghost"})
	if got := store.List("req-membership-ghost", 1); len(got) != 0 {
		t.Fatalf("expected non-KV event to be ignored, got %+v", got)
	}
	store.BeginRequest("req-retry-1", "PUT", "k2", t0)
	store.IngestEvent(raft.Event{Timestamp: t0.Add(time.Millisecond), NodeID: "node1", PeerID: "node2", Type: "append_entries_sent", RequestID: "req-retry-1", Attributes: map[string]any{"entry_count": 1}})
	store.IngestEvent(raft.Event{Timestamp: t0.Add(2 * time.Millisecond), NodeID: "node1", PeerID: "node2", Type: "append_entries_sent", RequestID: "req-retry-1", Attributes: map[string]any{"entry_count": 1}})
	store.EndRequest("req-retry-1", 504, "", "timeout", t0.Add(5*time.Millisecond))
	store.IngestEvent(raft.Event{Timestamp: t0.Add(6 * time.Millisecond), NodeID: "node1", PeerID: "node2", Type: "append_entries_sent", RequestID: "req-retry-1", Attributes: map[string]any{"entry_count": 1}})
	retryTrace := store.List("req-retry-1", 1)
	if len(retryTrace) != 1 {
		t.Fatalf("expected 1 retry trace, got %d", len(retryTrace))
	}
	var repSentCount int
	var attempts uint64
	for _, st := range retryTrace[0].Stages {
		if st.Stage == "replication_sent" {
			repSentCount++
			if n, ok := st.Details["attempts"].(uint64); ok {
				attempts = n
			}
		}
	}
	if repSentCount != 1 || attempts != 2 {
		t.Fatalf("expected aggregated replication_sent with 2 attempts before EndRequest, got count=%d attempts=%d stages=%+v", repSentCount, attempts, retryTrace[0].Stages)
	}
}

func TestDashboardInitialReplayAndResume(t *testing.T) {
	bus := raft.NewEventBus(512)
	defer bus.Close()
	for i := 0; i < 450; i++ {
		bus.Emit(raft.Event{Type: "heartbeat_sent"})
	}
	if err := bus.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, cursor string
		want         int
	}{{"first visit", "", 400}, {"reconnect", "10", 440}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel() // Replay is written before the live loop checks cancellation.
			req := httptest.NewRequest("GET", "/events?initial=recent", nil).WithContext(ctx)
			req.Header.Set("Last-Event-ID", tc.cursor)
			response := httptest.NewRecorder()
			ServeSSE(response, req, bus, nil, time.Second)
			if got := strings.Count(response.Body.String(), "event: raft_event"); got != tc.want {
				t.Fatalf("received %d replay frames, want %d", got, tc.want)
			}
		})
	}
}
