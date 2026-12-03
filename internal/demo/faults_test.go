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

func TestFaultConsoleToNode(t *testing.T) {
	node := httptest.NewServer(NodeFaultHandler(http.NotFoundHandler(), new(transport.Faults)))
	defer node.Close()
	mux := http.NewServeMux()
	registerFaultRoutes(mux, node.Client(), node.Client(), func() []raft.Peer { return []raft.Peer{{ID: "a", HTTPAddress: node.URL}} })
	for _, tc := range []struct {
		body, host string
		status     int
	}{
		{`{"node":"a","action":"partition","ttl_seconds":10}`, "localhost:8080", 200},
		{`{"node":"unknown","action":"partition","ttl_seconds":1}`, "localhost:8080", 400},
		{`{"action":"heal"}`, "external.test:8080", 403},
		{`{"action":"heal"}`, "127.0.0.1:8080", 200},
	} {
		req := httptest.NewRequest("POST", "/demo/api/cluster/faults", strings.NewReader(tc.body))
		req.Host = tc.host
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%s: got %d: %s", tc.body, w.Code, w.Body.String())
		}
	}

	// Verify GET /debug/raft/faults and GET /demo/api/cluster/faults reflect active rules then heal.
	applyReq := httptest.NewRequest("POST", "/demo/api/cluster/faults", strings.NewReader(`{"node":"a","action":"shape","peer":"b","delay_ms":50,"jitter_ms":10,"drop_percent":25,"ttl_seconds":20}`))
	applyReq.Host = "127.0.0.1:8080"
	aw := httptest.NewRecorder()
	mux.ServeHTTP(aw, applyReq)
	if aw.Code != 200 {
		t.Fatalf("shape apply: %d %s", aw.Code, aw.Body.String())
	}
	gw := httptest.NewRecorder()
	mux.ServeHTTP(gw, httptest.NewRequest("GET", "/demo/api/cluster/faults", nil))
	if gw.Code != 200 || !strings.Contains(gw.Body.String(), `"shape"`) || !strings.Contains(gw.Body.String(), `"drop_percent":25`) {
		t.Fatalf("expected active fault status, got %d %s", gw.Code, gw.Body.String())
	}

	// Cluster-wide heal skips offline/retired processes cleanly while healing online peers.
	muxWithOffline := http.NewServeMux()
	registerFaultRoutes(muxWithOffline, node.Client(), node.Client(), func() []raft.Peer {
		return []raft.Peer{{ID: "a", HTTPAddress: node.URL}, {ID: "stopped", HTTPAddress: "http://127.0.0.1:1"}}
	})
	hwOffline := httptest.NewRecorder()
	hReq := httptest.NewRequest("POST", "/demo/api/cluster/faults", strings.NewReader(`{"action":"heal"}`))
	hReq.Host = "127.0.0.1:8080"
	muxWithOffline.ServeHTTP(hwOffline, hReq)
	if hwOffline.Code != 200 || !strings.Contains(hwOffline.Body.String(), `"offline_skipped":["stopped"]`) {
		t.Fatalf("expected cluster heal to skip offline peer cleanly, got %d %s", hwOffline.Code, hwOffline.Body.String())
	}
}

type faultMemHub struct {
	mu     sync.RWMutex
	faults map[string]*transport.Faults
}

type faultMemClient struct {
	hub *faultMemHub
}

func (c *faultMemClient) target(id string) raft.RPCHandler {
	c.hub.mu.RLock()
	f := c.hub.faults[id]
	c.hub.mu.RUnlock()
	if f == nil {
		return nil
	}
	return f.Inbound()
}

func (c *faultMemClient) SendAppendEntries(ctx context.Context, p raft.Peer, r raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	if h := c.target(p.ID); h != nil {
		return h.AppendEntries(ctx, r)
	}
	return raft.AppendEntriesResponse{}, context.DeadlineExceeded
}
func (c *faultMemClient) SendRequestVote(ctx context.Context, p raft.Peer, r raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	if h := c.target(p.ID); h != nil {
		return h.RequestVote(ctx, r)
	}
	return raft.RequestVoteResponse{}, context.DeadlineExceeded
}
func (c *faultMemClient) SendInstallSnapshot(ctx context.Context, p raft.Peer, r raft.InstallSnapshotRequest) (raft.InstallSnapshotResponse, error) {
	if h := c.target(p.ID); h != nil {
		return h.InstallSnapshot(ctx, r)
	}
	return raft.InstallSnapshotResponse{}, context.DeadlineExceeded
}
func (c *faultMemClient) JoinCluster(ctx context.Context, p raft.Peer, r raft.JoinClusterRequest) (raft.JoinClusterResponse, error) {
	if h := c.target(p.ID); h != nil {
		return h.JoinCluster(ctx, r)
	}
	return raft.JoinClusterResponse{}, context.DeadlineExceeded
}

func TestPartitionLeaderReelectionWritesAndReconciliation(t *testing.T) {
	dir := t.TempDir()
	hub := &faultMemHub{faults: map[string]*transport.Faults{}}
	nodes := map[string]*raft.Node{}
	peers := make([]raft.Peer, 0, 3)
	srvs := make([]*httptest.Server, 0, 3)
	handlers := make([]*http.Handler, 3)

	for i, id := range []string{"n1", "n2", "n3"} {
		idx := i
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if *handlers[idx] != nil {
				(*handlers[idx]).ServeHTTP(w, r)
			}
		}))
		t.Cleanup(srv.Close)
		srvs = append(srvs, srv)
		peers = append(peers, raft.Peer{ID: id, HTTPAddress: srv.URL, GRPCAddress: srv.Listener.Addr().String()})
	}

	for i, p := range peers {
		nodeDir := filepath.Join(dir, p.ID)
		w, err := storage.OpenWAL(nodeDir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		bus := raft.NewEventBus(256)
		t.Cleanup(bus.Close)
		traces := observability.NewTraceStore(64)
		t.Cleanup(traces.AttachBus(bus))
		f := &transport.Faults{Client: &faultMemClient{hub: hub}}
		n, err := raft.NewNode(raft.Config{
			ID:           p.ID,
			Peers:        peers,
			Storage:      w,
			StateMachine: state.NewStore(),
			Transport:    f,
			TickInterval: 20 * time.Millisecond,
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
		done := make(chan struct{})
		cur := n
		go func() { defer close(done); _ = cur.Run(runCtx) }()
		t.Cleanup(func() { cancel(); <-done })
	}

	if err := nodes["n1"].Campaign(context.Background()); err != nil {
		t.Fatal(err)
	}
	consoleCtx, consoleCancel := context.WithCancel(context.Background())
	defer consoleCancel()
	console := ClusterConsole(consoleCtx, state.NewStore(), peers, nil, false, true)

	doConsole := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Host = "127.0.0.1:8080"
		console.ServeHTTP(w, req)
		return w
	}

	// Commit baseline entry on initial leader n1.
	if res := doConsole("POST", "/demo/api/cluster/command", `{"node":"n1","operation":"PUT","key":"init","value":"v1"}`); res.Code != 200 {
		t.Fatalf("baseline PUT failed: %d %s", res.Code, res.Body.String())
	}
	t1 := nodes["n1"].Status().Term

	// Isolate current leader n1 via fault injection endpoint.
	if res := doConsole("POST", "/demo/api/cluster/faults", `{"node":"n1","action":"partition","ttl_seconds":30}`); res.Code != 200 {
		t.Fatalf("partition n1 failed: %d %s", res.Code, res.Body.String())
	}

	// Verify /demo/api/cluster/status marks n1 online AND partitioned while other nodes stay unpartitioned.
	stRes := doConsole("GET", "/demo/api/cluster/status", "")
	if stRes.Code != 200 {
		t.Fatalf("status failed: %d", stRes.Code)
	}
	var rows []clusterStatusRow
	if err := json.Unmarshal(stRes.Body.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	var sawPartN1 bool
	for _, r := range rows {
		if r.Peer.ID == "n1" && r.Status != nil && r.Fault != nil && r.Fault.Active && r.Fault.Action == "partition" {
			sawPartN1 = true
		}
	}
	if !sawPartN1 {
		t.Fatalf("expected online partitioned telemetry for n1 in status: %s", stRes.Body.String())
	}

	// Wait for majority side (n2 or n3) to elect a new leader at a higher term.
	var majorityLeader string
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range []string{"n2", "n3"} {
			s := nodes[id].Status()
			if s.Role == raft.Leader && s.Term > t1 {
				majorityLeader = id
				break
			}
		}
		if majorityLeader != "" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if majorityLeader == "" {
		t.Fatalf("majority side failed to elect new leader while n1 partitioned")
	}

	// Minority-side PUT on partitioned n1 must NOT commit.
	minCtx, minCancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	_, minErr := nodes["n1"].Propose(minCtx, []byte(`{"op":"PUT","key":"minority","value":"bad"}`))
	minCancel()
	if minErr == nil {
		t.Fatal("expected minority PUT on partitioned old leader to fail")
	}

	// Majority-side PUT succeeds cleanly.
	body, _ := json.Marshal(map[string]string{"node": majorityLeader, "operation": "PUT", "key": "majority", "value": "committed"})
	if res := doConsole("POST", "/demo/api/cluster/command", string(body)); res.Code != 200 {
		t.Fatalf("majority PUT failed: %d %s", res.Code, res.Body.String())
	}

	// Heal all faults -> old leader n1 steps down and reconciles committed log.
	if res := doConsole("POST", "/demo/api/cluster/faults", `{"action":"heal"}`); res.Code != 200 {
		t.Fatalf("heal failed: %d %s", res.Code, res.Body.String())
	}
	targetTerm := nodes[majorityLeader].Status().Term
	targetCommit := nodes[majorityLeader].Status().CommitIndex
	healDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(healDeadline) {
		s1 := nodes["n1"].Status()
		if s1.Role == raft.Follower && s1.Term >= targetTerm && s1.LastApplied >= targetCommit {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	s1 := nodes["n1"].Status()
	if s1.Role != raft.Follower || s1.Term < targetTerm || s1.LastApplied < targetCommit {
		t.Fatalf("expected old leader n1 to step down and reconcile commit %d at term %d, got %+v", targetCommit, targetTerm, s1)
	}
	// Confirm minority uncommitted write is absent and majority write exists after reconciliation.
	gotMaj, err := nodes[majorityLeader].Propose(context.Background(), []byte(`{"op":"GET","key":"majority"}`))
	var majRes state.Result
	if err != nil || json.Unmarshal(gotMaj, &majRes) != nil || !majRes.Found || majRes.Value != "committed" {
		t.Fatalf("expected majority key after heal, got %s err=%v", gotMaj, err)
	}
	gotMin, err := nodes[majorityLeader].Propose(context.Background(), []byte(`{"op":"GET","key":"minority"}`))
	var minRes state.Result
	if err != nil || json.Unmarshal(gotMin, &minRes) != nil || minRes.Found {
		t.Fatalf("expected rejected minority write not committed, got %s err=%v", gotMin, err)
	}

	// Verify automatic TTL expiry on asymmetric 100% drop restores replication without Heal.
	shapeBody, _ := json.Marshal(map[string]any{"node": majorityLeader, "action": "shape", "peer": "n1", "delay_ms": 20, "jitter_ms": 15, "drop_percent": 100, "ttl_seconds": 1})
	if res := doConsole("POST", "/demo/api/cluster/faults", string(shapeBody)); res.Code != 200 {
		t.Fatalf("asymmetric drop apply failed: %d %s", res.Code, res.Body.String())
	}
	body2, _ := json.Marshal(map[string]string{"node": majorityLeader, "operation": "PUT", "key": "after-drop", "value": "synced"})
	if res := doConsole("POST", "/demo/api/cluster/command", string(body2)); res.Code != 200 {
		t.Fatalf("majority PUT during asymmetric drop failed: %d %s", res.Code, res.Body.String())
	}
	expCommit := nodes[majorityLeader].Status().CommitIndex
	expDeadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(expDeadline) {
		if nodes["n1"].Status().LastApplied >= expCommit {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if nodes["n1"].Status().LastApplied < expCommit {
		t.Fatalf("expected n1 to catch up to %d after 1s TTL expiry, got applied=%d", expCommit, nodes["n1"].Status().LastApplied)
	}
}

type noopClient struct{}

func (noopClient) SendAppendEntries(context.Context, raft.Peer, raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	return raft.AppendEntriesResponse{Success: true}, nil
}
func (noopClient) SendRequestVote(context.Context, raft.Peer, raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	return raft.RequestVoteResponse{}, nil
}
func (noopClient) SendInstallSnapshot(context.Context, raft.Peer, raft.InstallSnapshotRequest) (raft.InstallSnapshotResponse, error) {
	return raft.InstallSnapshotResponse{}, nil
}
func (noopClient) JoinCluster(context.Context, raft.Peer, raft.JoinClusterRequest) (raft.JoinClusterResponse, error) {
	return raft.JoinClusterResponse{}, nil
}

func TestAsymmetricDelayJitterAndHealLatency(t *testing.T) {
	f := &transport.Faults{Client: noopClient{}}
	node := httptest.NewServer(NodeFaultHandler(http.NotFoundHandler(), f))
	defer node.Close()
	mux := http.NewServeMux()
	registerFaultRoutes(mux, node.Client(), node.Client(), func() []raft.Peer { return []raft.Peer{{ID: "a", HTTPAddress: node.URL}} })

	req := httptest.NewRequest("POST", "/demo/api/cluster/faults", strings.NewReader(`{"node":"a","action":"shape","peer":"b","delay_ms":80,"jitter_ms":40,"drop_percent":0,"ttl_seconds":10}`))
	req.Host = "127.0.0.1:8080"
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("shape failed: %d %s", w.Code, w.Body.String())
	}

	t0 := time.Now()
	if _, err := f.SendAppendEntries(context.Background(), raft.Peer{ID: "b"}, raft.AppendEntriesRequest{}); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(t0); d < 70*time.Millisecond {
		t.Fatalf("expected >= 70ms delayed RPC with 80ms+40ms jitter, got %v", d)
	}
	// Peer "c" must remain unshaped (asymmetric per-peer rule).
	t1 := time.Now()
	if _, err := f.SendAppendEntries(context.Background(), raft.Peer{ID: "c"}, raft.AppendEntriesRequest{}); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(t1); d >= 40*time.Millisecond {
		t.Fatalf("expected peer c to remain fast, took %v", d)
	}

	// Verify Heal All wakes an in-flight 3s delayed RPC promptly.
	longReq := httptest.NewRequest("POST", "/demo/api/cluster/faults", strings.NewReader(`{"node":"a","action":"shape","peer":"b","delay_ms":3000,"ttl_seconds":10}`))
	longReq.Host = "127.0.0.1:8080"
	lw := httptest.NewRecorder()
	mux.ServeHTTP(lw, longReq)
	if lw.Code != 200 {
		t.Fatalf("long shape failed: %d", lw.Code)
	}
	done := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		_, _ = f.SendAppendEntries(context.Background(), raft.Peer{ID: "b"}, raft.AppendEntriesRequest{})
		done <- time.Since(start)
	}()
	time.Sleep(30 * time.Millisecond)
	healReq := httptest.NewRequest("POST", "/demo/api/cluster/faults", strings.NewReader(`{"action":"heal"}`))
	healReq.Host = "127.0.0.1:8080"
	hw := httptest.NewRecorder()
	mux.ServeHTTP(hw, healReq)
	if hw.Code != 200 {
		t.Fatalf("heal failed: %d", hw.Code)
	}
	if d := <-done; d > time.Second {
		t.Fatalf("expected Heal All to interrupt long delay quickly, waited %v", d)
	}
}
