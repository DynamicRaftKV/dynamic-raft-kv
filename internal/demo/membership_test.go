package demo

import (
	"bytes"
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
)

func TestMembershipTransitionGuardsAndValidation(t *testing.T) {
	var leaderStatus raft.NodeStatus
	var leaderDiag raft.Diagnostics
	leaderStatus = raft.NodeStatus{
		ID:          "node1",
		Role:        raft.Leader,
		Term:        3,
		LeaderID:    "node1",
		CommitIndex: 10,
		LastApplied: 10,
		Peers: []raft.Peer{
			{ID: "node1", HTTPAddress: "http://n1"},
			{ID: "node2", HTTPAddress: "http://n2"},
			{ID: "node3", HTTPAddress: "http://n3"},
			{ID: "learner1", HTTPAddress: "http://l1", Learner: true},
		},
	}
	leaderDiag = raft.Diagnostics{
		ID:        "node1",
		Term:      3,
		Leader:    true,
		LastIndex: 10,
		Commit:    10,
		Applied:   10,
		PeerProgress: map[string]raft.PeerReplication{
			"learner1": {MatchIndex: 7, NextIndex: 8, Learner: true},
		},
		RetiredIDs: []string{"old-retired"},
	}

	var stateMu sync.RWMutex
	var learnerStatus raft.NodeStatus
	var offline3 bool
	srvHandler := func(id string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			stateMu.RLock()
			off3 := offline3
			ls := leaderStatus
			ld := leaderDiag
			lns := learnerStatus
			stateMu.RUnlock()
			if id == "node3" && off3 {
				http.Error(w, "down", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/cluster/status":
				if id == "node1" {
					_ = json.NewEncoder(w).Encode(ls)
				} else if id == "learner1" {
					_ = json.NewEncoder(w).Encode(lns)
				} else {
					_ = json.NewEncoder(w).Encode(raft.NodeStatus{ID: id, Role: raft.Follower, Term: 3, LeaderID: "node1", Peers: ls.Peers})
				}
			case "/debug/raft":
				_ = json.NewEncoder(w).Encode(ld)
			default:
				http.NotFound(w, r)
			}
		})
	}

	s1 := httptest.NewServer(srvHandler("node1"))
	defer s1.Close()
	s2 := httptest.NewServer(srvHandler("node2"))
	defer s2.Close()
	s3 := httptest.NewServer(srvHandler("node3"))
	defer s3.Close()
	sl := httptest.NewServer(srvHandler("learner1"))
	defer sl.Close()

	peers := []raft.Peer{
		{ID: "node1", HTTPAddress: s1.URL, GRPCAddress: "127.0.0.1:1001"},
		{ID: "node2", HTTPAddress: s2.URL, GRPCAddress: "127.0.0.1:1002"},
		{ID: "node3", HTTPAddress: s3.URL, GRPCAddress: "127.0.0.1:1003"},
		{ID: "learner1", HTTPAddress: sl.URL, GRPCAddress: "127.0.0.1:1004", Learner: true},
		{ID: "old-retired", HTTPAddress: "http://127.0.0.1:1", GRPCAddress: "127.0.0.1:1005", Learner: true},
		{ID: "dead-new", HTTPAddress: "http://127.0.0.1:1", GRPCAddress: "127.0.0.1:1006", Learner: true},
	}
	learnerStatus = raft.NodeStatus{ID: "learner1", Role: raft.Follower, Term: 3, CommitIndex: 10, LastApplied: 7, Peers: leaderStatus.Peers}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := NewClusterConsole(ctx, state.NewStore(), peers, nil, false)

	callTransition := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/demo/api/cluster/membership/transition", strings.NewReader(body))
		req.Host = "127.0.0.1:8080"
		h.ServeHTTP(w, req)
		return w
	}

	// Reject retired identity re-admission.
	if w := callTransition(`{"action":"join","member":"old-retired"}`); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "retired") {
		t.Fatalf("expected retired guard, got %d %s", w.Code, w.Body.String())
	}
	// Reject unreachable target on join.
	if w := callTransition(`{"action":"join","member":"dead-new"}`); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "unreachable") {
		t.Fatalf("expected unreachable join guard, got %d %s", w.Code, w.Body.String())
	}
	// Reject lagging learner promotion.
	if w := callTransition(`{"action":"promote","member":"learner1"}`); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "unsafe promotion") {
		t.Fatalf("expected catch-up promotion guard, got %d %s", w.Code, w.Body.String())
	}
	// Reject voter removal that would drop surviving voters below quorum when node3 is offline.
	stateMu.Lock()
	offline3 = true
	stateMu.Unlock()
	if w := callTransition(`{"action":"remove","member":"node2"}`); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "unsafe removal") {
		t.Fatalf("expected quorum-viability removal guard, got %d %s", w.Code, w.Body.String())
	}
	// Reject overlapping transition when membership_pending=true.
	stateMu.Lock()
	offline3 = false
	leaderStatus.MembershipPending = true
	stateMu.Unlock()
	if w := callTransition(`{"action":"join","member":"dead-new"}`); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "already in progress") {
		t.Fatalf("expected membership_pending guard, got %d %s", w.Code, w.Body.String())
	}
	// Cross-origin mutation must be rejected.
	r := httptest.NewRequest(http.MethodPost, "http://localhost/demo/api/cluster/membership/transition", strings.NewReader(`{"action":"promote","member":"learner1"}`))
	r.Header.Set("Origin", "https://attacker.example")
	r.Header.Set("Sec-Fetch-Site", "cross-site")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-origin transition, got %d", w.Code)
	}
}

type localRaftMemNet struct {
	nodes map[string]*raft.Node
}

type localRaftMemTransport struct {
	net  *localRaftMemNet
	from string
}

func (t localRaftMemTransport) SendAppendEntries(ctx context.Context, p raft.Peer, r raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	if target := t.net.nodes[p.ID]; target != nil {
		return target.AppendEntries(ctx, r)
	}
	return raft.AppendEntriesResponse{}, context.DeadlineExceeded
}
func (t localRaftMemTransport) SendRequestVote(ctx context.Context, p raft.Peer, r raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	if target := t.net.nodes[p.ID]; target != nil {
		return target.RequestVote(ctx, r)
	}
	return raft.RequestVoteResponse{}, context.DeadlineExceeded
}
func (t localRaftMemTransport) SendInstallSnapshot(ctx context.Context, p raft.Peer, r raft.InstallSnapshotRequest) (raft.InstallSnapshotResponse, error) {
	if target := t.net.nodes[p.ID]; target != nil {
		return target.InstallSnapshot(ctx, r)
	}
	return raft.InstallSnapshotResponse{}, context.DeadlineExceeded
}
func (t localRaftMemTransport) JoinCluster(ctx context.Context, p raft.Peer, r raft.JoinClusterRequest) (raft.JoinClusterResponse, error) {
	if target := t.net.nodes[p.ID]; target != nil {
		return target.JoinCluster(ctx, r)
	}
	return raft.JoinClusterResponse{}, context.DeadlineExceeded
}

func TestSafeAdmitAndPromoteTransitionEndToEnd(t *testing.T) {
	dir := t.TempDir()
	net := &localRaftMemNet{nodes: map[string]*raft.Node{}}

	type liveNode struct {
		node *raft.Node
		srv  *httptest.Server
		wal  *storage.WAL
	}
	live := map[string]*liveNode{}

	// First create HTTP servers so peer HTTPAddresses are known before constructing Raft nodes.
	handlers := map[string]*http.Handler{}
	servers := map[string]*httptest.Server{}
	var basePeers []raft.Peer
	for _, id := range []string{"n1", "n2", "n3"} {
		var h http.Handler
		handlers[id] = &h
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if *handlers[id] != nil {
				(*handlers[id]).ServeHTTP(w, r)
			}
		}))
		t.Cleanup(srv.Close)
		servers[id] = srv
		basePeers = append(basePeers, raft.Peer{ID: id, HTTPAddress: srv.URL, GRPCAddress: srv.Listener.Addr().String()})
	}

	var jHandler http.Handler
	jSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if jHandler != nil {
			jHandler.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(jSrv.Close)

	startRealNode := func(id string, joining bool) {
		nodeDir := filepath.Join(dir, id)
		w, err := storage.OpenWAL(nodeDir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		bus := raft.NewEventBus(128)
		t.Cleanup(bus.Close)
		traces := observability.NewTraceStore(32)
		stopT := traces.AttachBus(bus)
		t.Cleanup(stopT)
		n, err := raft.NewNode(raft.Config{
			ID:           id,
			Peers:        basePeers,
			Joining:      joining,
			Storage:      w,
			StateMachine: state.NewStore(),
			Transport:    localRaftMemTransport{net: net, from: id},
			TickInterval: 20 * time.Millisecond,
			Events:       bus,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(n.Stop)
		net.nodes[id] = n
		h := observability.Handler(n, nodeDir, api.NewRaftHandler(n, traces), observability.WithWAL(w), observability.WithEventBus(bus), observability.WithTraceStore(traces))
		if joining {
			jHandler = h
		} else {
			*handlers[id] = h
		}
		live[id] = &liveNode{node: n, wal: w}

	}

	for _, p := range basePeers {
		startRealNode(p.ID, false)
	}
	startRealNode("n4", true)
	for _, l := range live {
		n := l.node
		runCtx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); _ = n.Run(runCtx) }()
		t.Cleanup(func() { cancel(); <-done })
	}
	if err := live["n1"].node.Campaign(context.Background()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !live["n1"].node.IsLeader() {
		time.Sleep(15 * time.Millisecond)
	}
	if !live["n1"].node.IsLeader() {
		t.Fatal("n1 did not become leader")
	}
	if _, err := live["n1"].node.Propose(context.Background(), []byte(`{"op":"PUT","key":"phase3","value":"ok"}`)); err != nil {
		t.Fatal(err)
	}

	allConfigured := append(append([]raft.Peer(nil), basePeers...), raft.Peer{ID: "n4", HTTPAddress: jSrv.URL, GRPCAddress: jSrv.Listener.Addr().String(), Learner: true})
	consoleCtx, consoleCancel := context.WithCancel(context.Background())
	defer consoleCancel()
	console := NewClusterConsole(consoleCtx, state.NewStore(), allConfigured, nil, false)

	req := httptest.NewRequest(http.MethodPost, "/demo/api/cluster/membership/transition", bytes.NewBufferString(`{"action":"admit_and_promote","member":"n4","timeout_ms":10000}`))
	req.Host = "localhost:8080"
	req.Header.Set("X-Request-ID", "phase3-admit-test")
	w := httptest.NewRecorder()
	console.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("admit_and_promote failed: %d %s", w.Code, w.Body.String())
	}
	var resp struct {
		OK     bool              `json:"ok"`
		Status *raft.NodeStatus  `json:"status"`
		Stages []transitionStage `json:"stages"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || !resp.OK || len(resp.Stages) < 4 {
		t.Fatalf("unexpected transition response: %s (%v)", w.Body.String(), err)
	}
	if p, ok := memberInPeerList(resp.Status.Peers, "n4"); !ok || p.Learner {
		t.Fatalf("expected n4 promoted to voter in final status, got %+v", resp.Status.Peers)
	}

	// Safe removal must retire n4 cleanly and leave 3 healthy voters.
	remReq := httptest.NewRequest(http.MethodPost, "/demo/api/cluster/membership/transition", bytes.NewBufferString(`{"action":"remove","member":"n4"}`))
	rw := httptest.NewRecorder()
	remReq.Host = "localhost:8080"
	console.ServeHTTP(rw, remReq)
	if rw.Code != http.StatusOK {
		t.Fatalf("remove failed: %d %s", rw.Code, rw.Body.String())
	}
	if p, ok := memberInPeerList(live["n1"].node.Status().Peers, "n4"); ok {
		t.Fatalf("n4 still present after removal: %+v", p)
	}
}
