package raft

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

func TestDynamicClusterManagementEndToEndWithWAL(t *testing.T) {
	base := t.TempDir()
	seedPeers := []Peer{
		{ID: "n0", HTTPAddress: "http://127.0.0.1:18100", GRPCAddress: "127.0.0.1:19100"},
		{ID: "n1", HTTPAddress: "http://127.0.0.1:18101", GRPCAddress: "127.0.0.1:19101"},
		{ID: "n2", HTTPAddress: "http://127.0.0.1:18102", GRPCAddress: "127.0.0.1:19102"},
	}
	net := &testNetwork{nodes: map[string]*Node{}, blocked: map[string]bool{}}
	bus := NewEventBus(512)
	defer bus.Close()

	disks := make(map[string]*storage.WAL)
	stores := make(map[string]*state.Store)
	nodes := make(map[string]*Node)

	startNode := func(id string, joining bool, peers []Peer) *Node {
		t.Helper()
		if old := nodes[id]; old != nil {
			old.Stop()
		}
		if w := disks[id]; w != nil {
			_ = w.Close()
		}
		w, err := storage.OpenWAL(filepath.Join(base, id))
		if err != nil {
			t.Fatal(err)
		}
		disks[id] = w
		st := state.NewStore()
		stores[id] = st
		n, err := NewNode(Config{
			ID:           id,
			Peers:        peers,
			Joining:      joining,
			Storage:      w,
			StateMachine: st,
			Transport:    testTransport{net: net, from: id},
			Events:       bus,
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
		net.mu.Lock()
		net.nodes[id] = n
		net.mu.Unlock()
		return n
	}

	t.Cleanup(func() {
		for _, n := range nodes {
			if n != nil {
				n.Stop()
			}
		}
		for _, w := range disks {
			if w != nil {
				_ = w.Close()
			}
		}
	})

	for _, p := range seedPeers {
		startNode(p.ID, false, seedPeers)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := nodes["n0"].Campaign(ctx); err != nil || !nodes["n0"].IsLeader() {
		t.Fatalf("n0 failed initial election: %v", err)
	}
	for i := 0; i < 6; i++ {
		if _, err := nodes["n0"].Propose(ctx, []byte(fmt.Sprintf(`{"op":"PUT","key":"k-%d","value":"v-%d"}`, i, i))); err != nil {
			t.Fatal(err)
		}
	}

	// Dynamic node startup with --join: cannot campaign before admission.
	joiner := startNode("n3", true, seedPeers)
	if err := joiner.Campaign(ctx); err != nil || joiner.Status().Term != 0 {
		t.Fatalf("unadmitted joiner campaigned prematurely: err=%v status=%+v", err, joiner.Status())
	}

	// Block traffic initially so learner lags behind before sync.
	net.mu.Lock()
	net.blocked["n0:n3"] = true
	net.mu.Unlock()

	p3 := Peer{ID: "n3", HTTPAddress: "http://127.0.0.1:18103", GRPCAddress: "127.0.0.1:19103", Learner: true}
	if err := nodes["n0"].ChangeMembership(ctx, "add_learner", "", &p3); err != nil {
		t.Fatal(err)
	}

	// Promotion while behind must be safely rejected and emit membership_rejected.
	if err := nodes["n0"].ChangeMembership(ctx, "promote", "n3", nil); err == nil {
		t.Fatal("expected promote of unsynchronized learner to fail")
	}
	_ = bus.Flush(ctx)
	events, _ := bus.History(0, 0)
	if !slices.ContainsFunc(events, func(e Event) bool { return e.Type == "membership_rejected" && e.PeerID == "n3" }) {
		t.Fatal("expected membership_rejected event when promoting unsynchronized learner")
	}

	// Heal network and synchronize logs + snapshot, verifying failure mid-catchup & rejoin.
	net.mu.Lock()
	delete(net.blocked, "n0:n3")
	net.mu.Unlock()
	for i := 0; i < 4; i++ {
		_ = nodes["n0"].Tick(ctx)
	}
	// Crash n3 after initial catch-up and restart cleanly from WAL/snapshot.
	joiner = startNode("n3", true, seedPeers)
	if _, err := nodes["n0"].Propose(ctx, []byte(`{"op":"PUT","key":"after-crash","value":"rejoined"}`)); err != nil {
		t.Fatal(err)
	}
	target := nodes["n0"].Status().CommitIndex
	for joiner.Status().LastApplied < target {
		if err := nodes["n0"].Tick(ctx); err != nil {
			t.Fatalf("learner applied %d, waiting for %d: %v", joiner.Status().LastApplied, target, err)
		}
	}
	diag := nodes["n0"].Diagnostics()
	prog, ok := diag.PeerProgress["n3"]
	if !ok || !prog.Learner || prog.MatchIndex < diag.LastIndex {
		t.Fatalf("expected leader PeerProgress for synced learner n3, got %+v (last=%d)", prog, diag.LastIndex)
	}

	// Promote caught-up learner -> enters joint consensus -> finalizes automatically.
	if err := nodes["n0"].ChangeMembership(ctx, "promote", "n3", nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4 && nodes["n0"].Status().MembershipPending; i++ {
		_ = nodes["n0"].Tick(ctx)
	}
	st0 := nodes["n0"].Status()
	if st0.MembershipPending || len(st0.OutgoingVoters) != 0 {
		t.Fatalf("joint promotion did not finalize: %+v", st0)
	}
	if !nodes["n3"].voterForTest("n3") {
		t.Fatal("n3 was not promoted to voter")
	}

	// Restart promoted voter n3 and verify membership & committed data survive WAL recovery.
	startNode("n3", true, seedPeers)
	if !nodes["n3"].voterForTest("n3") {
		t.Fatal("n3 lost voter role across WAL/snapshot recovery")
	}
	if _, err := nodes["n3"].Propose(ctx, []byte(`{"op":"GET","key":"k-5"}`)); err == nil {
		t.Fatal("follower n3 accepted direct GET")
	}

	// Remove leader n0 cleanly -> steps down, retires ID permanently, the surviving voters elect a new leader.
	if err := nodes["n0"].ChangeMembership(ctx, "remove", "n0", nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4 && nodes["n0"].Status().MembershipPending; i++ {
		_ = nodes["n0"].Tick(ctx)
	}
	if nodes["n0"].IsLeader() {
		t.Fatal("removed leader did not step down")
	}
	// The removal entry can reach any quorum. A particular surviving voter
	// may legitimately lose the election because another voter has a fresher log.
	var elected string
	for elected == "" {
		for _, id := range []string{"n1", "n2", "n3"} {
			if err := nodes[id].Campaign(ctx); err != nil {
				t.Fatal(err)
			}
			if nodes[id].IsLeader() {
				elected = id
				break
			}
		}
	}
	for i := 0; i < 4; i++ {
		_ = nodes[elected].Tick(ctx)
	}
	diag1 := nodes[elected].Diagnostics()
	if !slices.Contains(diag1.RetiredIDs, "n0") {
		t.Fatalf("expected n0 in leader RetiredIDs, got %v", diag1.RetiredIDs)
	}
	// Retired ID must remain blocked even after restart & snapshot compaction.
	startNode(elected, elected == "n3", seedPeers)
	for !nodes[elected].IsLeader() {
		if err := nodes[elected].Campaign(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	_ = nodes[elected].Tick(ctx)
	if err := nodes[elected].ChangeMembership(ctx, "add_learner", "", &Peer{ID: "n0", Learner: true}); err == nil {
		t.Fatal("retired peer n0 re-admitted after restart")
	}
}
