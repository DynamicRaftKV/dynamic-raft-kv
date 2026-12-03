package raft

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

func getStoreKey(sm *state.Store, key string) (state.Result, error) {
	raw, err := sm.Apply([]byte(`{"op":"GET","key":"` + key + `"}`))
	if err != nil {
		return state.Result{}, err
	}
	var res state.Result
	err = json.Unmarshal(raw, &res)
	return res, err
}

func TestPhase5SnapshotPlusWALAndCommittedVsUncommittedRecovery(t *testing.T) {
	t.Run("snapshot_plus_wal_suffix_recovery", func(t *testing.T) {
		dir := t.TempDir()
		nodeDir := filepath.Join(dir, "n1")
		peers := []Peer{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}
		net := &testNetwork{nodes: map[string]*Node{}, blocked: map[string]bool{}}

		w1, err := storage.OpenWAL(nodeDir)
		if err != nil {
			t.Fatal(err)
		}
		sm1 := state.NewStore()
		n1, err := NewNode(Config{
			ID:              "n1",
			Peers:           peers,
			Storage:         w1,
			StateMachine:    sm1,
			Transport:       testTransport{net: net, from: "n1"},
			SnapshotEntries: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := w1.SaveHardState(storage.HardState{Term: 2, VotedFor: "n2"}); err != nil {
			t.Fatal(err)
		}
		// Reopen cleanly so n1 sees saved HardState Term 2 or drive via AppendEntries at Term 2.
		n1.Stop()
		_ = w1.Close()

		w1, err = storage.OpenWAL(nodeDir)
		if err != nil {
			t.Fatal(err)
		}
		sm1 = state.NewStore()
		n1, err = NewNode(Config{
			ID:              "n1",
			Peers:           peers,
			Storage:         w1,
			StateMachine:    sm1,
			Transport:       testTransport{net: net, from: "n1"},
			SnapshotEntries: 2,
		})
		if err != nil {
			t.Fatal(err)
		}

		// Replicate and commit entries 1..2 (plus uncommitted entry 3).
		_, err = n1.AppendEntries(context.Background(), AppendEntriesRequest{
			Term:         2,
			LeaderID:     "n2",
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries: []storage.Entry{
				{Index: 1, Term: 2, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"snap-k","value":"snap-v"}`)},
				{Index: 2, Term: 2, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"wal-k","value":"committed-v"}`)},
				{Index: 3, Term: 2, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"later-k","value":"pending-commit"}`)},
			},
			LeaderCommit: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := n1.TakeSnapshot(); err != nil {
			t.Fatal(err)
		}
		// Append entry 4 uncommitted after compaction boundary (index 2).
		_, err = n1.AppendEntries(context.Background(), AppendEntriesRequest{
			Term:         2,
			LeaderID:     "n2",
			PrevLogIndex: 3,
			PrevLogTerm:  2,
			Entries: []storage.Entry{
				{Index: 4, Term: 2, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"uncommitted-ghost","value":"must-not-leak"}`)},
			},
			LeaderCommit: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		n1.Stop()
		_ = w1.Close()

		// Reopen from disk: snapshot restores through index 2; WAL suffix recovers indices 3..4 as uncommitted on startup.
		w2, err := storage.OpenWAL(nodeDir)
		if err != nil {
			t.Fatal(err)
		}
		defer w2.Close()
		sm2 := state.NewStore()
		n2, err := NewNode(Config{
			ID:           "n1",
			Peers:        peers,
			Storage:      w2,
			StateMachine: sm2,
			Transport:    testTransport{net: net, from: "n1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer n2.Stop()

		if s := n2.Status(); s.CommitIndex != 2 || s.LastApplied != 2 {
			t.Fatalf("expected snapshot-only startup commit/applied=2/2, got %+v", s)
		}
		if res, err := getStoreKey(sm2, "snap-k"); err != nil || !res.Found || res.Value != "snap-v" {
			t.Fatalf("snapshot state lost across restart: %+v err=%v", res, err)
		}
		if res, err := getStoreKey(sm2, "later-k"); err != nil || res.Found {
			t.Fatalf("uncommitted entry 3 applied before commit: %+v", res)
		}

		// Stale uncommitted entry 4 at term 2 is overwritten when new term-3 leader replaces suffix index 4.
		_, err = n2.AppendEntries(context.Background(), AppendEntriesRequest{
			Term:         3,
			LeaderID:     "n3",
			PrevLogIndex: 3,
			PrevLogTerm:  2,
			Entries: []storage.Entry{
				{Index: 4, Term: 3, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"reconciled-k","value":"real-v"}`)},
			},
			LeaderCommit: 4,
		})
		if err != nil {
			t.Fatal(err)
		}
		if s := n2.Status(); s.CommitIndex != 4 || s.LastApplied != 4 {
			t.Fatalf("expected reconciled commit/applied=4/4, got %+v", s)
		}
		if res, err := getStoreKey(sm2, "uncommitted-ghost"); err != nil || res.Found {
			t.Fatalf("conflicting uncommitted entry leaked into state machine: %+v", res)
		}
		if res, err := getStoreKey(sm2, "reconciled-k"); err != nil || !res.Found || res.Value != "real-v" {
			t.Fatalf("expected reconciled WAL suffix key, got %+v err=%v", res, err)
		}
		logView := n2.InspectLog(0, 10)
		if logView.BaseIndex != 2 || logView.LastIndex != 4 || len(logView.Entries) != 2 {
			t.Fatalf("unexpected log inspection after snapshot+WAL recovery: %+v", logView)
		}
	})

	t.Run("lagging_restarted_follower_installs_snapshot_and_restarts_cleanly", func(t *testing.T) {
		dir := t.TempDir()
		peers := []Peer{{ID: "a"}, {ID: "b"}, {ID: "c"}}
		net := &testNetwork{nodes: map[string]*Node{}, blocked: map[string]bool{}}
		wals := map[string]*storage.WAL{}
		stores := map[string]*state.Store{}

		startNode := func(id string, nodeDir string) *Node {
			w, err := storage.OpenWAL(nodeDir)
			if err != nil {
				t.Fatal(err)
			}
			wals[id] = w
			sm := state.NewStore()
			stores[id] = sm
			n, err := NewNode(Config{
				ID:               id,
				Peers:            peers,
				Storage:          w,
				StateMachine:     sm,
				Transport:        testTransport{net: net, from: id},
				SnapshotEntries:  2,
				TickInterval:     20 * time.Millisecond,
				ElectionMinTicks: 5,
				ElectionMaxTicks: 10,
			})
			if err != nil {
				t.Fatal(err)
			}
			net.mu.Lock()
			net.nodes[id] = n
			net.mu.Unlock()
			return n
		}

		na := startNode("a", filepath.Join(dir, "a"))
		nb := startNode("b", filepath.Join(dir, "b"))
		nc := startNode("c", filepath.Join(dir, "c"))
		ctx, cancel := context.WithCancel(context.Background())
		defer func() {
			cancel()
			na.Stop()
			nb.Stop()
			nc.Stop()
			for _, w := range wals {
				_ = w.Close()
			}
		}()
		go na.Run(ctx)
		go nb.Run(ctx)
		go nc.Run(ctx)

		if err := na.Campaign(context.Background()); err != nil {
			t.Fatal(err)
		}
		for _, kv := range [][2]string{{"p1", "1"}, {"p2", "2"}, {"p3", "3"}, {"p4", "4"}} {
			raw, _ := json.Marshal(map[string]string{"op": "PUT", "key": kv[0], "value": kv[1]})
			if _, err := na.Propose(context.Background(), raw); err != nil {
				t.Fatal(err)
			}
		}
		if err := na.TakeSnapshot(); err != nil {
			t.Fatal(err)
		}

		// Replace node "c" with a fresh disk directory so leader must stream InstallSnapshot.
		nc.Stop()
		_ = wals["c"].Close()
		freshDir := filepath.Join(dir, "c-fresh")
		nc = startNode("c", freshDir)
		go nc.Run(ctx)

		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if nc.InspectSnapshot().HasSnapshot && nc.Status().LastApplied >= na.Status().CommitIndex {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !nc.InspectSnapshot().HasSnapshot || nc.Status().LastApplied < na.Status().CommitIndex {
			t.Fatalf("expected lagging node c to install snapshot and catch up to %d, got snap=%+v status=%+v", na.Status().CommitIndex, nc.InspectSnapshot(), nc.Status())
		}
		snapIdx := nc.InspectSnapshot().LastIncludedIndex

		// Reopen node "c" a second time from the installed snapshot WAL to prove durability.
		nc.Stop()
		_ = wals["c"].Close()
		reopenW, err := storage.OpenWAL(freshDir)
		if err != nil {
			t.Fatal(err)
		}
		wals["c"] = reopenW
		reopenSM := state.NewStore()
		nc, err = NewNode(Config{
			ID:           "c",
			Peers:        peers,
			Storage:      reopenW,
			StateMachine: reopenSM,
			Transport:    testTransport{net: net, from: "c"},
		})
		if err != nil {
			t.Fatal(err)
		}
		net.mu.Lock()
		net.nodes["c"] = nc
		net.mu.Unlock()
		if !nc.InspectSnapshot().HasSnapshot || nc.InspectSnapshot().LastIncludedIndex != snapIdx {
			t.Fatalf("expected reopened installed snapshot@%d, got %+v", snapIdx, nc.InspectSnapshot())
		}
		if res, err := getStoreKey(reopenSM, "p4"); err != nil || !res.Found || res.Value != "4" {
			t.Fatalf("expected p4=4 recovered from installed snapshot, got %+v err=%v", res, err)
		}
	})
}
