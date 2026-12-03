package raft

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

func TestEventBusMonotonicReplayGapAndDropAccounting(t *testing.T) {
	bus := NewEventBus(4)
	defer bus.Close()

	for i := 0; i < 10; i++ {
		bus.Emit(Event{NodeID: "n1", Type: "test_ev", Category: "lifecycle", Term: uint64(i + 1)})
	}
	if err := bus.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	stats := bus.Stats()
	if stats.Emitted != 10 || stats.Buffered != 4 || stats.OldestID != 7 || stats.NewestID != 10 || stats.RingEvicted != 6 {
		t.Fatalf("unexpected ring stats: %+v", stats)
	}

	// Reconnect from ID 2 (already evicted): gap must be reported accurately.
	replay, gap, evictedBefore, sub := bus.Subscribe(2, 2)
	defer sub.Cancel()
	if !gap || evictedBefore != 4 {
		t.Fatalf("expected gap=true evictedBefore=4, got gap=%v evictedBefore=%d", gap, evictedBefore)
	}
	if len(replay) != 4 || replay[0].ID != 7 || replay[3].ID != 10 {
		t.Fatalf("unexpected replay slice: %+v", replay)
	}

	// Reconnect from ID 8 (inside buffer): no gap, returns 9 and 10.
	replay2, gap2, _, sub2 := bus.Subscribe(8, 16)
	defer sub2.Cancel()
	if gap2 || len(replay2) != 2 || replay2[0].ID != 9 || replay2[1].ID != 10 {
		t.Fatalf("unexpected partial replay: gap=%v replay=%+v", gap2, replay2)
	}

	// Slow subscriber with buffer=2 must drop overflow without blocking fast subscriber.
	for i := 0; i < 6; i++ {
		bus.Emit(Event{NodeID: "n1", Type: "burst", Category: "replication"})
	}
	if err := bus.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sub.Dropped.Load() == 0 {
		t.Fatal("expected slow subscriber drop accounting")
	}
	if sub2.Dropped.Load() != 0 {
		t.Fatalf("fast subscriber unexpectedly dropped %d events", sub2.Dropped.Load())
	}
	if bus.Stats().SubscriberDropped == 0 {
		t.Fatal("expected bus subscriber_dropped_total > 0")
	}
}

func TestNodeEmitsRealStructuredEventsAndTimings(t *testing.T) {
	bus := NewEventBus(2048)
	defer bus.Close()

	dir := t.TempDir()
	disk, err := storage.OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()

	n, err := NewNode(Config{
		ID:              "n1",
		Peers:           []Peer{{ID: "n1"}},
		Storage:         disk,
		StateMachine:    state.NewStore(),
		Transport:       testTransport{},
		SnapshotEntries: 2,
		Events:          bus,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()

	if err := n.Campaign(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx := WithRequestID(context.Background(), "req-trace-1")
	if _, err := n.Propose(ctx, []byte(`{"op":"PUT","key":"k1","value":"secret-val"}`)); err != nil {
		t.Fatal(err)
	}
	if err := bus.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	events, stats := bus.History(0, 0)
	if stats.Emitted == 0 || len(events) == 0 {
		t.Fatal("expected real events emitted")
	}
	seen := map[string]bool{}
	var prevID uint64
	var sawReqID bool
	for _, ev := range events {
		if ev.ID <= prevID {
			t.Fatalf("non-monotonic ID %d after %d", ev.ID, prevID)
		}
		prevID = ev.ID
		seen[ev.Type] = true
		if ev.RequestID == "req-trace-1" {
			sawReqID = true
		}
		if strings.Contains(ev.Error, "secret-val") {
			t.Fatal("client value leaked")
		}
	}
	for _, want := range []string{
		"node_recovered",
		"election_started",
		"term_changed",
		"wal_hard_state_saved",
		"leader_elected",
		"wal_entries_appended",
		"log_appended",
		"proposal_accepted",
		"commit_advanced",
		"request_committed",
		"entry_applied",
		"wal_snapshot_installed",
		"wal_compacted",
		"snapshot_created",
	} {
		if !seen[want] {
			t.Fatalf("missing expected real event type %q (seen: %v)", want, seen)
		}
	}
	if !sawReqID {
		t.Fatal("expected request_id propagation on events")
	}

	d := n.Diagnostics()
	if d.WALHardState.Count == 0 || d.WALAppend.Count == 0 || d.CommitLatency.Count == 0 || d.ElectionDuration.Count == 0 || d.SnapshotDuration.Count == 0 {
		t.Fatalf("expected real timing metrics populated: %+v", d)
	}

	snap := n.InspectSnapshot()
	if !snap.HasSnapshot || snap.LastIncludedIndex != 2 || snap.KeyCount != 1 {
		t.Fatalf("unexpected snapshot inspection: %+v", snap)
	}

	// Propose another command so log contains both snapshot boundary and suffix.
	if _, err := n.Propose(context.Background(), []byte(`{"op":"DELETE","key":"k1"}`)); err != nil {
		t.Fatal(err)
	}
	logView := n.InspectLog(0, 10)
	if logView.LastIndex != 3 || logView.CommitIndex != 3 || logView.LastApplied != 3 || len(logView.Entries) != 1 {
		t.Fatalf("unexpected log inspection: %+v", logView)
	}
	if logView.Entries[0].Operation != "DELETE" || logView.Entries[0].Key != "k1" || !logView.Entries[0].Committed || !logView.Entries[0].Applied {
		t.Fatalf("unexpected summarized log entry: %+v", logView.Entries[0])
	}
}

func TestEventBusNonBlockingOnFullIngest(t *testing.T) {
	// Verify Emit never blocks even under burst load before dispatcher catches up.
	bus := NewEventBus(16)
	defer bus.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 5000; i++ {
			bus.Emit(Event{NodeID: "n1", Type: "burst", Category: "rpc"})
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Emit blocked on saturated bus")
	}
}

func TestEventBusConcurrentSubscribeCancelClose(t *testing.T) {
	for iter := 0; iter < 5; iter++ {
		bus := NewEventBus(64)
		var wg sync.WaitGroup
		stopEmit := make(chan struct{})
		for g := 0; g < 3; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stopEmit:
						return
					default:
						bus.Emit(Event{NodeID: "n1", Type: "tick", Category: "rpc"})
					}
				}
			}()
		}
		var subWG sync.WaitGroup
		for s := 0; s < 6; s++ {
			subWG.Add(1)
			go func() {
				defer subWG.Done()
				for k := 0; k < 25; k++ {
					_, _, _, sub := bus.Subscribe(0, 8)
					drainDone := make(chan struct{})
					go func() {
						defer close(drainDone)
						for range sub.Events {
						}
					}()
					sub.Cancel()
					<-drainDone
				}
			}()
		}
		subWG.Wait()
		close(stopEmit)
		wg.Wait()
		bus.Close()
	}
}
