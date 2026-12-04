package demo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

type storageVerifyCheck struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Passed     bool   `json:"passed"`
	DurationMS int64  `json:"duration_ms"`
	Evidence   string `json:"evidence"`
	Error      string `json:"error,omitempty"`
}

type storageVerifyReport struct {
	TimestampUTC string               `json:"timestamp_utc"`
	Overall      string               `json:"overall"`
	PassedCount  int                  `json:"passed_count"`
	TotalCount   int                  `json:"total_count"`
	DurationMS   int64                `json:"duration_ms"`
	IsolatedTemp bool                 `json:"isolated_temp"`
	Checks       []storageVerifyCheck `json:"checks"`
}

type isolatedMemoryTransport struct{}

func (isolatedMemoryTransport) SendAppendEntries(context.Context, raft.Peer, raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	return raft.AppendEntriesResponse{}, context.DeadlineExceeded
}
func (isolatedMemoryTransport) SendRequestVote(context.Context, raft.Peer, raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	return raft.RequestVoteResponse{}, context.DeadlineExceeded
}
func (isolatedMemoryTransport) SendInstallSnapshot(context.Context, raft.Peer, raft.InstallSnapshotRequest) (raft.InstallSnapshotResponse, error) {
	return raft.InstallSnapshotResponse{}, context.DeadlineExceeded
}
func (isolatedMemoryTransport) JoinCluster(context.Context, raft.Peer, raft.JoinClusterRequest) (raft.JoinClusterResponse, error) {
	return raft.JoinClusterResponse{}, context.DeadlineExceeded
}

func readVerifyStoreKey(sm *state.Store, key string) (state.Result, error) {
	raw, err := sm.Apply([]byte(`{"op":"GET","key":"` + key + `"}`))
	if err != nil {
		return state.Result{}, err
	}
	var res state.Result
	err = json.Unmarshal(raw, &res)
	return res, err
}

func registerStorageVerificationRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /demo/api/cluster/storage/verify", func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil || (host != "127.0.0.1" && host != "localhost") {
			fail(w, 403, errors.New("local console host required"))
			return
		}
		report := runStorageVerificationSuite()
		data, _ := json.Marshal(report)
		status := 200
		if report.Overall != "PASSED" {
			status = 500
		}
		reply(w, status, data)
	})
}

func runStorageVerificationSuite() storageVerifyReport {
	startAll := time.Now()
	root, mkErr := os.MkdirTemp("", "raftkv-phase5-verify-*")
	if mkErr != nil {
		return storageVerifyReport{
			TimestampUTC: time.Now().UTC().Format(time.RFC3339),
			Overall:      "FAILED",
			Checks: []storageVerifyCheck{{
				ID: "setup", Name: "Isolated Temp Workspace", Passed: false, Error: mkErr.Error(),
			}},
		}
	}
	defer os.RemoveAll(root)

	checks := make([]storageVerifyCheck, 0, 9)
	run := func(id, name string, fn func(dir string) (string, error)) {
		t0 := time.Now()
		subDir := filepath.Join(root, id)
		evidence, err := fn(subDir)
		c := storageVerifyCheck{
			ID:         id,
			Name:       name,
			Passed:     err == nil,
			DurationMS: time.Since(t0).Milliseconds(),
			Evidence:   evidence,
		}
		if err != nil {
			c.Error = err.Error()
		}
		checks = append(checks, c)
	}

	run("wal_persistence", "1. WAL Persistence & Exclusive Directory Lock", func(dir string) (string, error) {
		w, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		if err := w.SaveHardState(storage.HardState{Term: 5, VotedFor: "node1"}); err != nil {
			_ = w.Close()
			return "", err
		}
		if err := w.Append([]storage.Entry{{Index: 1, Term: 5, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"k1","value":"v1"}`)}}); err != nil {
			_ = w.Close()
			return "", err
		}
		if w2, lockErr := storage.OpenWAL(dir); !errors.Is(lockErr, storage.ErrLocked) {
			if w2 != nil {
				_ = w2.Close()
			}
			_ = w.Close()
			return "", fmt.Errorf("expected ErrLocked, got %v", lockErr)
		}
		if err := w.Close(); err != nil {
			return "", err
		}
		reopened, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		defer reopened.Close()
		rec, err := reopened.Recover()
		if err != nil {
			return "", err
		}
		if rec.HardState.Term != 5 || len(rec.Entries) != 1 {
			return "", fmt.Errorf("unexpected recovered state: %+v", rec)
		}
		return fmt.Sprintf("Synced Term=5 & 1 entry; second opener blocked with ErrLocked; reopen recovered %d byte(s).", reopened.Inspect().FileSizeBytes), nil
	})

	run("partial_writes", "2. Partial Write Detection & Tail Trimming", func(dir string) (string, error) {
		w, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		if err := w.SaveHardState(storage.HardState{Term: 2, VotedFor: "n1"}); err != nil {
			_ = w.Close()
			return "", err
		}
		if err := w.Append([]storage.Entry{{Index: 1, Term: 2, Kind: storage.EntryCommand, Data: []byte("intact")}}); err != nil {
			_ = w.Close()
			return "", err
		}
		if err := w.Append([]storage.Entry{{Index: 2, Term: 2, Kind: storage.EntryCommand, Data: []byte("torn-tail-record")}}); err != nil {
			_ = w.Close()
			return "", err
		}
		_ = w.Close()
		walPath := filepath.Join(dir, "raft.wal")
		raw, err := os.ReadFile(walPath)
		if err != nil {
			return "", err
		}
		if err := os.WriteFile(walPath, raw[:len(raw)-5], 0600); err != nil {
			return "", err
		}
		healed, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		defer healed.Close()
		rec, err := healed.Recover()
		if err != nil {
			return "", err
		}
		stats := healed.Inspect()
		if len(rec.Entries) != 1 || stats.TrimmedTailBytes <= 0 {
			return "", fmt.Errorf("expected 1 entry & trimmed tail, got entries=%d trimmed=%d", len(rec.Entries), stats.TrimmedTailBytes)
		}
		return fmt.Sprintf("Truncated 5 trailing bytes of incomplete frame -> OpenWAL trimmed %d torn bytes and preserved index 1.", stats.TrimmedTailBytes), nil
	})

	run("corruption_detection", "3. CRC32-C Corruption Detection Without Rewriting", func(dir string) (string, error) {
		w, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		if err := w.SaveHardState(storage.HardState{Term: 1, VotedFor: "n1"}); err != nil {
			_ = w.Close()
			return "", err
		}
		if err := w.Append([]storage.Entry{{Index: 1, Term: 1, Kind: storage.EntryCommand, Data: []byte("checksum-me")}}); err != nil {
			_ = w.Close()
			return "", err
		}
		_ = w.Close()
		walPath := filepath.Join(dir, "raft.wal")
		raw, err := os.ReadFile(walPath)
		if err != nil {
			return "", err
		}
		raw[len(raw)-3] ^= 0xff
		if err := os.WriteFile(walPath, raw, 0600); err != nil {
			return "", err
		}
		bad, err := storage.OpenWAL(dir)
		if !errors.Is(err, storage.ErrCorrupt) {
			if bad != nil {
				_ = bad.Close()
			}
			return "", fmt.Errorf("expected ErrCorrupt, got %v", err)
		}
		after, err := os.ReadFile(walPath)
		if err != nil || !bytes.Equal(after, raw) {
			return "", errors.New("corrupt WAL file was altered or lost")
		}
		return "Flipped payload byte rejected with ErrCorrupt; corrupt WAL file left untouched.", nil
	})

	run("snapshot_creation", "4. Raft Snapshot Creation from Applied KV State", func(dir string) (string, error) {
		w, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		defer w.Close()
		n, err := raft.NewNode(raft.Config{
			ID:           "n1",
			Peers:        []raft.Peer{{ID: "n1"}},
			Storage:      w,
			StateMachine: state.NewStore(),
			Transport:    isolatedMemoryTransport{},
		})
		if err != nil {
			return "", err
		}
		defer n.Stop()
		if err := n.Campaign(context.Background()); err != nil {
			return "", err
		}
		for i := 1; i <= 3; i++ {
			payload := fmt.Sprintf(`{"op":"PUT","key":"k%d","value":"v%d"}`, i, i)
			if _, err := n.Propose(context.Background(), []byte(payload)); err != nil {
				return "", err
			}
		}
		if err := n.TakeSnapshot(); err != nil {
			return "", err
		}
		snap := n.InspectSnapshot()
		if !snap.HasSnapshot || snap.KeyCount != 3 || snap.LastIncludedIndex < 4 {
			return "", fmt.Errorf("unexpected snapshot inspection: %+v", snap)
		}
		return fmt.Sprintf("Created snapshot at index %d (term %d, %d keys, %d bytes).", snap.LastIncludedIndex, snap.LastIncludedTerm, snap.KeyCount, snap.DataBytes), nil
	})

	run("snapshot_installation", "5. Chunked Follower Snapshot Installation", func(dir string) (string, error) {
		w, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		defer w.Close()
		sm := state.NewStore()
		n, err := raft.NewNode(raft.Config{
			ID:           "n2",
			Peers:        []raft.Peer{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}},
			Storage:      w,
			StateMachine: sm,
			Transport:    isolatedMemoryTransport{},
		})
		if err != nil {
			return "", err
		}
		defer n.Stop()
		snapPayload := []byte(`{"version":1,"data":{"restored":"yes","epoch":"5"}}`)
		cfg, _ := json.Marshal(struct {
			Version int         `json:"version"`
			Peers   []raft.Peer `json:"peers"`
		}{1, []raft.Peer{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}})
		split := len(snapPayload) / 2
		r1, err := n.InstallSnapshot(context.Background(), raft.InstallSnapshotRequest{
			Term: 2, LeaderID: "n1", Offset: 0, Done: false,
			Snapshot: storage.Snapshot{LastIncludedIndex: 10, LastIncludedTerm: 2, Configuration: cfg, Data: snapPayload[:split]},
		})
		if err != nil || !r1.Accepted {
			return "", fmt.Errorf("chunk 1 failed: resp=%+v err=%v", r1, err)
		}
		r2, err := n.InstallSnapshot(context.Background(), raft.InstallSnapshotRequest{
			Term: 2, LeaderID: "n1", Offset: uint64(split), Done: true,
			Snapshot: storage.Snapshot{LastIncludedIndex: 10, LastIncludedTerm: 2, Configuration: cfg, Data: snapPayload[split:]},
		})
		if err != nil || !r2.Accepted {
			return "", fmt.Errorf("chunk 2 failed: resp=%+v err=%v", r2, err)
		}
		got, err := readVerifyStoreKey(sm, "restored")
		if err != nil || !got.Found || got.Value != "yes" {
			return "", fmt.Errorf("restored key check failed: %+v err=%v", got, err)
		}
		return fmt.Sprintf("Installed 2-chunk snapshot through index 10 (%d keys restored atomically).", n.InspectSnapshot().KeyCount), nil
	})

	run("wal_compaction", "6. Atomic WAL Compaction & Space Reclamation", func(dir string) (string, error) {
		w, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		defer w.Close()
		if err := w.SaveHardState(storage.HardState{Term: 2, VotedFor: "n1"}); err != nil {
			return "", err
		}
		pad := bytes.Repeat([]byte("a"), 512)
		for i := uint64(1); i <= 16; i++ {
			if err := w.Append([]storage.Entry{{Index: i, Term: 2, Kind: storage.EntryCommand, Data: pad}}); err != nil {
				return "", err
			}
		}
		before := w.Inspect().FileSizeBytes
		if err := w.InstallSnapshot(storage.Snapshot{LastIncludedIndex: 14, LastIncludedTerm: 2, Data: []byte(`{"version":1,"data":{"ok":"1"}}`), Configuration: []byte(`[]`)}, true); err != nil {
			return "", err
		}
		if err := w.Compact(14); err != nil {
			return "", err
		}
		after := w.Inspect()
		if after.FileSizeBytes >= before || after.CompactionsTotal != 1 {
			return "", fmt.Errorf("expected compaction reduction: before=%d after=%d compactions=%d", before, after.FileSizeBytes, after.CompactionsTotal)
		}
		return fmt.Sprintf("Compacted through index 14: WAL shrunk %d -> %d bytes (retained suffix 15..16).", before, after.FileSizeBytes), nil
	})

	run("crash_recovery", "7. Sudden Reopen Crash Recovery", func(dir string) (string, error) {
		w, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		if err := w.SaveHardState(storage.HardState{Term: 6, VotedFor: "n1"}); err != nil {
			_ = w.Close()
			return "", err
		}
		if err := w.Append([]storage.Entry{{Index: 1, Term: 6, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"crash","value":"safe"}`)}}); err != nil {
			_ = w.Close()
			return "", err
		}
		_ = w.Close()
		w2, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		defer w2.Close()
		rec, err := w2.Recover()
		if err != nil || rec.HardState.Term != 6 || len(rec.Entries) != 1 {
			return "", fmt.Errorf("recovery mismatch: %+v err=%v", rec, err)
		}
		return fmt.Sprintf("Recovered HardState Term=%d VotedFor=%s and %d durable entry cleanly.", rec.HardState.Term, rec.HardState.VotedFor, len(rec.Entries)), nil
	})

	run("snapshot_plus_wal_recovery", "8. Combined Snapshot + WAL Suffix Recovery", func(dir string) (string, error) {
		w, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		n, err := raft.NewNode(raft.Config{
			ID:           "n1",
			Peers:        []raft.Peer{{ID: "n1"}},
			Storage:      w,
			StateMachine: state.NewStore(),
			Transport:    isolatedMemoryTransport{},
		})
		if err != nil {
			_ = w.Close()
			return "", err
		}
		_ = n.Campaign(context.Background())
		_, _ = n.Propose(context.Background(), []byte(`{"op":"PUT","key":"snap","value":"1"}`))
		_ = n.TakeSnapshot()
		_, _ = n.Propose(context.Background(), []byte(`{"op":"PUT","key":"suffix","value":"2"}`))
		snapBase := n.InspectSnapshot().LastIncludedIndex
		n.Stop()
		_ = w.Close()

		w2, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		defer w2.Close()
		sm2 := state.NewStore()
		n2, err := raft.NewNode(raft.Config{
			ID:           "n1",
			Peers:        []raft.Peer{{ID: "n1"}},
			Storage:      w2,
			StateMachine: sm2,
			Transport:    isolatedMemoryTransport{},
		})
		if err != nil {
			return "", err
		}
		defer n2.Stop()
		lv := n2.InspectLog(0, 10)
		gotSnap, err := readVerifyStoreKey(sm2, "snap")
		if err != nil || lv.BaseIndex != snapBase || len(lv.Entries) < 1 || !gotSnap.Found {
			return "", fmt.Errorf("expected base=%d + WAL suffix, got %+v err=%v", snapBase, lv, err)
		}
		return fmt.Sprintf("Restored snapshot boundary@%d + %d uncompacted WAL suffix entry across restart.", lv.BaseIndex, len(lv.Entries)), nil
	})

	run("committed_vs_uncommitted", "9. Committed vs Uncommitted Entry Isolation", func(dir string) (string, error) {
		peers := []raft.Peer{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}
		w, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		n, err := raft.NewNode(raft.Config{
			ID:           "n1",
			Peers:        peers,
			Storage:      w,
			StateMachine: state.NewStore(),
			Transport:    isolatedMemoryTransport{},
		})
		if err != nil {
			_ = w.Close()
			return "", err
		}
		_, err = n.AppendEntries(context.Background(), raft.AppendEntriesRequest{
			Term: 2, LeaderID: "n2", PrevLogIndex: 0, PrevLogTerm: 0,
			Entries: []storage.Entry{
				{Index: 1, Term: 2, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"committed","value":"yes"}`)},
				{Index: 2, Term: 2, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"uncommitted-ghost","value":"no"}`)},
			},
			LeaderCommit: 1,
		})
		if err != nil {
			n.Stop()
			_ = w.Close()
			return "", err
		}
		n.Stop()
		_ = w.Close()

		w2, err := storage.OpenWAL(dir)
		if err != nil {
			return "", err
		}
		defer w2.Close()
		sm2 := state.NewStore()
		n2, err := raft.NewNode(raft.Config{
			ID:           "n1",
			Peers:        peers,
			Storage:      w2,
			StateMachine: sm2,
			Transport:    isolatedMemoryTransport{},
		})
		if err != nil {
			return "", err
		}
		defer n2.Stop()
		// Replicate replacement term-3 entry at index 2 and commit.
		_, err = n2.AppendEntries(context.Background(), raft.AppendEntriesRequest{
			Term: 3, LeaderID: "n3", PrevLogIndex: 1, PrevLogTerm: 2,
			Entries: []storage.Entry{
				{Index: 2, Term: 3, Kind: storage.EntryCommand, Data: []byte(`{"op":"PUT","key":"real","value":"ok"}`)},
			},
			LeaderCommit: 2,
		})
		if err != nil {
			return "", err
		}
		ghost, err := readVerifyStoreKey(sm2, "uncommitted-ghost")
		if err != nil {
			return "", err
		}
		realVal, err := readVerifyStoreKey(sm2, "real")
		if err != nil {
			return "", err
		}
		if ghost.Found || !realVal.Found || realVal.Value != "ok" {
			return "", fmt.Errorf("uncommitted isolation failed: ghost=%+v real=%+v", ghost, realVal)
		}
		return "Confirmed uncommitted ghost key never applied across restart and was overwritten by higher-term leader commit.", nil
	})

	passed := 0
	for _, c := range checks {
		if c.Passed {
			passed++
		}
	}
	overall := "PASSED"
	if passed != len(checks) {
		overall = "FAILED"
	}
	return storageVerifyReport{
		TimestampUTC: time.Now().UTC().Format(time.RFC3339),
		Overall:      overall,
		PassedCount:  passed,
		TotalCount:   len(checks),
		DurationMS:   time.Since(startAll).Milliseconds(),
		IsolatedTemp: true,
		Checks:       checks,
	}
}
