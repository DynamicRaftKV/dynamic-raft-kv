package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPhase5StorageDurabilityMatrix(t *testing.T) {
	t.Run("wal_persistence_and_directory_lock", func(t *testing.T) {
		dir := t.TempDir()
		w := openTestWAL(t, dir)
		must(t, w.SaveHardState(HardState{Term: 5, VotedFor: "node2"}))
		must(t, w.Append([]Entry{
			{Index: 1, Term: 5, Kind: EntryNoop},
			{Index: 2, Term: 5, Kind: EntryCommand, Data: []byte(`{"op":"PUT","key":"k1","value":"v1"}`)},
		}))
		// Exclusive directory lock must reject concurrent second opener.
		if second, err := OpenWAL(dir); !errors.Is(err, ErrLocked) {
			if second != nil {
				_ = second.Close()
			}
			t.Fatalf("expected ErrLocked while active handle open, got err=%v", err)
		}
		must(t, w.Close())

		reopened := openTestWAL(t, dir)
		rec, err := reopened.Recover()
		must(t, err)
		if rec.HardState.Term != 5 || rec.HardState.VotedFor != "node2" || len(rec.Entries) != 2 {
			t.Fatalf("unexpected recovered state: %+v", rec)
		}
	})

	t.Run("partial_writes_trimmed_cleanly", func(t *testing.T) {
		dir := t.TempDir()
		w := openTestWAL(t, dir)
		must(t, w.SaveHardState(HardState{Term: 2, VotedFor: "n1"}))
		must(t, w.Append([]Entry{{Index: 1, Term: 2, Kind: EntryCommand, Data: []byte("durable")}}))
		baselineLen, err := os.Stat(filepath.Join(dir, "raft.wal"))
		must(t, err)
		must(t, w.Append([]Entry{{Index: 2, Term: 2, Kind: EntryCommand, Data: []byte("torn-tail-record")}}))
		must(t, w.Close())

		walPath := filepath.Join(dir, "raft.wal")
		full, err := os.ReadFile(walPath)
		must(t, err)
		// Truncate inside the second record header (6 bytes past baseline) and inside payload.
		for _, cut := range []int64{baselineLen.Size() + 6, int64(len(full) - 4)} {
			subDir := t.TempDir()
			subPath := filepath.Join(subDir, "raft.wal")
			must(t, os.WriteFile(subPath, full[:cut], 0600))
			reopened := openTestWAL(t, subDir)
			rec, err := reopened.Recover()
			must(t, err)
			if len(rec.Entries) != 1 || string(rec.Entries[0].Data) != "durable" {
				t.Fatalf("cut=%d expected 1 intact entry, got %+v", cut, rec.Entries)
			}
			stats := reopened.Inspect()
			if stats.TrimmedTailBytes <= 0 {
				t.Fatalf("cut=%d expected trimmed_tail_bytes > 0, got %+v", cut, stats)
			}
			must(t, reopened.Append([]Entry{{Index: 2, Term: 2, Kind: EntryCommand, Data: []byte("healed-next")}}))
			must(t, reopened.Close())
		}
	})

	t.Run("corruption_detection_across_frames", func(t *testing.T) {
		src := t.TempDir()
		w := openTestWAL(t, src)
		must(t, w.SaveHardState(HardState{Term: 3, VotedFor: "n1"}))
		must(t, w.Append([]Entry{{Index: 1, Term: 3, Kind: EntryCommand, Data: []byte("payload-intact")}}))
		must(t, w.Close())

		raw, err := os.ReadFile(filepath.Join(src, "raft.wal"))
		must(t, err)
		offsets := []int{2, 9, 17, len(raw) - 2}
		for _, off := range offsets {
			dir := t.TempDir()
			bad := bytes.Clone(raw)
			bad[off] ^= 0xff
			p := filepath.Join(dir, "raft.wal")
			must(t, os.WriteFile(p, bad, 0600))
			if handle, err := OpenWAL(dir); !errors.Is(err, ErrCorrupt) {
				if handle != nil {
					_ = handle.Close()
				}
				t.Fatalf("offset %d: expected ErrCorrupt, got %v", off, err)
			}
			after, err := os.ReadFile(p)
			must(t, err)
			if !bytes.Equal(after, bad) {
				t.Fatalf("offset %d: corrupt WAL altered on failed open", off)
			}
		}
	})

	t.Run("snapshot_compaction_and_recovery_with_wal_suffix", func(t *testing.T) {
		dir := t.TempDir()
		w := openTestWAL(t, dir)
		must(t, w.SaveHardState(HardState{Term: 4, VotedFor: "n1"}))
		must(t, w.Append([]Entry{
			{Index: 1, Term: 4, Kind: EntryCommand, Data: []byte(`{"op":"PUT","key":"a","value":"1"}`)},
			{Index: 2, Term: 4, Kind: EntryCommand, Data: []byte(`{"op":"PUT","key":"b","value":"2"}`)},
			{Index: 3, Term: 4, Kind: EntryCommand, Data: []byte(`{"op":"PUT","key":"c","value":"3"}`)},
			{Index: 4, Term: 4, Kind: EntryCommand, Data: []byte(`{"op":"PUT","key":"d","value":"4"}`)},
		}))
		// Add padding records so compaction demonstrably shrinks WAL size.
		for i := uint64(5); i <= 20; i++ {
			must(t, w.Append([]Entry{{Index: i, Term: 4, Kind: EntryCommand, Data: bytes.Repeat([]byte("x"), 512)}}))
		}
		preCompact := w.Inspect()
		snapPayload, _ := json.Marshal(map[string]any{"version": 1, "data": map[string]string{"a": "1", "b": "2", "c": "3", "d": "4"}})
		must(t, w.InstallSnapshot(Snapshot{LastIncludedIndex: 18, LastIncludedTerm: 4, Data: snapPayload, Configuration: []byte(`[]`)}, true))
		must(t, w.Compact(18))

		// Append new post-compaction WAL suffix entries 21..22.
		must(t, w.Append([]Entry{
			{Index: 21, Term: 4, Kind: EntryCommand, Data: []byte(`{"op":"PUT","key":"suffix1","value":"s1"}`)},
			{Index: 22, Term: 4, Kind: EntryCommand, Data: []byte(`{"op":"PUT","key":"suffix2","value":"s2"}`)},
		}))
		postCompact := w.Inspect()
		if postCompact.FileSizeBytes >= preCompact.FileSizeBytes {
			t.Fatalf("expected compaction to shrink WAL: before=%d after=%d", preCompact.FileSizeBytes, postCompact.FileSizeBytes)
		}
		must(t, w.Close())

		// Reopen cleanly from snapshot (index 18) + retained & appended WAL suffix (19..22).
		reopened := openTestWAL(t, dir)
		rec, err := reopened.Recover()
		must(t, err)
		if rec.Snapshot == nil || rec.Snapshot.LastIncludedIndex != 18 || len(rec.Entries) != 4 {
			t.Fatalf("expected snapshot@18 + 4 WAL suffix entries (19..22), got snap=%+v len=%d", rec.Snapshot, len(rec.Entries))
		}
		if rec.Entries[0].Index != 19 || rec.Entries[3].Index != 22 {
			t.Fatalf("unexpected WAL suffix range: %d..%d", rec.Entries[0].Index, rec.Entries[len(rec.Entries)-1].Index)
		}
	})
}
