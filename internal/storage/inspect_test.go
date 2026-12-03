package storage

import "testing"

func TestWALInspectMetadataAndSyncStats(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir)
	seedWAL(t, w)
	must(t, w.InstallSnapshot(Snapshot{LastIncludedIndex: 2, LastIncludedTerm: 2, Data: []byte(`{"version":1,"data":{"k":"v"}}`), Configuration: []byte(`[]`)}, true))
	must(t, w.Compact(2))

	stats := w.Inspect()
	if stats.MagicHeader != walMagic || stats.FileSizeBytes <= 0 {
		t.Fatalf("unexpected WAL file metadata: %+v", stats)
	}
	if stats.HardState.Term != 3 || stats.HardState.VotedFor != "a" {
		t.Fatalf("unexpected hard state: %+v", stats.HardState)
	}
	if !stats.HasSnapshot || stats.SnapshotBoundaryIndex != 2 || stats.SnapshotBoundaryTerm != 2 {
		t.Fatalf("unexpected snapshot boundary: %+v", stats)
	}
	if stats.ActiveSuffixEntries != 1 || stats.FirstSuffixIndex != 3 || stats.LastSuffixIndex != 3 {
		t.Fatalf("unexpected suffix view: %+v", stats)
	}
	if stats.CompactionsTotal != 1 || stats.SyncCount == 0 || stats.Poisoned || stats.Closed {
		t.Fatalf("unexpected WAL counters: %+v", stats)
	}

	must(t, w.Close())
	closedStats := w.Inspect()
	if !closedStats.Closed {
		t.Fatal("expected Closed=true after Close")
	}
}
