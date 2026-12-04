package raft

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

func TestPhase6VerificationSuitePassesAndProducesReports(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	report := RunVerificationSuite(ctx, VerificationConfig{
		Seed:        20261204,
		Rounds:      16,
		DropRatePct: 15,
	})
	if report.Overall != "PASSED" || report.FailedCount != 0 || report.TotalCount != 13 {
		t.Fatalf("verification suite failed: overall=%s passed=%d/%d checks=%+v", report.Overall, report.PassedCount, report.TotalCount, report.Checks)
	}
	for inv, ok := range report.Invariants {
		if !ok {
			t.Fatalf("invariant %q did not pass", inv)
		}
	}
	if !report.Invariants["leader_append_only"] {
		t.Fatal("leader_append_only invariant missing")
	}
	if report.Simulation.TicksExecuted == 0 || report.Simulation.SafetyChecksRun == 0 {
		t.Fatalf("unexpected simulation telemetry: %+v", report.Simulation)
	}

	rawJSON, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal JSON report: %v", err)
	}
	var decoded VerificationReport
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("unmarshal JSON report: %v", err)
	}
	if decoded.TotalCount != 13 || decoded.Seed != 20261204 {
		t.Fatalf("unexpected decoded JSON report: %+v", decoded)
	}

	md := report.FormatMarkdown()
	for _, want := range []string{
		"# Dynamic Raft KV — Phase 6 Verification Report",
		"**PASSED**",
		"`election_safety`",
		"`leader_append_only`",
		"`log_matching`",
		"`leader_completeness`",
		"`state_machine_safety`",
		"Deterministic Fault Simulation",
	} {
		if !strings.Contains(md, want) {
			t.Fatalf("markdown report missing %q:\n%s", want, md)
		}
	}
}

func TestPhase6VerificationDeterminismAcrossSeeds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	cfg := VerificationConfig{Seed: 777, Rounds: 10, DropRatePct: 15}
	a := RunVerificationSuite(ctx, cfg)
	b := RunVerificationSuite(ctx, cfg)
	if a.Overall != "PASSED" || b.Overall != "PASSED" {
		t.Fatalf("expected both runs to pass: a=%s checks=%+v b=%s checks=%+v", a.Overall, a.Checks, b.Overall, b.Checks)
	}
	if a.Simulation.Seed != b.Simulation.Seed ||
		a.Simulation.Rounds != b.Simulation.Rounds ||
		a.Simulation.PartitionsInjected != b.Simulation.PartitionsInjected ||
		a.Simulation.TicksExecuted == 0 ||
		b.Simulation.TicksExecuted == 0 {
		t.Fatalf("non-deterministic simulation summary: a=%+v b=%+v", a.Simulation, b.Simulation)
	}

	for _, seed := range []int64{11, 29, 97} {
		rep := RunVerificationSuite(ctx, VerificationConfig{Seed: seed, Rounds: 12, DropRatePct: 20})
		if rep.Overall != "PASSED" {
			t.Fatalf("seed %d failed: %+v", seed, rep.Checks)
		}
	}
}

func TestPhase6SafetyInvariantCheckersCatchViolations(t *testing.T) {
	// 1. Election safety violation: two leaders claiming same term.
	err := CheckElectionSafety([]NodeSafetyView{
		{ID: "n1", Role: Leader, Term: 4},
		{ID: "n2", Role: Leader, Term: 4},
	}, map[uint64]string{})
	if err == nil {
		t.Fatal("expected election safety error for dual leaders")
	}

	// 2. Log matching violation: index 2 matches term 1 while index 1 differs.
	err = CheckLogMatching([]NodeSafetyView{
		{ID: "n1", BaseIndex: 0, LastIndex: 2, Entries: []storage.Entry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Kind: storage.EntryCommand, Data: []byte("a")},
			{Index: 2, Term: 2, Kind: storage.EntryCommand, Data: []byte("same")},
		}},
		{ID: "n2", BaseIndex: 0, LastIndex: 2, Entries: []storage.Entry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Kind: storage.EntryCommand, Data: []byte("DIFFERENT")},
			{Index: 2, Term: 2, Kind: storage.EntryCommand, Data: []byte("same")},
		}},
	})
	if err == nil {
		t.Fatal("expected log matching error for divergent prefix")
	}

	// 3. Leader completeness violation: new leader missing committed index 2.
	oracle := map[uint64]storage.Entry{
		2: {Index: 2, Term: 1, Kind: storage.EntryCommand, Data: []byte("must_exist")},
	}
	err = CheckLeaderCompleteness([]NodeSafetyView{
		{ID: "n3", Role: Leader, Term: 2, BaseIndex: 0, LastIndex: 1, Commit: 1, Entries: []storage.Entry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Kind: storage.EntryNoop},
		}},
	}, oracle)
	if err == nil {
		t.Fatal("expected leader completeness error when committed entry missing")
	}

	// 4. State machine safety violation: equal applied index with diverged store bytes.
	err = CheckStateMachineSafety([]NodeSafetyView{
		{ID: "n1", Applied: 2, Commit: 2, BaseIndex: 0, Entries: []storage.Entry{{Index: 0}, {Index: 1, Term: 1}, {Index: 2, Term: 1}}, StoreBytes: []byte(`{"k":"v1"}`)},
		{ID: "n2", Applied: 2, Commit: 2, BaseIndex: 0, Entries: []storage.Entry{{Index: 0}, {Index: 1, Term: 1}, {Index: 2, Term: 1}}, StoreBytes: []byte(`{"k":"CORRUPT"}`)},
	}, map[uint64]storage.Entry{})
	if err == nil {
		t.Fatal("expected state machine safety error for diverged store state")
	}

	// 5. Leader append-only violation: leader overwriting or truncating an earlier logged entry.
	leaderLogHistory := map[string]map[uint64]storage.Entry{}
	initialLeader := []NodeSafetyView{{
		ID: "n1", Role: Leader, Term: 2, BaseIndex: 0, LastIndex: 2,
		Entries: []storage.Entry{
			{Index: 0},
			{Index: 1, Term: 2, Kind: storage.EntryNoop},
			{Index: 2, Term: 2, Kind: storage.EntryCommand, Data: []byte("original")},
		},
	}}
	if err = CheckLeaderAppendOnly(initialLeader, leaderLogHistory); err != nil {
		t.Fatalf("unexpected initial leader append-only error: %v", err)
	}
	if err = CheckLeaderAppendOnly([]NodeSafetyView{{
		ID: "n1", Role: Leader, Term: 2, BaseIndex: 0, LastIndex: 2,
		Entries: []storage.Entry{
			{Index: 0},
			{Index: 1, Term: 2, Kind: storage.EntryNoop},
			{Index: 2, Term: 2, Kind: storage.EntryCommand, Data: []byte("OVERWRITTEN")},
		},
	}}, leaderLogHistory); err == nil {
		t.Fatal("expected leader append-only error when entry overwritten")
	}
	if err = CheckLeaderAppendOnly([]NodeSafetyView{{
		ID: "n1", Role: Leader, Term: 2, BaseIndex: 0, LastIndex: 1,
		Entries: []storage.Entry{
			{Index: 0},
			{Index: 1, Term: 2, Kind: storage.EntryNoop},
		},
	}}, leaderLogHistory); err == nil {
		t.Fatal("expected leader append-only error when log truncated without snapshot")
	}
}
