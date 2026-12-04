package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

// VerificationConfig tunes deterministic simulation and property checks.
type VerificationConfig struct {
	Seed        int64 `json:"seed"`
	Rounds      int   `json:"rounds"`
	DropRatePct int   `json:"drop_rate_pct"`
}

// VerificationCheck records the result of one named Raft property or fault test.
type VerificationCheck struct {
	ID         string         `json:"id"`
	Name       string         `json:"name"`
	Category   string         `json:"category"`
	Passed     bool           `json:"passed"`
	DurationMs int64          `json:"duration_ms"`
	Evidence   string         `json:"evidence"`
	Error      string         `json:"error,omitempty"`
	Metrics    map[string]any `json:"metrics,omitempty"`
}

// SimulationStats captures deterministic fault-simulation counters.
type SimulationStats struct {
	Seed               int64  `json:"seed"`
	Rounds             int    `json:"rounds"`
	DropRatePct        int    `json:"drop_rate_pct"`
	TicksExecuted      int    `json:"ticks_executed"`
	ElectionsObserved  int    `json:"elections_observed"`
	TermsObserved      int    `json:"terms_observed"`
	HighestTerm        uint64 `json:"highest_term"`
	ProposalsAttempted int    `json:"proposals_attempted"`
	ProposalsCommitted int    `json:"proposals_committed"`
	PartitionsInjected int    `json:"partitions_injected"`
	PacketsDropped     int64  `json:"packets_dropped"`
	RestartsExecuted   int    `json:"restarts_executed"`
	SnapshotsInstalled int    `json:"snapshots_installed"`
	MembershipOps      int    `json:"membership_ops"`
	SafetyChecksRun    int    `json:"safety_checks_run"`
}

// VerificationReport summarizes machine-readable Phase 6 consensus verification.
type VerificationReport struct {
	Suite       string              `json:"suite"`
	GeneratedAt string              `json:"generated_at"`
	Overall     string              `json:"overall"`
	Seed        int64               `json:"seed"`
	Rounds      int                 `json:"rounds"`
	TotalCount  int                 `json:"total_count"`
	PassedCount int                 `json:"passed_count"`
	FailedCount int                 `json:"failed_count"`
	DurationMs  int64               `json:"duration_ms"`
	Invariants  map[string]bool     `json:"invariants"`
	Simulation  SimulationStats     `json:"simulation"`
	Checks      []VerificationCheck `json:"checks"`
}

// FormatMarkdown renders a human-readable Markdown report from VerificationReport.
func (r VerificationReport) FormatMarkdown() string {
	var b strings.Builder
	b.WriteString("# Dynamic Raft KV — Phase 6 Verification Report\n\n")
	fmt.Fprintf(&b, "- **Generated At:** %s\n", r.GeneratedAt)
	fmt.Fprintf(&b, "- **Overall Result:** **%s** (%d/%d checks passed, %d failed)\n", r.Overall, r.PassedCount, r.TotalCount, r.FailedCount)
	fmt.Fprintf(&b, "- **Deterministic Seed:** `%d` | **Simulation Rounds:** `%d` | **Duration:** `%d ms`\n\n", r.Seed, r.Rounds, r.DurationMs)

	b.WriteString("## Core Safety Invariants\n\n")
	b.WriteString("| Invariant | Status |\n|---|---|\n")
	keys := make([]string, 0, len(r.Invariants))
	for k := range r.Invariants {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		status := "FAIL"
		if r.Invariants[k] {
			status = "PASS"
		}
		fmt.Fprintf(&b, "| `%s` | %s |\n", k, status)
	}

	b.WriteString("\n## Deterministic Fault Simulation Telemetry\n\n")
	s := r.Simulation
	fmt.Fprintf(&b, "- **Ticks Executed:** %d\n", s.TicksExecuted)
	fmt.Fprintf(&b, "- **Highest Term / Elections:** %d / %d (terms seen: %d)\n", s.HighestTerm, s.ElectionsObserved, s.TermsObserved)
	fmt.Fprintf(&b, "- **Proposals Committed / Attempted:** %d / %d\n", s.ProposalsCommitted, s.ProposalsAttempted)
	fmt.Fprintf(&b, "- **Injected Faults:** %d partition transitions, %d dropped RPCs, %d node restarts, %d snapshot installs, %d membership ops\n", s.PartitionsInjected, s.PacketsDropped, s.RestartsExecuted, s.SnapshotsInstalled, s.MembershipOps)
	fmt.Fprintf(&b, "- **Continuous Safety Audits:** %d\n\n", s.SafetyChecksRun)

	b.WriteString("## Verification Checks\n\n")
	b.WriteString("| # | Check | Category | Status | Duration | Evidence / Details |\n")
	b.WriteString("|---|---|---|---|---|---|\n")
	for i, c := range r.Checks {
		status := "FAIL"
		detail := c.Evidence
		if c.Passed {
			status = "PASS"
		} else if c.Error != "" {
			detail = c.Error
		}
		detail = strings.ReplaceAll(detail, "|", "\\|")
		fmt.Fprintf(&b, "| %d | %s | `%s` | **%s** | %d ms | %s |\n", i+1, c.Name, c.Category, status, c.DurationMs, detail)
	}
	return b.String()
}

// NodeSafetyView captures an atomic read-only view of a node for invariant checking.
type NodeSafetyView struct {
	ID         string
	Stopped    bool
	Role       Role
	Term       uint64
	LeaderID   string
	Commit     uint64
	Applied    uint64
	BaseIndex  uint64
	LastIndex  uint64
	Snapshot   *storage.Snapshot
	Entries    []storage.Entry // entries[0] holds the snapshot/zero boundary; real entries start at slot 1
	StoreBytes []byte
}

func captureNodeSafetyView(n *Node, sm *state.Store) NodeSafetyView {
	n.mu.Lock()
	defer n.mu.Unlock()
	var storeBytes []byte
	if sm != nil {
		if snap, err := sm.Snapshot(); err == nil {
			storeBytes = snap
		}
	}
	return NodeSafetyView{
		ID:         n.c.ID,
		Stopped:    n.err != nil,
		Role:       n.role,
		Term:       n.hard.Term,
		LeaderID:   n.leader,
		Commit:     n.commit,
		Applied:    n.applied,
		BaseIndex:  n.baseLocked(),
		LastIndex:  n.lastLocked(),
		Snapshot:   copySnapshot(n.snapshot),
		Entries:    copyEntries(n.log),
		StoreBytes: storeBytes,
	}
}

// CheckElectionSafety verifies at most one leader exists per term across current and historical observations.
func CheckElectionSafety(views []NodeSafetyView, leadersByTerm map[uint64]string) error {
	for _, v := range views {
		if v.Stopped || v.Role != Leader {
			continue
		}
		if prev, exists := leadersByTerm[v.Term]; exists && prev != v.ID {
			return fmt.Errorf("election safety violated in term %d: %s and %s both leaders", v.Term, prev, v.ID)
		}
		leadersByTerm[v.Term] = v.ID
	}
	return nil
}

// CheckLogMatching verifies Raft's Log Matching property across all provided node views.
func CheckLogMatching(views []NodeSafetyView) error {
	for _, v := range views {
		if len(v.Entries) == 0 {
			return fmt.Errorf("node %s missing boundary log slot", v.ID)
		}
		if v.Entries[0].Index != v.BaseIndex {
			return fmt.Errorf("node %s boundary index %d != base %d", v.ID, v.Entries[0].Index, v.BaseIndex)
		}
		for i := 1; i < len(v.Entries); i++ {
			if v.Entries[i].Index != v.Entries[i-1].Index+1 {
				return fmt.Errorf("node %s non-contiguous log at %d -> %d", v.ID, v.Entries[i-1].Index, v.Entries[i].Index)
			}
			if v.Entries[i].Term < v.Entries[i-1].Term {
				return fmt.Errorf("node %s non-monotonic term at index %d (%d < %d)", v.ID, v.Entries[i].Index, v.Entries[i].Term, v.Entries[i-1].Term)
			}
		}
	}
	for i := 0; i < len(views); i++ {
		for j := i + 1; j < len(views); j++ {
			a, b := views[i], views[j]
			low := a.BaseIndex
			if b.BaseIndex > low {
				low = b.BaseIndex
			}
			high := a.LastIndex
			if b.LastIndex < high {
				high = b.LastIndex
			}
			if high < low {
				continue
			}
			// Find highest overlapping index with equal terms, then assert full prefix identity in [low+1..matched].
			if low > 0 && low <= a.LastIndex && low <= b.LastIndex {
				ea := a.Entries[low-a.BaseIndex]
				eb := b.Entries[low-b.BaseIndex]
				if ea.Term == eb.Term {
					// Boundary terms agree cleanly.
				}
			}
			var highestMatch uint64
			for idx := high; idx > low; idx-- {
				ea := a.Entries[idx-a.BaseIndex]
				eb := b.Entries[idx-b.BaseIndex]
				if ea.Term == eb.Term {
					highestMatch = idx
					break
				}
			}
			if highestMatch > low && low > 0 && low <= a.LastIndex && low <= b.LastIndex {
				ba := a.Entries[low-a.BaseIndex]
				bb := b.Entries[low-b.BaseIndex]
				if ba.Term != bb.Term {
					return fmt.Errorf("log matching violated at snapshot boundary %d between %s (term %d) and %s (term %d)", low, a.ID, ba.Term, b.ID, bb.Term)
				}
			}
			for idx := low + 1; idx <= highestMatch; idx++ {
				ea := a.Entries[idx-a.BaseIndex]
				eb := b.Entries[idx-b.BaseIndex]
				if ea.Term != eb.Term || ea.Kind != eb.Kind || !bytes.Equal(ea.Data, eb.Data) {
					return fmt.Errorf("log matching violated between %s and %s at index %d (matched up to %d)", a.ID, b.ID, idx, highestMatch)
				}
			}
		}
	}
	return nil
}

// CheckLeaderCompleteness records committed entries and ensures every current leader contains them.
func CheckLeaderCompleteness(views []NodeSafetyView, committedOracle map[uint64]storage.Entry) error {
	for _, v := range views {
		if v.Commit > v.LastIndex {
			return fmt.Errorf("node %s commit %d exceeds last index %d", v.ID, v.Commit, v.LastIndex)
		}
		for idx := v.BaseIndex + 1; idx <= v.Commit; idx++ {
			got := v.Entries[idx-v.BaseIndex]
			if want, ok := committedOracle[idx]; ok {
				if want.Term != got.Term || want.Kind != got.Kind || !bytes.Equal(want.Data, got.Data) {
					return fmt.Errorf("committed history divergence on %s at index %d", v.ID, idx)
				}
			} else {
				committedOracle[idx] = storage.Entry{Index: got.Index, Term: got.Term, Kind: got.Kind, Data: append([]byte(nil), got.Data...)}
			}
		}
	}
	for _, v := range views {
		if v.Stopped || v.Role != Leader {
			continue
		}
		for idx, want := range committedOracle {
			// Leader Completeness applies to leaders of term >= committed term; a stale
			// partitioned leader from an earlier term has not yet observed higher-term commits.
			if v.Term < want.Term {
				continue
			}
			if idx <= v.BaseIndex {
				if v.Snapshot == nil || v.Snapshot.LastIncludedIndex < idx {
					return fmt.Errorf("leader %s missing compacted committed index %d", v.ID, idx)
				}
				continue
			}
			if idx > v.LastIndex {
				return fmt.Errorf("leader completeness violated: leader %s (term %d) missing committed index %d", v.ID, v.Term, idx)
			}
			got := v.Entries[idx-v.BaseIndex]
			if got.Term != want.Term || got.Kind != want.Kind || !bytes.Equal(got.Data, want.Data) {
				return fmt.Errorf("leader completeness violated: leader %s (term %d) differs at committed index %d", v.ID, v.Term, idx)
			}
		}
	}
	return nil
}

// CheckStateMachineSafety verifies no two nodes apply different entries at any index and matching applied indices yield identical state.
func CheckStateMachineSafety(views []NodeSafetyView, appliedOracle map[uint64]storage.Entry) error {
	byApplied := map[uint64][]NodeSafetyView{}
	for _, v := range views {
		if v.Applied > v.Commit {
			return fmt.Errorf("node %s applied %d exceeds commit %d", v.ID, v.Applied, v.Commit)
		}
		for idx := v.BaseIndex + 1; idx <= v.Applied; idx++ {
			got := v.Entries[idx-v.BaseIndex]
			if want, ok := appliedOracle[idx]; ok {
				if want.Term != got.Term || want.Kind != got.Kind || !bytes.Equal(want.Data, got.Data) {
					return fmt.Errorf("state machine safety violated on %s at index %d", v.ID, idx)
				}
			} else {
				appliedOracle[idx] = storage.Entry{Index: got.Index, Term: got.Term, Kind: got.Kind, Data: append([]byte(nil), got.Data...)}
			}
		}
		if v.Applied > 0 && len(v.StoreBytes) > 0 && !v.Stopped {
			byApplied[v.Applied] = append(byApplied[v.Applied], v)
		}
	}
	for appliedIdx, group := range byApplied {
		ref := group[0].StoreBytes
		for _, other := range group[1:] {
			if !bytes.Equal(ref, other.StoreBytes) {
				return fmt.Errorf("state machine divergence at applied index %d between %s and %s", appliedIdx, group[0].ID, other.ID)
			}
		}
	}
	return nil
}

// CheckLeaderAppendOnly verifies Raft's Leader Append-Only invariant: while leading in
// a given term, a leader never overwrites or deletes existing log entries, only appending new ones.
func CheckLeaderAppendOnly(views []NodeSafetyView, leaderLogs map[string]map[uint64]storage.Entry) error {
	for _, v := range views {
		if v.Stopped || v.Role != Leader {
			continue
		}
		key := fmt.Sprintf("%s@%d", v.ID, v.Term)
		recorded, ok := leaderLogs[key]
		if !ok {
			recorded = map[uint64]storage.Entry{}
			leaderLogs[key] = recorded
		}
		for idx, prev := range recorded {
			if idx <= v.BaseIndex {
				if v.Snapshot == nil || v.Snapshot.LastIncludedIndex < idx {
					return fmt.Errorf("leader append-only violated: leader %s (term %d) removed index %d below base %d without snapshot", v.ID, v.Term, idx, v.BaseIndex)
				}
				continue
			}
			if idx > v.LastIndex {
				return fmt.Errorf("leader append-only violated: leader %s (term %d) truncated log at index %d (last=%d)", v.ID, v.Term, idx, v.LastIndex)
			}
			got := v.Entries[idx-v.BaseIndex]
			if got.Term != prev.Term || got.Kind != prev.Kind || !bytes.Equal(got.Data, prev.Data) {
				return fmt.Errorf("leader append-only violated: leader %s (term %d) overwrote entry at index %d", v.ID, v.Term, idx)
			}
		}
		for i := 1; i < len(v.Entries); i++ {
			e := v.Entries[i]
			if _, exists := recorded[e.Index]; !exists {
				recorded[e.Index] = storage.Entry{
					Index: e.Index,
					Term:  e.Term,
					Kind:  e.Kind,
					Data:  append([]byte(nil), e.Data...),
				}
			}
		}
	}
	return nil
}

// memStorage is a fast, deterministic in-memory storage.Storage implementation for simulation.
type memStorage struct {
	mu      sync.Mutex
	hard    storage.HardState
	snap    *storage.Snapshot
	entries []storage.Entry
}

func (m *memStorage) Recover() (storage.Recovered, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return storage.Recovered{
		HardState: m.hard,
		Snapshot:  copySnapshot(m.snap),
		Entries:   copyEntries(m.entries),
	}, nil
}

func (m *memStorage) SaveHardState(h storage.HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hard = h
	return nil
}

func (m *memStorage) Append(es []storage.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(es) == 0 {
		return nil
	}
	cut := 0
	for cut < len(m.entries) && m.entries[cut].Index < es[0].Index {
		cut++
	}
	m.entries = append(m.entries[:cut], copyEntries(es)...)
	return nil
}

func (m *memStorage) InstallSnapshot(s storage.Snapshot, retainSuffix bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap = copySnapshot(&s)
	if !retainSuffix {
		m.entries = nil
		return nil
	}
	keep := 0
	for keep < len(m.entries) && m.entries[keep].Index <= s.LastIncludedIndex {
		keep++
	}
	m.entries = append([]storage.Entry(nil), m.entries[keep:]...)
	return nil
}

func (m *memStorage) Compact(through uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	keep := 0
	for keep < len(m.entries) && m.entries[keep].Index <= through {
		keep++
	}
	m.entries = append([]storage.Entry(nil), m.entries[keep:]...)
	return nil
}

type simNetwork struct {
	mu             sync.Mutex
	nodes          map[string]*Node
	blocked        map[string]bool
	seq            map[string]uint64
	dropPct        int
	seed           int64
	step           atomic.Uint64
	packetsDropped atomic.Int64
	rpcsTotal      atomic.Int64
}

func newSimNetwork(seed int64) *simNetwork {
	return &simNetwork{
		nodes:   map[string]*Node{},
		blocked: map[string]bool{},
		seq:     map[string]uint64{},
		seed:    seed,
	}
}

func (n *simNetwork) shouldBlockOrDrop(from, to string) error {
	n.rpcsTotal.Add(1)
	n.mu.Lock()
	key := from + ":" + to
	blocked := n.blocked[key]
	dropPct := n.dropPct
	seq := n.seq[key] + 1
	n.seq[key] = seq
	n.mu.Unlock()

	if blocked {
		return errors.New("simulated network partition")
	}
	if dropPct > 0 {
		h := fnv.New64a()
		_, _ = fmt.Fprintf(h, "%d:%d:%s:%d", n.seed, n.step.Load(), key, seq)
		if int(h.Sum64()%100) < dropPct {
			n.packetsDropped.Add(1)
			return errors.New("simulated packet drop")
		}
	}
	return nil
}

func (n *simNetwork) target(ctx context.Context, from, to string) (*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := n.shouldBlockOrDrop(from, to); err != nil {
		return nil, err
	}
	n.mu.Lock()
	peer := n.nodes[to]
	n.mu.Unlock()
	if peer == nil || peer.Err() != nil {
		return nil, errors.New("simulated peer unavailable")
	}
	return peer, nil
}

type simTransport struct {
	net  *simNetwork
	from string
}

func (t simTransport) SendRequestVote(ctx context.Context, p Peer, r RequestVoteRequest) (RequestVoteResponse, error) {
	target, err := t.net.target(ctx, t.from, p.ID)
	if err != nil {
		return RequestVoteResponse{}, err
	}
	return target.RequestVote(ctx, r)
}

func (t simTransport) SendAppendEntries(ctx context.Context, p Peer, r AppendEntriesRequest) (AppendEntriesResponse, error) {
	target, err := t.net.target(ctx, t.from, p.ID)
	if err != nil {
		return AppendEntriesResponse{}, err
	}
	return target.AppendEntries(ctx, r)
}

func (t simTransport) SendInstallSnapshot(ctx context.Context, p Peer, r InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	target, err := t.net.target(ctx, t.from, p.ID)
	if err != nil {
		return InstallSnapshotResponse{}, err
	}
	return target.InstallSnapshot(ctx, r)
}

func (t simTransport) JoinCluster(ctx context.Context, p Peer, r JoinClusterRequest) (JoinClusterResponse, error) {
	target, err := t.net.target(ctx, t.from, p.ID)
	if err != nil {
		return JoinClusterResponse{}, err
	}
	return target.JoinCluster(ctx, r)
}

type simCluster struct {
	seed            int64
	rng             *rand.Rand
	net             *simNetwork
	peers           []Peer
	nodes           []*Node
	disks           []storage.Storage
	stores          []*state.Store
	leadersByTerm   map[uint64]string
	leaderLogs      map[string]map[uint64]storage.Entry
	committedOracle map[uint64]storage.Entry
	appliedOracle   map[uint64]storage.Entry
	ticks           int
	safetyAudits    int
	termsSeen       map[uint64]bool
	electionsSeen   int
	highestTerm     uint64
	walDirs         []string
}

func newSimCluster(count int, seed int64, voterOverride []bool) (*simCluster, error) {
	sc := &simCluster{
		seed:            seed,
		rng:             rand.New(rand.NewSource(seed)),
		net:             newSimNetwork(seed),
		peers:           make([]Peer, count),
		nodes:           make([]*Node, count),
		disks:           make([]storage.Storage, count),
		stores:          make([]*state.Store, count),
		leadersByTerm:   map[uint64]string{},
		leaderLogs:      map[string]map[uint64]storage.Entry{},
		committedOracle: map[uint64]storage.Entry{},
		appliedOracle:   map[uint64]storage.Entry{},
		termsSeen:       map[uint64]bool{},
	}
	for i := 0; i < count; i++ {
		learner := voterOverride != nil && i < len(voterOverride) && !voterOverride[i]
		sc.peers[i] = Peer{ID: fmt.Sprintf("n%d", i+1), Learner: learner}
	}
	for i := 0; i < count; i++ {
		sc.disks[i] = &memStorage{}
		sc.stores[i] = state.NewStore()
		if err := sc.startNode(i, false); err != nil {
			sc.stop()
			return nil, err
		}
	}
	return sc, nil
}

func (sc *simCluster) startNode(i int, joining bool) error {
	n, err := NewNode(Config{
		ID:               sc.peers[i].ID,
		Peers:            sc.peers,
		Joining:          joining,
		Storage:          sc.disks[i],
		StateMachine:     sc.stores[i],
		Transport:        simTransport{net: sc.net, from: sc.peers[i].ID},
		Seed:             sc.seed + int64(i*17+1),
		ElectionMinTicks: 5,
		ElectionMaxTicks: 10,
		HeartbeatTicks:   1,
		RPCTimeout:       60 * time.Millisecond,
	})
	if err != nil {
		return err
	}
	sc.nodes[i] = n
	sc.net.mu.Lock()
	sc.net.nodes[sc.peers[i].ID] = n
	sc.net.mu.Unlock()
	return nil
}

func (sc *simCluster) restartNode(i int) error {
	if sc.nodes[i] != nil {
		sc.nodes[i].Stop()
	}
	sc.stores[i] = state.NewStore()
	return sc.startNode(i, false)
}

func (sc *simCluster) stop() {
	for _, n := range sc.nodes {
		if n != nil {
			n.Stop()
		}
	}
	for _, d := range sc.disks {
		if w, ok := d.(*storage.WAL); ok {
			_ = w.Close()
		}
	}
	for _, dir := range sc.walDirs {
		_ = os.RemoveAll(dir)
	}
}

func (sc *simCluster) views() []NodeSafetyView {
	out := make([]NodeSafetyView, 0, len(sc.nodes))
	for i, n := range sc.nodes {
		if n != nil {
			out = append(out, captureNodeSafetyView(n, sc.stores[i]))
		}
	}
	return out
}

func (sc *simCluster) auditSafety() error {
	sc.safetyAudits++
	views := sc.views()
	for _, v := range views {
		if v.Term > 0 {
			sc.termsSeen[v.Term] = true
			if v.Term > sc.highestTerm {
				sc.highestTerm = v.Term
			}
		}
	}
	prevLeaders := len(sc.leadersByTerm)
	if err := CheckElectionSafety(views, sc.leadersByTerm); err != nil {
		return err
	}
	if len(sc.leadersByTerm) > prevLeaders {
		sc.electionsSeen += len(sc.leadersByTerm) - prevLeaders
	}
	if sc.leaderLogs == nil {
		sc.leaderLogs = map[string]map[uint64]storage.Entry{}
	}
	if err := CheckLeaderAppendOnly(views, sc.leaderLogs); err != nil {
		return err
	}
	if err := CheckLogMatching(views); err != nil {
		return err
	}
	if err := CheckLeaderCompleteness(views, sc.committedOracle); err != nil {
		return err
	}
	if err := CheckStateMachineSafety(views, sc.appliedOracle); err != nil {
		return err
	}
	return nil
}

func (sc *simCluster) tickOnce(ctx context.Context) error {
	sc.ticks++
	sc.net.step.Add(1)
	order := sc.rng.Perm(len(sc.nodes))
	for _, idx := range order {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := sc.nodes[idx]
		if n == nil || n.Err() != nil {
			continue
		}
		_ = n.Tick(ctx)
	}
	return sc.auditSafety()
}

func (sc *simCluster) leader() (int, *Node) {
	var bestIdx = -1
	var best *Node
	var bestTerm uint64
	for i, n := range sc.nodes {
		if n == nil || n.Err() != nil {
			continue
		}
		st := n.Status()
		if st.Role == Leader && st.Term >= bestTerm {
			bestIdx = i
			best = n
			bestTerm = st.Term
		}
	}
	return bestIdx, best
}

func (sc *simCluster) tickUntilLeader(ctx context.Context, maxTicks int) (int, *Node, error) {
	return sc.tickUntilNewLeader(ctx, 0, nil, maxTicks)
}

func (sc *simCluster) tickUntilNewLeader(ctx context.Context, afterTerm uint64, exclude map[int]bool, maxTicks int) (int, *Node, error) {
	for i := 0; i < maxTicks; i++ {
		if err := sc.tickOnce(ctx); err != nil {
			return -1, nil, err
		}
		var bestIdx = -1
		var best *Node
		var bestTerm uint64
		for idx, n := range sc.nodes {
			if n == nil || n.Err() != nil || exclude[idx] {
				continue
			}
			st := n.Status()
			if st.Role == Leader && st.Term > afterTerm && st.Term >= bestTerm {
				bestIdx = idx
				best = n
				bestTerm = st.Term
			}
		}
		if best != nil {
			for j := 0; j < 6; j++ {
				if err := sc.tickOnce(ctx); err != nil {
					return -1, nil, err
				}
				d := best.Diagnostics()
				if d.Commit >= d.LastIndex && d.Applied >= d.Commit {
					return bestIdx, best, nil
				}
			}
			return bestIdx, best, nil
		}
	}
	return -1, nil, errors.New("timed out waiting for leader election")
}

func (sc *simCluster) proposeKV(ctx context.Context, leaderIdx int, op, key, val string) ([]byte, error) {
	return sc.proposeKVTimeout(ctx, leaderIdx, op, key, val, time.Second)
}

func (sc *simCluster) proposeKVTimeout(ctx context.Context, leaderIdx int, op, key, val string, timeout time.Duration) ([]byte, error) {
	n := sc.nodes[leaderIdx]
	payload, err := json.Marshal(struct {
		Op    string `json:"op"`
		Key   string `json:"key"`
		Value string `json:"value,omitempty"`
	}{Op: op, Key: key, Value: val})
	if err != nil {
		return nil, err
	}
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	type res struct {
		out []byte
		err error
	}
	ch := make(chan res, 1)
	go func() {
		out, err := n.Propose(pctx, payload)
		ch <- res{out, err}
	}()
	t := time.NewTicker(2 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case r := <-ch:
			if r.err == nil {
				for k := 0; k < 2; k++ {
					if aerr := sc.tickOnce(ctx); aerr != nil {
						return r.out, aerr
					}
				}
			}
			return r.out, r.err
		case <-t.C:
			if aerr := sc.tickOnce(ctx); aerr != nil {
				return nil, aerr
			}
		}
	}
}

func (sc *simCluster) isolateSet(groupA []int) {
	inA := map[int]bool{}
	for _, i := range groupA {
		inA[i] = true
	}
	sc.net.mu.Lock()
	defer sc.net.mu.Unlock()
	sc.net.blocked = map[string]bool{}
	for i := range sc.peers {
		for j := range sc.peers {
			if i == j {
				continue
			}
			if inA[i] != inA[j] {
				sc.net.blocked[sc.peers[i].ID+":"+sc.peers[j].ID] = true
			}
		}
	}
}

func (sc *simCluster) blockDirection(fromIdx, toIdx int) {
	sc.net.mu.Lock()
	sc.net.blocked[sc.peers[fromIdx].ID+":"+sc.peers[toIdx].ID] = true
	sc.net.mu.Unlock()
}

func (sc *simCluster) healAll() {
	sc.net.mu.Lock()
	sc.net.blocked = map[string]bool{}
	sc.net.dropPct = 0
	sc.net.mu.Unlock()
}

func (sc *simCluster) syncCluster(ctx context.Context, ticks int) error {
	for i := 0; i < ticks; i++ {
		if err := sc.tickOnce(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (sc *simCluster) verifyAllStoresEqual(indices ...int) error {
	if len(indices) == 0 {
		for i := range sc.stores {
			indices = append(indices, i)
		}
	}
	var ref []byte
	var refID string
	for _, idx := range indices {
		if sc.nodes[idx] == nil || sc.nodes[idx].Err() != nil {
			continue
		}
		got, err := sc.stores[idx].Snapshot()
		if err != nil {
			return err
		}
		if ref == nil {
			ref = got
			refID = sc.peers[idx].ID
			continue
		}
		if !bytes.Equal(ref, got) {
			return fmt.Errorf("KV store divergence: %s has %s, %s has %s", refID, string(ref), sc.peers[idx].ID, string(got))
		}
	}
	return nil
}

// RunVerificationSuite executes all 13 Phase 6 Raft safety and fault checks deterministically.
func RunVerificationSuite(ctx context.Context, cfg VerificationConfig) VerificationReport {
	if cfg.Seed == 0 {
		cfg.Seed = 20261204
	}
	if cfg.Rounds <= 0 {
		cfg.Rounds = 18
	}
	if cfg.Rounds > 120 {
		cfg.Rounds = 120
	}
	if cfg.DropRatePct < 0 {
		cfg.DropRatePct = 0
	}
	if cfg.DropRatePct > 50 {
		cfg.DropRatePct = 50
	}
	if cfg.DropRatePct == 0 {
		cfg.DropRatePct = 15
	}

	suiteStart := time.Now()
	report := VerificationReport{
		Suite:       "Phase 6 Raft Consensus & Fault Verification",
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Seed:        cfg.Seed,
		Rounds:      cfg.Rounds,
		Invariants: map[string]bool{
			"election_safety":       false,
			"leader_append_only":    false,
			"log_matching":          false,
			"leader_completeness":   false,
			"state_machine_safety":  false,
			"quorum_commitment":     false,
			"log_conflict_repair":   false,
			"dynamic_membership":    false,
			"crash_recovery":        false,
			"concurrent_operations": false,
			"network_partitions":    false,
			"snapshot_recovery":     false,
		},
	}

	var simStats SimulationStats
	simStats.Seed = cfg.Seed
	simStats.Rounds = cfg.Rounds
	simStats.DropRatePct = cfg.DropRatePct

	runCheck := func(id, name, category string, fn func() (string, map[string]any, error)) VerificationCheck {
		start := time.Now()
		ev, metrics, err := fn()
		dur := time.Since(start).Milliseconds()
		chk := VerificationCheck{
			ID:         id,
			Name:       name,
			Category:   category,
			Passed:     err == nil,
			DurationMs: dur,
			Evidence:   ev,
			Metrics:    metrics,
		}
		if err != nil {
			chk.Error = err.Error()
		}
		report.Checks = append(report.Checks, chk)
		return chk
	}

	// 1. Election Safety
	runCheck("election_safety", "Election Safety", "safety", func() (string, map[string]any, error) {
		sc, err := newSimCluster(5, cfg.Seed+101, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		for round := 0; round < 5; round++ {
			li, l, err := sc.tickUntilLeader(ctx, 40)
			if err != nil {
				return "", nil, err
			}
			prevTerm := l.Status().Term
			sc.isolateSet([]int{li})
			if _, _, err := sc.tickUntilNewLeader(ctx, prevTerm, map[int]bool{li: true}, 55); err != nil {
				return "", nil, err
			}
			sc.healAll()
			if err := sc.syncCluster(ctx, 8); err != nil {
				return "", nil, err
			}
		}
		report.Invariants["election_safety"] = true
		return fmt.Sprintf("Verified <=1 leader per term across %d elections (highest term %d, %d safety audits).", sc.electionsSeen, sc.highestTerm, sc.safetyAudits),
			map[string]any{"elections": sc.electionsSeen, "highest_term": sc.highestTerm, "audits": sc.safetyAudits}, nil
	})

	// 2. Log Matching
	runCheck("log_matching", "Log Matching", "safety", func() (string, map[string]any, error) {
		sc, err := newSimCluster(5, cfg.Seed+202, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		li, l, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		for i := 0; i < 6; i++ {
			if _, err := sc.proposeKV(ctx, li, "PUT", fmt.Sprintf("lm_%d", i), "v1"); err != nil {
				return "", nil, err
			}
			if i == 2 {
				prevTerm := l.Status().Term
				sc.isolateSet([]int{li})
				li, l, err = sc.tickUntilNewLeader(ctx, prevTerm, map[int]bool{li: true}, 55)
				if err != nil {
					return "", nil, err
				}
				sc.healAll()
			}
		}
		if err := sc.syncCluster(ctx, 10); err != nil {
			return "", nil, err
		}
		report.Invariants["log_matching"] = true
		return fmt.Sprintf("All 5 logs matched across term failovers (last index %d, %d audits).", sc.nodes[li].Diagnostics().LastIndex, sc.safetyAudits),
			map[string]any{"last_index": sc.nodes[li].Diagnostics().LastIndex, "audits": sc.safetyAudits}, nil
	})

	// 3. Leader Completeness
	runCheck("leader_completeness", "Leader Completeness", "safety", func() (string, map[string]any, error) {
		sc, err := newSimCluster(5, cfg.Seed+303, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		l1, n1, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		t1 := n1.Status().Term
		if _, err := sc.proposeKV(ctx, l1, "PUT", "lc_base", "committed_t1"); err != nil {
			return "", nil, err
		}
		sc.isolateSet([]int{l1})
		pctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		_, _ = n1.Propose(pctx, []byte(`{"op":"PUT","key":"lc_uncommitted","value":"ghost"}`))
		cancel()

		l2, n2, err := sc.tickUntilNewLeader(ctx, t1, map[int]bool{l1: true}, 55)
		if err != nil {
			return "", nil, err
		}
		t2 := n2.Status().Term
		if _, err := sc.proposeKV(ctx, l2, "PUT", "lc_next", "committed_t2"); err != nil {
			return "", nil, err
		}
		sc.healAll()
		if err := sc.syncCluster(ctx, 10); err != nil {
			return "", nil, err
		}
		sc.isolateSet([]int{l2})
		_, n3, err := sc.tickUntilNewLeader(ctx, t2, map[int]bool{l2: true}, 55)
		if err != nil {
			return "", nil, err
		}
		sc.healAll()
		if err := sc.syncCluster(ctx, 10); err != nil {
			return "", nil, err
		}
		snap, _ := sc.stores[0].Snapshot()
		if bytes.Contains(snap, []byte("ghost")) || !bytes.Contains(snap, []byte("committed_t1")) || !bytes.Contains(snap, []byte("committed_t2")) {
			return "", nil, fmt.Errorf("unexpected state snapshot %s", snap)
		}
		report.Invariants["leader_completeness"] = true
		return fmt.Sprintf("Leaders across terms 1->%d (%d entries committed) retained all committed writes and rejected uncommitted suffix.", n3.Status().Term, n3.Diagnostics().Commit),
			map[string]any{"leader_term": n3.Status().Term, "commit_index": n3.Diagnostics().Commit}, nil
	})

	// 4. State Machine Safety
	runCheck("state_machine_safety", "State Machine Safety", "safety", func() (string, map[string]any, error) {
		sc, err := newSimCluster(3, cfg.Seed+404, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		li, n, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		for i := 0; i < 8; i++ {
			op, val := "PUT", fmt.Sprintf("val-%d", i)
			if i%4 == 3 {
				op, val = "DELETE", ""
			}
			if _, err := sc.proposeKV(ctx, li, op, fmt.Sprintf("sms_%d", i%3), val); err != nil {
				return "", nil, err
			}
		}
		if err := n.TakeSnapshot(); err != nil {
			return "", nil, err
		}
		if err := sc.restartNode((li + 1) % 3); err != nil {
			return "", nil, err
		}
		if err := sc.syncCluster(ctx, 12); err != nil {
			return "", nil, err
		}
		if err := sc.verifyAllStoresEqual(); err != nil {
			return "", nil, err
		}
		report.Invariants["state_machine_safety"] = true
		return fmt.Sprintf("Verified identical applied log prefix & KV store across all 3 nodes through snapshot + restart (applied=%d).", n.Status().LastApplied),
			map[string]any{"last_applied": n.Status().LastApplied, "audits": sc.safetyAudits}, nil
	})

	// 5. Quorum Commitment (majority vs minority + learner non-voting)
	runCheck("quorum_commitment", "Quorum Commitment", "consensus", func() (string, map[string]any, error) {
		voters := []bool{true, true, true, false} // 3 voters + 1 learner
		sc, err := newSimCluster(4, cfg.Seed+505, voters)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		li, l, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		if _, err := sc.proposeKV(ctx, li, "PUT", "quorum", "ok"); err != nil {
			return "", nil, err
		}
		commitBefore := l.Status().CommitIndex
		// Partition leader with only learner (1 voter + 1 learner < quorum 2 of 3 voters).
		sc.isolateSet([]int{li, 3})
		pctx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		_, perr := l.Propose(pctx, []byte(`{"op":"PUT","key":"quorum_minority","value":"must_fail"}`))
		cancel()
		if perr == nil {
			return "", nil, errors.New("minority with learner committed write without voter quorum")
		}
		if got := l.Status().CommitIndex; got != commitBefore {
			return "", nil, fmt.Errorf("commit advanced in minority from %d to %d", commitBefore, got)
		}
		sc.healAll()
		li, l, err = sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		if _, err := sc.proposeKV(ctx, li, "PUT", "quorum_restored", "yes"); err != nil {
			return "", nil, err
		}
		report.Invariants["quorum_commitment"] = true
		return fmt.Sprintf("Minority (1 voter + 1 learner) blocked from committing; majority committed cleanly to index %d.", l.Status().CommitIndex),
			map[string]any{"commit_before_minority": commitBefore, "commit_after_heal": l.Status().CommitIndex}, nil
	})

	// 6. Log Conflict Resolution
	runCheck("log_conflict_resolution", "Log Conflict Resolution", "replication", func() (string, map[string]any, error) {
		sc, err := newSimCluster(3, cfg.Seed+606, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		l1, oldLeader, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		if _, err := sc.proposeKV(ctx, l1, "PUT", "prefix", "shared"); err != nil {
			return "", nil, err
		}
		// Isolate old leader and append two conflicting uncommitted entries.
		sc.isolateSet([]int{l1})
		for _, k := range []string{"conflict_a", "conflict_b"} {
			pctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
			_, _ = oldLeader.Propose(pctx, []byte(fmt.Sprintf(`{"op":"PUT","key":%q,"value":"stale"}`, k)))
			cancel()
		}
		staleLast := oldLeader.Diagnostics().LastIndex

		l2, newLeader, err := sc.tickUntilNewLeader(ctx, oldLeader.Status().Term, map[int]bool{l1: true}, 55)
		if err != nil {
			return "", nil, err
		}
		if _, err := sc.proposeKV(ctx, l2, "PUT", "authoritative", "term2"); err != nil {
			return "", nil, err
		}
		sc.healAll()
		if err := sc.syncCluster(ctx, 14); err != nil {
			return "", nil, err
		}
		if err := sc.verifyAllStoresEqual(); err != nil {
			return "", nil, err
		}
		if oldLeader.IsLeader() {
			return "", nil, errors.New("stale leader did not step down after heal")
		}
		report.Invariants["log_conflict_repair"] = true
		return fmt.Sprintf("Overwrote %d-entry stale uncommitted suffix cleanly; old leader stepped down and converged to index %d.", staleLast-1, newLeader.Diagnostics().Commit),
			map[string]any{"stale_last_index": staleLast, "converged_commit": newLeader.Diagnostics().Commit}, nil
	})

	// 7. Dynamic Membership
	runCheck("dynamic_membership", "Dynamic Membership", "membership", func() (string, map[string]any, error) {
		sc, err := newSimCluster(3, cfg.Seed+707, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		li, l, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		if _, err := sc.proposeKV(ctx, li, "PUT", "before_join", "v1"); err != nil {
			return "", nil, err
		}
		// Attach 4th node as joining learner dynamically.
		p4 := Peer{ID: "n4", Learner: true}
		sc.peers = append(sc.peers, p4)
		sc.disks = append(sc.disks, &memStorage{})
		sc.stores = append(sc.stores, state.NewStore())
		n4, err := NewNode(Config{
			ID: "n4", Peers: sc.peers[:3], Joining: true, Storage: sc.disks[3], StateMachine: sc.stores[3],
			Transport: simTransport{net: sc.net, from: "n4"}, Seed: cfg.Seed + 799,
			ElectionMinTicks: 5, ElectionMaxTicks: 10, HeartbeatTicks: 1, RPCTimeout: 60 * time.Millisecond,
		})
		if err != nil {
			return "", nil, err
		}
		sc.nodes = append(sc.nodes, n4)
		sc.net.mu.Lock()
		sc.net.nodes["n4"] = n4
		sc.net.mu.Unlock()

		changeWithTicks := func(op, id string, peer *Peer) error {
			mctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer cancel()
			ch := make(chan error, 1)
			go func() { ch <- l.ChangeMembership(mctx, op, id, peer) }()
			for {
				select {
				case err := <-ch:
					return err
				default:
					if terr := sc.tickOnce(ctx); terr != nil {
						return terr
					}
					time.Sleep(time.Millisecond)
				}
			}
		}

		if err := changeWithTicks("add_learner", "", &p4); err != nil {
			return "", nil, fmt.Errorf("add_learner: %w", err)
		}
		for i := 0; i < 40; i++ {
			if err := sc.tickOnce(ctx); err != nil {
				return "", nil, err
			}
			diag := l.Diagnostics()
			if prog, ok := diag.PeerProgress["n4"]; ok && prog.MatchIndex >= diag.LastIndex && n4.Status().LastApplied >= diag.Commit {
				break
			}
		}
		if err := changeWithTicks("promote", "n4", nil); err != nil {
			return "", nil, fmt.Errorf("promote: %w", err)
		}
		for i := 0; i < 20; i++ {
			if err := sc.tickOnce(ctx); err != nil {
				return "", nil, err
			}
			if !l.Status().MembershipPending {
				break
			}
		}
		if l.Status().MembershipPending {
			return "", nil, errors.New("joint promotion did not finalize")
		}
		removeIdx := (li + 1) % 3
		removeID := sc.peers[removeIdx].ID
		if err := changeWithTicks("remove", removeID, nil); err != nil {
			return "", nil, fmt.Errorf("remove voter: %w", err)
		}
		for i := 0; i < 20; i++ {
			if err := sc.tickOnce(ctx); err != nil {
				return "", nil, err
			}
			if !l.Status().MembershipPending {
				break
			}
		}
		if l.Status().MembershipPending {
			return "", nil, errors.New("voter removal did not finalize")
		}
		sc.nodes[removeIdx].Stop()
		if _, err := sc.proposeKV(ctx, li, "PUT", "after_reconfig", "v2"); err != nil {
			return "", nil, err
		}
		remaining := make([]int, 0, 3)
		for i, p := range sc.peers {
			if p.ID != removeID {
				remaining = append(remaining, i)
			}
		}
		if err := sc.syncCluster(ctx, 8); err != nil {
			return "", nil, err
		}
		if err := sc.verifyAllStoresEqual(remaining...); err != nil {
			return "", nil, err
		}
		report.Invariants["dynamic_membership"] = true
		return fmt.Sprintf("Completed add_learner(n4) -> snapshot/log catchup -> promote(n4) -> finalize -> remove(%s) cleanly.", removeID),
			map[string]any{"removed_voter": removeID, "final_commit": l.Status().CommitIndex}, nil
	})

	// 8. Crash Recovery (Real disk WAL)
	runCheck("crash_recovery", "Crash Recovery (Real WAL)", "durability", func() (string, map[string]any, error) {
		tmpDir, err := os.MkdirTemp("", "raft-verify-crash-*")
		if err != nil {
			return "", nil, err
		}
		defer os.RemoveAll(tmpDir)

		sc := &simCluster{
			seed:            cfg.Seed + 808,
			rng:             rand.New(rand.NewSource(cfg.Seed + 808)),
			net:             newSimNetwork(cfg.Seed + 808),
			peers:           []Peer{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}},
			nodes:           make([]*Node, 3),
			disks:           make([]storage.Storage, 3),
			stores:          make([]*state.Store, 3),
			leadersByTerm:   map[uint64]string{},
			committedOracle: map[uint64]storage.Entry{},
			appliedOracle:   map[uint64]storage.Entry{},
			termsSeen:       map[uint64]bool{},
		}
		defer sc.stop()

		openNode := func(i int) error {
			dir := fmt.Sprintf("%s%c%s", tmpDir, os.PathSeparator, sc.peers[i].ID)
			w, err := storage.OpenWAL(dir)
			if err != nil {
				return err
			}
			sc.disks[i] = w
			sc.stores[i] = state.NewStore()
			return sc.startNode(i, false)
		}
		for i := 0; i < 3; i++ {
			if err := openNode(i); err != nil {
				return "", nil, err
			}
		}
		li, l, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		if _, err := sc.proposeKV(ctx, li, "PUT", "wal_key", "durable_v1"); err != nil {
			return "", nil, err
		}
		termBefore := l.Status().Term

		// Hard stop all 3 nodes (closing WALs), reopen fresh instances from disk.
		for i := 0; i < 3; i++ {
			sc.nodes[i].Stop()
			if w, ok := sc.disks[i].(*storage.WAL); ok {
				_ = w.Close()
			}
		}
		for i := 0; i < 3; i++ {
			if err := openNode(i); err != nil {
				return "", nil, err
			}
			if st := sc.nodes[i].Status(); st.Term < termBefore || st.CommitIndex != 0 {
				return "", nil, fmt.Errorf("unexpected reboot state on %s: term=%d commit=%d", st.ID, st.Term, st.CommitIndex)
			}
		}
		li, l, err = sc.tickUntilLeader(ctx, 45)
		if err != nil {
			return "", nil, err
		}
		if _, err := sc.proposeKV(ctx, li, "PUT", "wal_after", "durable_v2"); err != nil {
			return "", nil, err
		}
		if err := sc.syncCluster(ctx, 8); err != nil {
			return "", nil, err
		}
		if err := sc.verifyAllStoresEqual(); err != nil {
			return "", nil, err
		}
		snap, _ := sc.stores[0].Snapshot()
		if !bytes.Contains(snap, []byte("durable_v1")) || !bytes.Contains(snap, []byte("durable_v2")) {
			return "", nil, fmt.Errorf("missing recovered WAL values in %s", snap)
		}
		report.Invariants["crash_recovery"] = true
		return fmt.Sprintf("Real WAL recovery across all 3 nodes preserved HardState (term %d->%d), held CommitIndex=0 until leader confirmation, and replayed all writes.", termBefore, l.Status().Term),
			map[string]any{"term_before": termBefore, "term_after": l.Status().Term, "commit_after": l.Status().CommitIndex}, nil
	})

	// 9. Concurrent Operations
	runCheck("concurrent_operations", "Concurrent Operations", "linearizability", func() (string, map[string]any, error) {
		sc, err := newSimCluster(3, cfg.Seed+909, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		li, l, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		const workers = 6
		const opsPerWorker = 4
		var wg sync.WaitGroup
		var succeeded atomic.Int32
		errs := make(chan error, workers*opsPerWorker)
		doneTicks := make(chan struct{})
		tickDone := make(chan struct{})
		go func() {
			defer close(tickDone)
			for {
				select {
				case <-doneTicks:
					return
				default:
					_ = sc.tickOnce(ctx)
					time.Sleep(time.Millisecond)
				}
			}
		}()

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for k := 0; k < opsPerWorker; k++ {
					payload := fmt.Sprintf(`{"op":"PUT","key":"conc_%d_%d","value":"ok"}`, worker, k)
					pctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
					_, perr := l.Propose(pctx, []byte(payload))
					cancel()
					if perr != nil {
						errs <- perr
					} else {
						succeeded.Add(1)
					}
				}
			}(w)
		}
		wg.Wait()
		close(doneTicks)
		<-tickDone
		close(errs)
		for perr := range errs {
			return "", nil, perr
		}
		_ = li
		if err := sc.syncCluster(ctx, 8); err != nil {
			return "", nil, err
		}
		if err := sc.verifyAllStoresEqual(); err != nil {
			return "", nil, err
		}
		report.Invariants["concurrent_operations"] = true
		return fmt.Sprintf("Executed %d concurrent KV writes across %d goroutines with 100%% commit convergence (commit=%d).", succeeded.Load(), workers, l.Status().CommitIndex),
			map[string]any{"workers": workers, "committed": succeeded.Load(), "commit_index": l.Status().CommitIndex}, nil
	})

	// 10. Network Partitions & Packet Drops
	runCheck("network_partitions", "Network Partitions", "faults", func() (string, map[string]any, error) {
		sc, err := newSimCluster(5, cfg.Seed+1010, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		l1, oldL, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		if _, err := sc.proposeKV(ctx, l1, "PUT", "part_init", "ok"); err != nil {
			return "", nil, err
		}
		// Partition old leader with 1 follower (minority {l1, f}), plus 20% packet drops inside majority.
		other := (l1 + 1) % 5
		sc.isolateSet([]int{l1, other})
		sc.net.mu.Lock()
		sc.net.dropPct = 20
		sc.net.mu.Unlock()

		// Old leader must not commit.
		pctx, cancel := context.WithTimeout(ctx, 35*time.Millisecond)
		_, perr := oldL.Propose(pctx, []byte(`{"op":"PUT","key":"split_brain","value":"forbidden"}`))
		cancel()
		if perr == nil {
			return "", nil, errors.New("minority partition committed write")
		}
		t1 := oldL.Status().Term
		l2, newL, err := sc.tickUntilNewLeader(ctx, t1, map[int]bool{l1: true, other: true}, 60)
		if err != nil {
			return "", nil, err
		}
		if l2 == l1 || l2 == other {
			return "", nil, fmt.Errorf("minority node %s won election", sc.peers[l2].ID)
		}
		if _, err := sc.proposeKV(ctx, l2, "PUT", "part_maj", "committed"); err != nil {
			return "", nil, err
		}
		sc.healAll()
		if err := sc.syncCluster(ctx, 14); err != nil {
			return "", nil, err
		}
		if err := sc.verifyAllStoresEqual(); err != nil {
			return "", nil, err
		}
		dropped := sc.net.packetsDropped.Load()
		report.Invariants["network_partitions"] = true
		return fmt.Sprintf("Majority committed during asymmetric partition + 20%% packet loss (%d RPCs dropped); healed all 5 replicas to commit=%d.", dropped, newL.Status().CommitIndex),
			map[string]any{"packets_dropped": dropped, "commit_index": newL.Status().CommitIndex}, nil
	})

	// 11. Snapshot Recovery & WAL Compaction
	runCheck("snapshot_recovery", "Snapshot Recovery", "durability", func() (string, map[string]any, error) {
		tmpDir, err := os.MkdirTemp("", "raft-verify-snap-*")
		if err != nil {
			return "", nil, err
		}
		defer os.RemoveAll(tmpDir)

		sc := &simCluster{
			seed:            cfg.Seed + 1111,
			rng:             rand.New(rand.NewSource(cfg.Seed + 1111)),
			net:             newSimNetwork(cfg.Seed + 1111),
			peers:           []Peer{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}},
			nodes:           make([]*Node, 3),
			disks:           make([]storage.Storage, 3),
			stores:          make([]*state.Store, 3),
			leadersByTerm:   map[uint64]string{},
			committedOracle: map[uint64]storage.Entry{},
			appliedOracle:   map[uint64]storage.Entry{},
			termsSeen:       map[uint64]bool{},
		}
		defer sc.stop()
		openNode := func(i int) error {
			dir := fmt.Sprintf("%s%c%s", tmpDir, os.PathSeparator, sc.peers[i].ID)
			w, err := storage.OpenWAL(dir)
			if err != nil {
				return err
			}
			sc.disks[i] = w
			sc.stores[i] = state.NewStore()
			return sc.startNode(i, false)
		}
		for i := 0; i < 3; i++ {
			if err := openNode(i); err != nil {
				return "", nil, err
			}
		}
		li, l, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		lag := (li + 2) % 3
		sc.isolateSet([]int{lag})
		for i := 0; i < 12; i++ {
			if _, err := sc.proposeKV(ctx, li, "PUT", fmt.Sprintf("snap_%d", i), fmt.Sprintf("v%d", i)); err != nil {
				return "", nil, err
			}
		}
		if err := l.TakeSnapshot(); err != nil {
			return "", nil, err
		}
		snapInfo := l.InspectSnapshot()
		if !snapInfo.HasSnapshot || snapInfo.LastIncludedIndex < 12 {
			return "", nil, fmt.Errorf("leader snapshot invalid: %+v", snapInfo)
		}
		if _, err := sc.proposeKV(ctx, li, "PUT", "post_snap_tail", "ok"); err != nil {
			return "", nil, err
		}
		sc.healAll()
		if err := sc.syncCluster(ctx, 18); err != nil {
			return "", nil, err
		}
		// Restart lagging node from WAL + installed snapshot on disk!
		sc.nodes[lag].Stop()
		if w, ok := sc.disks[lag].(*storage.WAL); ok {
			_ = w.Close()
		}
		if err := openNode(lag); err != nil {
			return "", nil, err
		}
		if err := sc.syncCluster(ctx, 10); err != nil {
			return "", nil, err
		}
		if err := sc.verifyAllStoresEqual(); err != nil {
			return "", nil, err
		}
		lagSnap := sc.nodes[lag].InspectSnapshot()
		if !lagSnap.HasSnapshot || lagSnap.LastIncludedIndex != snapInfo.LastIncludedIndex {
			return "", nil, fmt.Errorf("lagging node snapshot mismatch: got %+v, want idx %d", lagSnap, snapInfo.LastIncludedIndex)
		}
		report.Invariants["snapshot_recovery"] = true
		return fmt.Sprintf("Leader compacted WAL at index %d; lagging node installed chunked snapshot + tail and survived WAL+Snapshot disk restart.", snapInfo.LastIncludedIndex),
			map[string]any{"snapshot_index": snapInfo.LastIncludedIndex, "snapshot_bytes": snapInfo.DataBytes, "install_rpcs": l.Diagnostics().InstallSnapshotSent}, nil
	})

	// 12. Deterministic Randomized Fault Simulation
	runCheck("deterministic_fault_simulation", "Deterministic Fault Simulation", "simulation", func() (string, map[string]any, error) {
		sc, err := newSimCluster(5, cfg.Seed, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		faultRng := rand.New(rand.NewSource(cfg.Seed ^ 0x51a7f00d))
		li, _, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		var (
			proposed   int
			committed  int
			partitions int
			restarts   int
			snaps      int
		)
		for round := 0; round < cfg.Rounds; round++ {
			if err := ctx.Err(); err != nil {
				return "", nil, err
			}
			// Inject or heal fault pattern deterministically.
			switch faultRng.Intn(5) {
			case 0: // Partition 1-2 nodes
				cut := faultRng.Intn(5)
				cut2 := (cut + 1 + faultRng.Intn(4)) % 5
				sc.isolateSet([]int{cut, cut2})
				partitions++
			case 1: // Asymmetric link drop + random packet loss
				sc.healAll()
				a, b := faultRng.Intn(5), faultRng.Intn(5)
				if a != b {
					sc.blockDirection(a, b)
				}
				sc.net.mu.Lock()
				sc.net.dropPct = cfg.DropRatePct
				sc.net.mu.Unlock()
				partitions++
			case 2: // Clean heal
				sc.healAll()
			case 3: // Restart a follower preserving its simulated WAL/snapshot
				target := faultRng.Intn(5)
				if sc.nodes[target] != nil && !sc.nodes[target].IsLeader() {
					if err := sc.restartNode(target); err != nil {
						return "", nil, err
					}
					restarts++
				}
			case 4: // Trigger snapshot compaction on current leader if entries accumulated
				if idx, l := sc.leader(); l != nil {
					li = idx
					d := l.Diagnostics()
					if d.Applied > d.SnapshotIndex+3 {
						if err := l.TakeSnapshot(); err == nil {
							snaps++
						}
					}
				}
			}

			// Step cluster deterministically.
			if err := sc.syncCluster(ctx, 12+faultRng.Intn(8)); err != nil {
				return "", nil, err
			}
			if idx, l := sc.leader(); l != nil {
				li = idx
				proposed++
				if _, perr := sc.proposeKVTimeout(ctx, li, "PUT", fmt.Sprintf("sim_%d_%d", cfg.Seed, round), fmt.Sprintf("r%d", round), 80*time.Millisecond); perr == nil {
					committed++
				}
			}
		}

		// Heal completely and verify final quorum progress & convergence across all 5 nodes.
		sc.healAll()
		li, l, err := sc.tickUntilLeader(ctx, 60)
		if err != nil {
			return "", nil, err
		}
		if _, err := sc.proposeKV(ctx, li, "PUT", "sim_final", "converged"); err != nil {
			return "", nil, err
		}
		if err := sc.syncCluster(ctx, 16); err != nil {
			return "", nil, err
		}
		if err := sc.verifyAllStoresEqual(); err != nil {
			return "", nil, err
		}

		simStats.TicksExecuted = sc.ticks
		simStats.ElectionsObserved = sc.electionsSeen
		simStats.TermsObserved = len(sc.termsSeen)
		simStats.HighestTerm = sc.highestTerm
		simStats.ProposalsAttempted = proposed + 1
		simStats.ProposalsCommitted = committed + 1
		simStats.PartitionsInjected = partitions
		simStats.PacketsDropped = sc.net.packetsDropped.Load()
		simStats.RestartsExecuted = restarts
		simStats.SnapshotsInstalled = snaps
		simStats.SafetyChecksRun = sc.safetyAudits

		ev := fmt.Sprintf("Seed %d across %d rounds (%d ticks, %d safety audits, term %d): %d/%d proposals committed under %d partitions, %d dropped RPCs, %d restarts, %d snapshots; final commit=%d converged cleanly.",
			cfg.Seed, cfg.Rounds, sc.ticks, sc.safetyAudits, sc.highestTerm, simStats.ProposalsCommitted, simStats.ProposalsAttempted, partitions, simStats.PacketsDropped, restarts, snaps, l.Status().CommitIndex)
		return ev, map[string]any{
			"ticks":           sc.ticks,
			"highest_term":    sc.highestTerm,
			"safety_audits":   sc.safetyAudits,
			"packets_dropped": simStats.PacketsDropped,
			"final_commit":    l.Status().CommitIndex,
		}, nil
	})

	// 13. Leader Append-Only
	runCheck("leader_append_only", "Leader Append-Only", "safety", func() (string, map[string]any, error) {
		sc, err := newSimCluster(5, cfg.Seed+1313, nil)
		if err != nil {
			return "", nil, err
		}
		defer sc.stop()
		li, l1, err := sc.tickUntilLeader(ctx, 40)
		if err != nil {
			return "", nil, err
		}
		for i := 0; i < 3; i++ {
			if _, err := sc.proposeKV(ctx, li, "PUT", fmt.Sprintf("lao_%d", i), "ok"); err != nil {
				return "", nil, err
			}
		}
		t1 := l1.Status().Term
		// Isolate old leader while proposing an uncommitted write, verifying it only appends during its term.
		sc.isolateSet([]int{li})
		pctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
		_, _ = l1.Propose(pctx, []byte(`{"op":"PUT","key":"lao_iso","value":"temp"}`))
		cancel()
		if err := sc.syncCluster(ctx, 4); err != nil {
			return "", nil, err
		}
		l2Idx, l2, err := sc.tickUntilNewLeader(ctx, t1, map[int]bool{li: true}, 55)
		if err != nil {
			return "", nil, err
		}
		sc.net.mu.Lock()
		sc.net.dropPct = 15
		sc.net.mu.Unlock()
		for i := 0; i < 5; i++ {
			if _, err := sc.proposeKV(ctx, l2Idx, "PUT", fmt.Sprintf("lao_t2_%d", i), "ok"); err != nil {
				return "", nil, err
			}
		}
		if err := l2.TakeSnapshot(); err != nil {
			return "", nil, err
		}
		sc.healAll()
		if err := sc.syncCluster(ctx, 12); err != nil {
			return "", nil, err
		}
		report.Invariants["leader_append_only"] = true
		return fmt.Sprintf("Verified monotonic append-only logs across %d leader terms (%d safety audits, last index %d, compacted at %d).",
				len(sc.leaderLogs), sc.safetyAudits, l2.Diagnostics().LastIndex, l2.InspectSnapshot().LastIncludedIndex),
			map[string]any{"leader_terms": len(sc.leaderLogs), "audits": sc.safetyAudits, "last_index": l2.Diagnostics().LastIndex}, nil
	})

	report.Simulation = simStats
	report.TotalCount = len(report.Checks)
	for _, c := range report.Checks {
		if c.Passed {
			report.PassedCount++
		} else {
			report.FailedCount++
		}
	}
	report.DurationMs = time.Since(suiteStart).Milliseconds()
	if report.FailedCount == 0 {
		report.Overall = "PASSED"
	} else {
		report.Overall = "FAILED"
	}
	return report
}
