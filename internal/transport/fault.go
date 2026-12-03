package transport

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
)

// FaultRule describes one temporary experiment on a node. Partition affects
// both directions. Link shaping affects outbound RPCs to Peer (empty means all).
type FaultRule struct {
	Action string `json:"action"`
	Peer   string `json:"peer,omitempty"`
	TTL    int    `json:"ttl_seconds,omitempty"`
	Delay  int    `json:"delay_ms,omitempty"`
	Jitter int    `json:"jitter_ms,omitempty"`
	Drop   int    `json:"drop_percent,omitempty"`
}

// FaultStatus reports the currently active fault experiment on a node.
type FaultStatus struct {
	Active      bool   `json:"active"`
	Action      string `json:"action,omitempty"`
	Peer        string `json:"peer,omitempty"`
	DelayMS     int    `json:"delay_ms,omitempty"`
	JitterMS    int    `json:"jitter_ms,omitempty"`
	DropPercent int    `json:"drop_percent,omitempty"`
	RemainingMS int64  `json:"remaining_ms,omitempty"`
}

type Faults struct {
	Client  raft.Transport
	Server  raft.RPCHandler
	mu      sync.Mutex
	rule    FaultRule
	expires time.Time
	changed chan struct{}
}

// Active returns a snapshot of the node's active fault rule, if any.
func (f *Faults) Active() FaultStatus {
	if f == nil {
		return FaultStatus{}
	}
	f.mu.Lock()
	r := f.rule
	remaining := time.Until(f.expires)
	f.mu.Unlock()
	if remaining <= 0 || r.Action == "" || r.Action == "heal" {
		return FaultStatus{}
	}
	return FaultStatus{
		Active:      true,
		Action:      r.Action,
		Peer:        r.Peer,
		DelayMS:     r.Delay,
		JitterMS:    r.Jitter,
		DropPercent: r.Drop,
		RemainingMS: remaining.Milliseconds(),
	}
}

func (f *Faults) Configure(r FaultRule) error {
	switch r.Action {
	case "heal":
	case "partition", "shape":
		if r.TTL < 1 || r.TTL > 120 || r.Delay < 0 || r.Delay > 5000 || r.Jitter < 0 || r.Jitter > 5000 || r.Drop < 0 || r.Drop > 100 {
			return errors.New("TTL must be 1–120 seconds, delay and jitter 0–5000 ms, and drop 0–100 percent")
		}
	default:
		return errors.New("unknown fault action")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.changed != nil {
		close(f.changed)
	}
	f.changed = make(chan struct{})
	f.rule = r
	f.expires = time.Now().Add(time.Duration(r.TTL) * time.Second)
	return nil
}

func (f *Faults) before(ctx context.Context, peer string, inbound bool) error {
	f.mu.Lock()
	r, remaining, changed := f.rule, time.Until(f.expires), f.changed
	f.mu.Unlock()
	if remaining <= 0 || (r.Peer != "" && r.Peer != peer) {
		return ctx.Err()
	}
	if r.Action == "partition" {
		return errors.New("demo partition")
	}
	if inbound || r.Action != "shape" {
		return ctx.Err()
	}
	if rand.IntN(100) < r.Drop {
		return errors.New("demo RPC dropped")
	}
	delay := time.Duration(r.Delay+rand.IntN(r.Jitter+1)) * time.Millisecond
	if delay == 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(min(delay, remaining))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-changed:
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func (f *Faults) SendAppendEntries(ctx context.Context, p raft.Peer, r raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	if err := f.before(ctx, p.ID, false); err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	return f.Client.SendAppendEntries(ctx, p, r)
}

func (s faultServer) AppendEntries(ctx context.Context, r raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	if err := s.f.before(ctx, r.LeaderID, true); err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	return s.f.Server.AppendEntries(ctx, r)
}

func (f *Faults) SendRequestVote(ctx context.Context, p raft.Peer, r raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	if err := f.before(ctx, p.ID, false); err != nil {
		return raft.RequestVoteResponse{}, err
	}
	return f.Client.SendRequestVote(ctx, p, r)
}

func (s faultServer) RequestVote(ctx context.Context, r raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	if err := s.f.before(ctx, r.CandidateID, true); err != nil {
		return raft.RequestVoteResponse{}, err
	}
	return s.f.Server.RequestVote(ctx, r)
}

func (f *Faults) SendInstallSnapshot(ctx context.Context, p raft.Peer, r raft.InstallSnapshotRequest) (raft.InstallSnapshotResponse, error) {
	if err := f.before(ctx, p.ID, false); err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	return f.Client.SendInstallSnapshot(ctx, p, r)
}

func (s faultServer) InstallSnapshot(ctx context.Context, r raft.InstallSnapshotRequest) (raft.InstallSnapshotResponse, error) {
	if err := s.f.before(ctx, r.LeaderID, true); err != nil {
		return raft.InstallSnapshotResponse{}, err
	}
	return s.f.Server.InstallSnapshot(ctx, r)
}

func (f *Faults) JoinCluster(ctx context.Context, p raft.Peer, r raft.JoinClusterRequest) (raft.JoinClusterResponse, error) {
	if err := f.before(ctx, p.ID, false); err != nil {
		return raft.JoinClusterResponse{}, err
	}
	return f.Client.JoinCluster(ctx, p, r)
}

func (s faultServer) JoinCluster(ctx context.Context, r raft.JoinClusterRequest) (raft.JoinClusterResponse, error) {
	if err := s.f.before(ctx, r.Peer.ID, true); err != nil {
		return raft.JoinClusterResponse{}, err
	}
	return s.f.Server.JoinCluster(ctx, r)
}

type faultServer struct{ f *Faults }

func (f *Faults) Inbound() raft.RPCHandler { return faultServer{f} }
