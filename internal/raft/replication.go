package raft

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

func (n *Node) AppendEntries(ctx context.Context, r AppendEntriesRequest) (AppendEntriesResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	resp := func(ok bool, err error) (AppendEntriesResponse, error) {
		return AppendEntriesResponse{Term: n.hard.Term, Success: ok}, err
	}
	if err := ctx.Err(); err != nil {
		return resp(false, err)
	}
	if n.err != nil {
		return resp(false, n.err)
	}
	if !n.voter(r.LeaderID) || r.Term < n.hard.Term || r.Term == 0 {
		return resp(false, nil)
	}
	if err := n.followLocked(r.Term, r.LeaderID); err != nil {
		return resp(false, err)
	}
	n.resetElectionLocked()
	isHeartbeat := len(r.Entries) == 0
	if n.c.Joining && n.snapshot == nil {
		n.emitLocked("replication", "append_entries_rejected", r.LeaderID, "", 0, nil, map[string]any{"reason": "joining_needs_snapshot", "entry_count": len(r.Entries)})
		return resp(false, nil)
	}
	if r.PrevLogIndex < n.baseLocked() || r.PrevLogIndex > n.lastLocked() || n.entryLocked(r.PrevLogIndex).Term != r.PrevLogTerm {
		n.emitLocked("replication", "append_entries_rejected", r.LeaderID, "", 0, nil, map[string]any{"reason": "log_mismatch", "prev_log_index": r.PrevLogIndex, "prev_log_term": r.PrevLogTerm, "entry_count": len(r.Entries)})
		return resp(false, nil)
	}
	prev := r.PrevLogTerm
	for i, e := range r.Entries {
		if len(e.Data) > MaxCommandBytes {
			return resp(false, ErrProposalTooLarge)
		}
		if e.Index != r.PrevLogIndex+uint64(i)+1 || e.Term == 0 || e.Term < prev || e.Term > r.Term {
			return resp(false, errors.New("raft: invalid append batch"))
		}
		if e.Kind != storage.EntryCommand && e.Kind != storage.EntryNoop && e.Kind != storage.EntryConfiguration {
			return resp(false, ErrUnsupported)
		}
		prev = e.Term
	}
	for i, e := range r.Entries {
		if e.Index > n.lastLocked() || n.entryLocked(e.Index).Term != e.Term {
			if e.Index <= n.commit {
				return resp(false, errors.New("raft: conflicting committed entry"))
			}
			if err := n.appendLocked(r.Entries[i:]); err != nil {
				return resp(false, err)
			}
			break
		}
	}
	if isHeartbeat {
		n.emitLocked("replication", "heartbeat_received", r.LeaderID, "", 0, nil, map[string]any{"prev_log_index": r.PrevLogIndex, "leader_commit": r.LeaderCommit})
	} else {
		n.emitLocked("replication", "append_entries_received", r.LeaderID, "", 0, nil, map[string]any{"prev_log_index": r.PrevLogIndex, "entry_count": len(r.Entries), "leader_commit": r.LeaderCommit})
	}
	// Only this request's matched prefix is known to agree with the leader.
	bound := r.PrevLogIndex + uint64(len(r.Entries))
	if r.LeaderCommit < bound {
		bound = r.LeaderCommit
	}
	if bound > n.commit {
		n.recordCommitLocked(bound, "leader_append")
		if err := n.applyLocked(); err != nil {
			return resp(false, err)
		}
	}
	return resp(true, nil)
}

func (n *Node) replicate(ctx context.Context) {
	var wg sync.WaitGroup
	for _, p := range n.peerList() {
		if p.ID == n.c.ID {
			continue
		}
		wg.Add(1)
		go func(p Peer) {
			defer wg.Done()
			n.mu.Lock()
			if n.err != nil || n.role != Leader || n.inflight[p.ID] {
				n.mu.Unlock()
				return
			}
			n.inflight[p.ID] = true
			next := n.next[p.ID]
			if next <= n.baseLocked() {
				s, term := copySnapshot(n.snapshot), n.hard.Term
				n.mu.Unlock()
				n.sendSnapshot(ctx, p, term, s)
				return
			}
			prev := n.entryLocked(next - 1)
			// Leave wire-encoding headroom below gRPC's default 4 MiB receive
			// limit. Catch-up proceeds over successive heartbeat batches.
			end, size := next, 0
			for end <= n.lastLocked() && end-next < 128 {
				cost := len(n.entryLocked(end).Data) + 64
				if size+cost > 2*MaxCommandBytes {
					break
				}
				size += cost
				end++
			}
			r := AppendEntriesRequest{Term: n.hard.Term, LeaderID: n.c.ID, PrevLogIndex: prev.Index, PrevLogTerm: prev.Term, Entries: copyEntries(n.log[next-n.baseLocked() : end-n.baseLocked()]), LeaderCommit: n.commit}
			isHeartbeat := len(r.Entries) == 0
			var batchReqID string
			for idx := next; idx < end; idx++ {
				if id := n.requestIDs[idx]; id != "" {
					batchReqID = id
				}
			}
			n.appendEntriesSent++
			if isHeartbeat {
				n.heartbeatsSent++
				n.emitLocked("rpc", "heartbeat_sent", p.ID, "", 0, nil, map[string]any{"prev_log_index": r.PrevLogIndex, "leader_commit": r.LeaderCommit})
			} else {
				n.emitLocked("rpc", "append_entries_sent", p.ID, batchReqID, 0, nil, map[string]any{"prev_log_index": r.PrevLogIndex, "entry_count": len(r.Entries), "leader_commit": r.LeaderCommit})
			}
			n.mu.Unlock()
			rpc, cancel := n.rpcContext(ctx)
			defer cancel()
			start := time.Now()
			resp, err := n.c.Transport.SendAppendEntries(rpc, p, r)
			dur := time.Since(start)
			n.mu.Lock()
			defer n.mu.Unlock()
			n.inflight[p.ID] = false
			if err != nil {
				n.appendEntriesFailed++
				n.emitLocked("error", "rpc_error", p.ID, batchReqID, dur, err, map[string]any{"rpc": "AppendEntries", "heartbeat": isHeartbeat, "entry_count": len(r.Entries)})
				return
			}
			matched := r.PrevLogIndex + uint64(len(r.Entries))
			if isHeartbeat {
				n.emitLocked("replication", "heartbeat_response", p.ID, "", dur, nil, map[string]any{"success": resp.Success, "response_term": resp.Term})
			} else {
				n.emitLocked("replication", "append_entries_response", p.ID, batchReqID, dur, nil, map[string]any{"success": resp.Success, "response_term": resp.Term, "matched_index": matched, "entry_count": len(r.Entries)})
			}
			if n.err != nil {
				return
			}
			if resp.Term > n.hard.Term {
				n.followLocked(resp.Term, "")
				return
			}
			if n.role != Leader || n.hard.Term != r.Term || resp.Term != r.Term {
				return
			}
			if resp.Success {
				if matched > n.match[p.ID] {
					n.match[p.ID] = matched
					n.next[p.ID] = matched + 1
				}
				n.advanceLocked()
			} else if n.next[p.ID] > n.match[p.ID]+1 {
				n.next[p.ID]--
			}
		}(p)
	}
	wg.Wait()
}

func (n *Node) advanceLocked() {
	for i := n.lastLocked(); i > n.commit; i-- {
		if n.entryLocked(i).Term != n.hard.Term {
			continue
		}
		if n.hasQuorumLocked(func(id string) bool { return n.match[id] >= i }) {
			n.recordCommitLocked(i, "quorum")
			n.applyLocked()
			return
		}
	}
}
func (n *Node) applyLocked() error {
	checkpoint := false
	for n.applied < n.commit {
		e := n.entryLocked(n.applied + 1)
		var data []byte
		var err error
		applyStart := time.Now()
		if e.Kind == storage.EntryCommand {
			data, err = n.c.StateMachine.Apply(append([]byte(nil), e.Data...))
		} else if e.Kind == storage.EntryConfiguration {
			n.appliedMembers, err = reduceMembership(n.appliedMembers, e.Data)
			checkpoint = true
		}
		applyDur := time.Since(applyStart)
		if err != nil && !errors.Is(err, state.ErrInvalidCommand) {
			n.emitLocked("error", "apply_error", "", n.requestIDs[e.Index], applyDur, err, map[string]any{"index": e.Index})
			return n.haltLocked(fmt.Errorf("raft apply: %w", err))
		}
		n.applied = e.Index
		reqID := n.requestIDs[e.Index]
		delete(n.requestIDs, e.Index)
		delete(n.proposalAt, e.Index)
		n.emitLocked("apply", "entry_applied", "", reqID, applyDur, err, map[string]any{"index": e.Index, "entry_term": e.Term, "kind": entryKindString(e.Kind)})
		if e.Kind == storage.EntryConfiguration {
			n.emitLocked("membership", "membership_applied", "", reqID, 0, nil, map[string]any{"index": e.Index, "membership_pending": n.configIndex > n.applied || len(n.members.Outgoing) > 0, "peers_count": len(n.members.Current)})
		}
		if ch, ok := n.pending[e.Index]; ok {
			ch <- proposalResult{data: append([]byte(nil), data...), err: err}
			delete(n.pending, e.Index)
		}
	}
	// Fresh joiners need a snapshot containing their admission, including when
	// a different leader takes over before the first transfer succeeds.
	if n.role == Leader {
		for _, p := range n.members.Current {
			if p.Learner && n.match[p.ID] == 0 {
				checkpoint = true
			}
		}
	}
	if checkpoint || (n.c.SnapshotEntries > 0 && n.applied-n.baseLocked() >= n.c.SnapshotEntries) {
		if err := n.takeSnapshotLocked(); err != nil {
			return err
		}
		if n.role == Leader {
			for _, p := range n.members.Current {
				if p.Learner && n.match[p.ID] == 0 {
					n.next[p.ID] = n.baseLocked()
				}
			}
		}
	}
	if n.role == Leader && !n.voter(n.c.ID) && n.configIndex <= n.applied {
		return n.followLocked(n.hard.Term, "")
	}
	return n.finalizeMembershipLocked()
}

func (n *Node) Propose(ctx context.Context, data []byte) ([]byte, error) {
	reqID := RequestIDFromContext(ctx)
	if len(data) > MaxCommandBytes {
		n.emitSnapshot(Event{Category: "error", Type: "proposal_rejected", RequestID: reqID, Error: ErrProposalTooLarge.Error()})
		return nil, ErrProposalTooLarge
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n.mu.Lock()
	if n.err != nil {
		err := n.err
		n.emitLocked("error", "proposal_rejected", "", reqID, 0, err, nil)
		n.mu.Unlock()
		return nil, err
	}
	if n.role != Leader {
		n.emitLocked("error", "proposal_rejected", "", reqID, 0, ErrNotLeader, nil)
		n.mu.Unlock()
		return nil, ErrNotLeader
	}
	if err := n.admitLocked(len(data)); err != nil {
		n.emitLocked("error", "proposal_rejected", "", reqID, 0, err, nil)
		n.mu.Unlock()
		return nil, err
	}
	index := n.lastLocked() + 1
	if err := n.appendLocked([]storage.Entry{{Index: index, Term: n.hard.Term, Kind: storage.EntryCommand, Data: data}}); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	ch := make(chan proposalResult, 1)
	n.pending[index] = ch
	n.proposalAt[index] = time.Now()
	if reqID != "" {
		n.requestIDs[index] = reqID
	}
	n.accepted++
	n.match[n.c.ID] = index
	n.emitLocked("lifecycle", "proposal_accepted", "", reqID, 0, nil, map[string]any{"log_index": index, "size_bytes": len(data)})
	n.advanceLocked()
	n.mu.Unlock()
	// Replication is bounded by the caller and node lifetime. A slow minority
	// must not delay a result already committed by the majority.
	go n.replicate(ctx)
	defer func() {
		n.mu.Lock()
		if n.pending[index] == ch {
			delete(n.pending, index)
		}
		n.mu.Unlock()
	}()
	select {
	case r := <-ch:
		return r.data, r.err
	case <-ctx.Done():
		n.mu.Lock()
		n.timedOut++
		n.emitLocked("error", "proposal_timed_out", "", reqID, 0, ctx.Err(), map[string]any{"log_index": index})
		n.mu.Unlock()
		return nil, ctx.Err()
	}
}
