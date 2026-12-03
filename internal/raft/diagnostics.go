package raft

import (
	"maps"
	"sort"
	"time"
)

// PeerReplication summarizes leader-tracked synchronization state for one peer.
type PeerReplication struct {
	MatchIndex uint64 `json:"match_index"`
	NextIndex  uint64 `json:"next_index"`
	Inflight   bool   `json:"inflight"`
	Learner    bool   `json:"learner"`
}

// TimingMetric summarizes measured durations in nanoseconds for real operations.
type TimingMetric struct {
	Count   uint64 `json:"count"`
	LastNs  int64  `json:"last_ns"`
	TotalNs int64  `json:"total_ns"`
	MaxNs   int64  `json:"max_ns"`
	AvgNs   int64  `json:"avg_ns"`
}

func (t *TimingMetric) record(d time.Duration) {
	ns := d.Nanoseconds()
	if ns < 0 {
		ns = 0
	}
	t.Count++
	t.LastNs = ns
	t.TotalNs += ns
	if ns > t.MaxNs {
		t.MaxNs = ns
	}
	t.AvgNs = t.TotalNs / int64(t.Count)
}

// Diagnostics is a local, advisory observation, never proof of quorum or a
// linearizable read. Counters reset on process restart; log indices persist.
type Diagnostics struct {
	ID                                                   string `json:"id"`
	Term                                                 uint64 `json:"term"`
	Leader                                               bool   `json:"leader"`
	Commit, Applied, LastIndex, SnapshotIndex            uint64
	Pending                                              int `json:"pending"`
	UncommittedEntries, UncommittedBytes                 uint64
	Accepted, Rejected, TimedOut, Elections, Leaderships uint64
	Stopped                                              bool                       `json:"stopped"`
	AppendEntriesSent                                    uint64                     `json:"append_entries_sent"`
	AppendEntriesFailed                                  uint64                     `json:"append_entries_failed"`
	HeartbeatsSent                                       uint64                     `json:"heartbeats_sent"`
	RequestVoteSent                                      uint64                     `json:"request_vote_sent"`
	InstallSnapshotSent                                  uint64                     `json:"install_snapshot_sent"`
	InstallSnapshotFailed                                uint64                     `json:"install_snapshot_failed"`
	WALHardState                                         TimingMetric               `json:"wal_hard_state"`
	WALAppend                                            TimingMetric               `json:"wal_append"`
	WALCompact                                           TimingMetric               `json:"wal_compact"`
	SnapshotDuration                                     TimingMetric               `json:"snapshot_duration"`
	CommitLatency                                        TimingMetric               `json:"commit_latency"`
	ElectionDuration                                     TimingMetric               `json:"election_duration"`
	PeerProgress                                         map[string]PeerReplication `json:"peer_progress,omitempty"`
	RetiredIDs                                           []string                   `json:"retired_ids,omitempty"`
}

func (n *Node) uncommittedBytesLocked() uint64 {
	var size uint64
	for i := n.commit + 1; i <= n.lastLocked(); i++ {
		size += uint64(len(n.entryLocked(i).Data)) + 64
	}
	return size
}

func (n *Node) admitLocked(size int) error {
	if len(n.pending) >= n.c.MaxPendingProposals || n.lastLocked()-n.commit >= n.c.MaxUncommittedEntries || uint64(size)+64 > n.c.MaxUncommittedBytes || n.uncommittedBytesLocked() > n.c.MaxUncommittedBytes-uint64(size)-64 {
		n.rejected++
		return ErrBusy
	}
	return nil
}

func (n *Node) Diagnostics() Diagnostics {
	n.mu.Lock()
	defer n.mu.Unlock()
	var progress map[string]PeerReplication
	if n.role == Leader && len(n.peers) > 0 {
		progress = make(map[string]PeerReplication, len(n.peers))
		for id, p := range n.peers {
			progress[id] = PeerReplication{
				MatchIndex: n.match[id],
				NextIndex:  n.next[id],
				Inflight:   n.inflight[id],
				Learner:    p.Learner,
			}
		}
	}
	var retired []string
	if len(n.members.Removed) > 0 {
		retired = append([]string(nil), n.members.Removed...)
		sort.Strings(retired)
	}
	return Diagnostics{
		ID:                    n.c.ID,
		Term:                  n.hard.Term,
		Leader:                n.role == Leader,
		Commit:                n.commit,
		Applied:               n.applied,
		LastIndex:             n.lastLocked(),
		SnapshotIndex:         n.baseLocked(),
		Pending:               len(n.pending),
		UncommittedEntries:    n.lastLocked() - n.commit,
		UncommittedBytes:      n.uncommittedBytesLocked(),
		Accepted:              n.accepted,
		Rejected:              n.rejected,
		TimedOut:              n.timedOut,
		Elections:             n.elections,
		Leaderships:           n.leaderships,
		Stopped:               n.err != nil,
		AppendEntriesSent:     n.appendEntriesSent,
		AppendEntriesFailed:   n.appendEntriesFailed,
		HeartbeatsSent:        n.heartbeatsSent,
		RequestVoteSent:       n.requestVoteSent,
		InstallSnapshotSent:   n.installSnapshotSent,
		InstallSnapshotFailed: n.installSnapshotFailed,
		WALHardState:          n.walHardState,
		WALAppend:             n.walAppend,
		WALCompact:            n.walCompact,
		SnapshotDuration:      n.snapshotDuration,
		CommitLatency:         n.commitLatency,
		ElectionDuration:      n.electionDuration,
		PeerProgress:          progress,
		RetiredIDs:            retired,
	}
}

func (n *Node) eventLocked(event string, attrs ...any) {
	if n.c.Logger != nil {
		n.c.Logger.Info(event, append([]any{"node", n.c.ID, "term", n.hard.Term, "role", n.role, "leader", n.leader, "commit", n.commit, "applied", n.applied}, attrs...)...)
	}
}

func (n *Node) emitLocked(category, eventType, peerID, reqID string, dur time.Duration, err error, attrs map[string]any) {
	if n.c.Events == nil {
		return
	}
	var errMsg string
	if err != nil {
		errMsg = err.Error()
	}
	var cloned map[string]any
	if len(attrs) > 0 {
		cloned = maps.Clone(attrs)
	}
	n.c.Events.Emit(Event{
		Timestamp:  time.Now().UTC(),
		NodeID:     n.c.ID,
		Type:       eventType,
		Category:   category,
		Term:       n.hard.Term,
		Role:       n.role,
		LeaderID:   n.leader,
		Commit:     n.commit,
		Applied:    n.applied,
		LastIndex:  n.lastLocked(),
		PeerID:     peerID,
		RequestID:  reqID,
		DurationNs: dur.Nanoseconds(),
		Error:      errMsg,
		Attributes: cloned,
	})
}

func (n *Node) emitSnapshot(ev Event) {
	if n.c.Events == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	ev.NodeID = n.c.ID
	n.c.Events.Emit(ev)
}

// recordCommitLocked records replication progress before application. The caller
// has already established the matched prefix or current-term quorum. Snapshot
// installation and startup recovery have their own events and are not counted
// as replicated commit advances. Requires n.mu.
func (n *Node) recordCommitLocked(index uint64, source string) {
	previous := n.commit
	n.commit = index
	n.eventLocked("commit_advanced", "previous_commit", previous, "source", source)
	var firstReqID string
	for idx := previous + 1; idx <= index; idx++ {
		if t, ok := n.proposalAt[idx]; ok {
			n.commitLatency.record(time.Since(t))
		}
		if reqID := n.requestIDs[idx]; reqID != "" {
			if firstReqID == "" {
				firstReqID = reqID
			}
			var commitDur time.Duration
			if t, ok := n.proposalAt[idx]; ok {
				commitDur = time.Since(t)
			}
			n.emitLocked("commit", "request_committed", "", reqID, commitDur, nil, map[string]any{"log_index": idx, "source": source})
		}
	}
	n.emitLocked("commit", "commit_advanced", "", firstReqID, 0, nil, map[string]any{"previous_commit": previous, "commit": index, "source": source})
}
