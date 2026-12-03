package raft

import (
	"encoding/json"
	"fmt"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

// LogEntrySummary describes one Raft log entry for read-only inspection without
// exposing raw value contents.
type LogEntrySummary struct {
	Index     uint64 `json:"index"`
	Term      uint64 `json:"term"`
	Kind      string `json:"kind"`
	SizeBytes int    `json:"size_bytes"`
	Committed bool   `json:"committed"`
	Applied   bool   `json:"applied"`
	Operation string `json:"operation,omitempty"`
	Key       string `json:"key,omitempty"`
	MemberOp  string `json:"member_op,omitempty"`
	MemberID  string `json:"member_id,omitempty"`
}

// LogInspection is a bounded, read-only view of the node's active in-memory log.
type LogInspection struct {
	NodeID        string            `json:"node_id"`
	Term          uint64            `json:"term"`
	Role          Role              `json:"role"`
	LeaderID      string            `json:"leader_id"`
	BaseIndex     uint64            `json:"base_index"`
	BaseTerm      uint64            `json:"base_term"`
	LastIndex     uint64            `json:"last_index"`
	CommitIndex   uint64            `json:"commit_index"`
	LastApplied   uint64            `json:"last_applied"`
	TotalEntries  int               `json:"total_entries"`
	ReturnedCount int               `json:"returned_count"`
	Entries       []LogEntrySummary `json:"entries"`
}

// SnapshotInspection summarizes the node's latest installed or captured snapshot.
type SnapshotInspection struct {
	HasSnapshot       bool     `json:"has_snapshot"`
	LastIncludedIndex uint64   `json:"last_included_index"`
	LastIncludedTerm  uint64   `json:"last_included_term"`
	DataBytes         int      `json:"data_bytes"`
	ConfigBytes       int      `json:"config_bytes"`
	KeyCount          int      `json:"key_count"`
	Peers             []Peer   `json:"peers,omitempty"`
	OutgoingVoters    []Peer   `json:"outgoing_voters,omitempty"`
	Removed           []string `json:"removed,omitempty"`
}

func entryKindString(k storage.EntryKind) string {
	switch k {
	case storage.EntryCommand:
		return "command"
	case storage.EntryNoop:
		return "noop"
	case storage.EntryConfiguration:
		return "configuration"
	default:
		return fmt.Sprintf("unknown(%d)", k)
	}
}

func summarizeEntry(e storage.Entry, commit, applied uint64) LogEntrySummary {
	s := LogEntrySummary{
		Index:     e.Index,
		Term:      e.Term,
		Kind:      entryKindString(e.Kind),
		SizeBytes: len(e.Data),
		Committed: e.Index <= commit,
		Applied:   e.Index <= applied,
	}
	switch e.Kind {
	case storage.EntryCommand:
		if cmd, err := state.DecodeCommand(e.Data); err == nil {
			s.Operation = string(cmd.Op)
			s.Key = cmd.Key
		}
	case storage.EntryConfiguration:
		var me membershipEntry
		if err := json.Unmarshal(e.Data, &me); err == nil {
			s.MemberOp = me.Operation
			if me.Peer != nil && me.Peer.ID != "" {
				s.MemberID = me.Peer.ID
			} else {
				s.MemberID = me.ID
			}
		}
	}
	return s
}

// InspectLog returns up to limit entries starting at or after fromIndex.
// If fromIndex == 0, it returns the most recent limit entries (default 100, max 500).
func (n *Node) InspectLog(fromIndex uint64, limit int) LogInspection {
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	base := n.baseLocked()
	last := n.lastLocked()
	total := len(n.log) - 1
	out := LogInspection{
		NodeID:       n.c.ID,
		Term:         n.hard.Term,
		Role:         n.role,
		LeaderID:     n.leader,
		BaseIndex:    base,
		BaseTerm:     n.log[0].Term,
		LastIndex:    last,
		CommitIndex:  n.commit,
		LastApplied:  n.applied,
		TotalEntries: total,
		Entries:      []LogEntrySummary{},
	}
	if total <= 0 {
		return out
	}
	startSlot := 1
	endSlot := len(n.log)
	if fromIndex == 0 {
		if total > limit {
			startSlot = len(n.log) - limit
		}
	} else {
		if fromIndex > base {
			delta := int(fromIndex - base)
			if delta < len(n.log) {
				startSlot = delta
			} else {
				startSlot = len(n.log)
			}
		}
		if startSlot+limit < endSlot {
			endSlot = startSlot + limit
		}
	}
	for i := startSlot; i < endSlot; i++ {
		out.Entries = append(out.Entries, summarizeEntry(n.log[i], n.commit, n.applied))
	}
	out.ReturnedCount = len(out.Entries)
	return out
}

// InspectSnapshot returns metadata about the node's latest snapshot without
// returning full KV payloads.
func (n *Node) InspectSnapshot() SnapshotInspection {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.snapshot == nil {
		return SnapshotInspection{}
	}
	info := SnapshotInspection{
		HasSnapshot:       true,
		LastIncludedIndex: n.snapshot.LastIncludedIndex,
		LastIncludedTerm:  n.snapshot.LastIncludedTerm,
		DataBytes:         len(n.snapshot.Data),
		ConfigBytes:       len(n.snapshot.Configuration),
	}
	var payload struct {
		Data map[string]string `json:"data"`
	}
	if err := json.Unmarshal(n.snapshot.Data, &payload); err == nil {
		info.KeyCount = len(payload.Data)
	}
	if members, err := snapshotMembership(n.snapshot.Configuration, n.c.Peers); err == nil {
		info.Peers = append([]Peer(nil), members.Current...)
		info.OutgoingVoters = append([]Peer(nil), members.Outgoing...)
		info.Removed = append([]string(nil), members.Removed...)
	}
	return info
}
