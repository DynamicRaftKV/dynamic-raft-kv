package observability

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
)

// TraceStage captures one timestamped milestone in a client request's lifecycle.
type TraceStage struct {
	Stage      string         `json:"stage"`
	Timestamp  time.Time      `json:"timestamp"`
	NodeID     string         `json:"node_id,omitempty"`
	DurationNs int64          `json:"duration_ns,omitempty"`
	Details    map[string]any `json:"details,omitempty"`
}

// RequestTrace records the end-to-end progression of a single PUT, GET, or DELETE.
type RequestTrace struct {
	RequestID       string       `json:"request_id"`
	Method          string       `json:"method"`
	Key             string       `json:"key"`
	NodeID          string       `json:"node_id,omitempty"`
	LogIndex        uint64       `json:"log_index,omitempty"`
	Term            uint64       `json:"term,omitempty"`
	HTTPStatus      int          `json:"http_status,omitempty"`
	RedirectTarget  string       `json:"redirect_target,omitempty"`
	Error           string       `json:"error,omitempty"`
	StartedAt       time.Time    `json:"started_at"`
	FinishedAt      *time.Time   `json:"finished_at,omitempty"`
	TotalDurationNs int64        `json:"total_duration_ns,omitempty"`
	Outcome         string       `json:"outcome"`
	Stages          []TraceStage `json:"stages"`
}

type walAppendRecord struct {
	firstIndex uint64
	lastIndex  uint64
	timestamp  time.Time
	durationNs int64
	nodeID     string
}

// TraceStore correlates HTTP request milestones with Raft consensus events in a
// bounded ring buffer without storing client value payloads.
type TraceStore struct {
	mu       sync.Mutex
	capacity int
	order    []string
	byID     map[string]*RequestTrace
	walLog   []walAppendRecord
}

// NewTraceStore creates a bounded TraceStore (defaults to 512 traces).
func NewTraceStore(capacity int) *TraceStore {
	if capacity <= 0 {
		capacity = 512
	}
	return &TraceStore{
		capacity: capacity,
		byID:     make(map[string]*RequestTrace),
	}
}

func (s *TraceStore) getOrCreateLocked(requestID string, at time.Time) *RequestTrace {
	if tr, ok := s.byID[requestID]; ok {
		return tr
	}
	if len(s.order) >= s.capacity {
		evict := s.order[0]
		s.order = s.order[1:]
		delete(s.byID, evict)
	}
	tr := &RequestTrace{
		RequestID: requestID,
		StartedAt: at,
		Outcome:   "in_flight",
	}
	s.order = append(s.order, requestID)
	s.byID[requestID] = tr
	return tr
}

// BeginRequest records HTTP request arrival.
func (s *TraceStore) BeginRequest(requestID, method, key string, at time.Time) {
	if s == nil || requestID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tr := s.getOrCreateLocked(requestID, at)
	tr.Method = method
	tr.Key = key
	if tr.StartedAt.IsZero() || at.Before(tr.StartedAt) {
		tr.StartedAt = at
	}
	tr.Stages = append(tr.Stages, TraceStage{Stage: "received", Timestamp: at})
}

// MarkEncoded records completion of command validation and JSON encoding.
func (s *TraceStore) MarkEncoded(requestID string, at time.Time) {
	if s == nil || requestID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tr := s.getOrCreateLocked(requestID, at)
	tr.Stages = append(tr.Stages, TraceStage{Stage: "encoded", Timestamp: at})
}

// EndRequest records HTTP response completion and final outcome.
func (s *TraceStore) EndRequest(requestID string, status int, redirect, errMsg string, at time.Time) {
	if s == nil || requestID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tr := s.getOrCreateLocked(requestID, at)
	tr.HTTPStatus = status
	tr.RedirectTarget = redirect
	tr.Error = errMsg
	fin := at
	tr.FinishedAt = &fin
	if !tr.StartedAt.IsZero() {
		tr.TotalDurationNs = at.Sub(tr.StartedAt).Nanoseconds()
	}
	switch {
	case status == http.StatusOK || status == http.StatusNotFound || status == http.StatusAccepted:
		tr.Outcome = "committed"
	case status == http.StatusTemporaryRedirect:
		tr.Outcome = "redirected"
	case status == http.StatusGatewayTimeout:
		tr.Outcome = "timed_out"
	case status >= 400 && status < 500:
		tr.Outcome = "rejected"
	default:
		tr.Outcome = "error"
	}
	details := map[string]any{"http_status": status}
	if redirect != "" {
		details["redirect_target"] = redirect
	}
	if errMsg != "" {
		details["error"] = errMsg
	}
	tr.Stages = append(tr.Stages, TraceStage{
		Stage:      "responded",
		Timestamp:  at,
		DurationNs: tr.TotalDurationNs,
		Details:    details,
	})
}

// IngestEvent correlates a Raft event onto any matching traced request.
func (s *TraceStore) IngestEvent(ev raft.Event) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if ev.Type == "wal_entries_appended" {
		firstIdx := toUint64(ev.Attributes["first_index"])
		lastIdx := toUint64(ev.Attributes["last_index"])
		if firstIdx > 0 && lastIdx >= firstIdx {
			s.walLog = append(s.walLog, walAppendRecord{
				firstIndex: firstIdx,
				lastIndex:  lastIdx,
				timestamp:  ev.Timestamp,
				durationNs: ev.DurationNs,
				nodeID:     ev.NodeID,
			})
			if len(s.walLog) > 128 {
				s.walLog = s.walLog[len(s.walLog)-128:]
			}
			for _, id := range s.order {
				tr := s.byID[id]
				if tr.LogIndex >= firstIdx && tr.LogIndex <= lastIdx && tr.NodeID == ev.NodeID && !hasStage(tr, "wal_appended") {
					tr.Stages = append(tr.Stages, TraceStage{
						Stage:      "wal_appended",
						Timestamp:  ev.Timestamp,
						NodeID:     ev.NodeID,
						DurationNs: ev.DurationNs,
						Details:    map[string]any{"log_index": tr.LogIndex},
					})
				}
			}
		}
		return
	}

	if ev.RequestID == "" {
		return
	}
	switch ev.Type {
	case "proposal_accepted", "append_entries_sent", "append_entries_response", "request_committed", "entry_applied", "proposal_rejected", "proposal_timed_out":
	default:
		// Non-KV events (such as membership operations) carry RequestID for log
		// correlation but do not have HTTP KV lifecycle begin/end boundaries.
		return
	}
	tr := s.getOrCreateLocked(ev.RequestID, ev.Timestamp)
	if tr.NodeID == "" {
		tr.NodeID = ev.NodeID
	}
	if ev.Term > 0 {
		tr.Term = ev.Term
	}
	switch ev.Type {
	case "proposal_accepted":
		idx := toUint64(ev.Attributes["log_index"])
		if idx > 0 {
			tr.LogIndex = idx
			for i := len(s.walLog) - 1; i >= 0; i-- {
				w := s.walLog[i]
				if w.nodeID == ev.NodeID && idx >= w.firstIndex && idx <= w.lastIndex && !hasStage(tr, "wal_appended") {
					tr.Stages = append(tr.Stages, TraceStage{
						Stage:      "wal_appended",
						Timestamp:  w.timestamp,
						NodeID:     w.nodeID,
						DurationNs: w.durationNs,
						Details:    map[string]any{"log_index": idx},
					})
					break
				}
			}
		}
		tr.Stages = append(tr.Stages, TraceStage{
			Stage:     "proposed",
			Timestamp: ev.Timestamp,
			NodeID:    ev.NodeID,
			Details:   map[string]any{"log_index": idx, "term": ev.Term},
		})
	case "append_entries_sent":
		if tr.FinishedAt != nil && ev.Timestamp.After(*tr.FinishedAt) {
			return
		}
		// Aggregate repeated heartbeat-interval retries per peer into a single stage.
		for i := range tr.Stages {
			st := &tr.Stages[i]
			if st.Stage == "replication_sent" && st.Details["peer_id"] == ev.PeerID {
				attempts := toUint64(st.Details["attempts"])
				if attempts == 0 {
					attempts = 1
				}
				st.Details["attempts"] = attempts + 1
				return
			}
		}
		tr.Stages = append(tr.Stages, TraceStage{
			Stage:     "replication_sent",
			Timestamp: ev.Timestamp,
			NodeID:    ev.NodeID,
			Details:   map[string]any{"peer_id": ev.PeerID, "entry_count": ev.Attributes["entry_count"], "attempts": uint64(1)},
		})
	case "append_entries_response":
		tr.Stages = append(tr.Stages, TraceStage{
			Stage:      "replicated",
			Timestamp:  ev.Timestamp,
			NodeID:     ev.NodeID,
			DurationNs: ev.DurationNs,
			Details:    map[string]any{"peer_id": ev.PeerID, "success": ev.Attributes["success"], "matched_index": ev.Attributes["matched_index"]},
		})
	case "request_committed":
		tr.Stages = append(tr.Stages, TraceStage{
			Stage:      "committed",
			Timestamp:  ev.Timestamp,
			NodeID:     ev.NodeID,
			DurationNs: ev.DurationNs,
			Details:    map[string]any{"log_index": ev.Attributes["log_index"], "source": ev.Attributes["source"]},
		})
	case "entry_applied":
		tr.Stages = append(tr.Stages, TraceStage{
			Stage:      "applied",
			Timestamp:  ev.Timestamp,
			NodeID:     ev.NodeID,
			DurationNs: ev.DurationNs,
			Details:    map[string]any{"index": ev.Attributes["index"], "kind": ev.Attributes["kind"]},
		})
	case "proposal_rejected", "proposal_timed_out":
		tr.Stages = append(tr.Stages, TraceStage{
			Stage:     ev.Type,
			Timestamp: ev.Timestamp,
			NodeID:    ev.NodeID,
			Details:   map[string]any{"error": ev.Error},
		})
	}
}

func hasStage(tr *RequestTrace, name string) bool {
	for _, st := range tr.Stages {
		if st.Stage == name {
			return true
		}
	}
	return false
}

func toUint64(v any) uint64 {
	switch n := v.(type) {
	case uint64:
		return n
	case int:
		if n > 0 {
			return uint64(n)
		}
	case int64:
		if n > 0 {
			return uint64(n)
		}
	case float64:
		if n > 0 {
			return uint64(n)
		}
	}
	return 0
}

// AttachBus subscribes TraceStore to bus asynchronously until the returned stop func is called.
func (s *TraceStore) AttachBus(bus *raft.EventBus) func() {
	if s == nil || bus == nil {
		return func() {}
	}
	replay, _, _, sub := bus.Subscribe(0, 512)
	for _, ev := range replay {
		s.IngestEvent(ev)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ev := range sub.Events {
			s.IngestEvent(ev)
		}
	}()
	return func() {
		sub.Cancel()
		<-done
	}
}

// List returns traces newest-first (optionally filtered by requestID).
func (s *TraceStore) List(requestID string, limit int) []RequestTrace {
	if s == nil {
		return []RequestTrace{}
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > s.capacity {
		limit = s.capacity
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if requestID != "" {
		tr, ok := s.byID[requestID]
		if !ok {
			return []RequestTrace{}
		}
		cp := *tr
		cp.Stages = sortedTraceStages(tr.Stages)
		return []RequestTrace{cp}
	}
	out := make([]RequestTrace, 0, min(limit, len(s.order)))
	for i := len(s.order) - 1; i >= 0 && len(out) < limit; i-- {
		tr := s.byID[s.order[i]]
		cp := *tr
		cp.Stages = sortedTraceStages(tr.Stages)
		out = append(out, cp)
	}
	return out
}

func stageCausalRank(name string) int {
	switch name {
	case "received":
		return 0
	case "encoded":
		return 1
	case "wal_appended":
		return 2
	case "proposed":
		return 3
	case "replication_sent":
		return 4
	case "replicated":
		return 5
	case "committed":
		return 6
	case "applied":
		return 7
	case "proposal_rejected", "proposal_timed_out":
		return 8
	case "responded":
		return 9
	default:
		return 10
	}
}

func sortedTraceStages(stages []TraceStage) []TraceStage {
	out := append([]TraceStage(nil), stages...)
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].Timestamp.Equal(out[j].Timestamp) {
			return out[i].Timestamp.Before(out[j].Timestamp)
		}
		return stageCausalRank(out[i].Stage) < stageCausalRank(out[j].Stage)
	})
	return out
}

// ParseEventFilter builds a predicate from ?category=...&exclude_heartbeats=true.
func ParseEventFilter(r *http.Request) func(raft.Event) bool {
	catsRaw := strings.TrimSpace(r.URL.Query().Get("category"))
	nodeFilter := strings.TrimSpace(r.URL.Query().Get("node"))
	excludeHeartbeats := r.URL.Query().Get("exclude_heartbeats") == "true" || r.URL.Query().Get("exclude_heartbeats") == "1"
	var cats map[string]bool
	if catsRaw != "" {
		cats = make(map[string]bool)
		for _, part := range strings.Split(catsRaw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				cats[p] = true
			}
		}
	}
	return func(ev raft.Event) bool {
		if excludeHeartbeats && (ev.Type == "heartbeat_sent" || ev.Type == "heartbeat_received" || ev.Type == "heartbeat_response") {
			return false
		}
		if nodeFilter != "" && ev.NodeID != nodeFilter {
			return false
		}
		if len(cats) > 0 && !cats[ev.Category] {
			return false
		}
		return true
	}
}

// ServeSSE streams events from bus with Last-Event-ID replay, drop accounting,
// heartbeat keepalive events, and WriteTimeout removal for long-lived connections.
func ServeSSE(w http.ResponseWriter, r *http.Request, bus *raft.EventBus, filter func(raft.Event) bool, heartbeatInterval time.Duration) {
	if bus == nil {
		http.Error(w, "event stream unavailable", http.StatusServiceUnavailable)
		return
	}
	if heartbeatInterval <= 0 {
		heartbeatInterval = 5 * time.Second
	}
	rc := http.NewResponseController(w)
	if err := rc.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		http.Error(w, "failed to configure stream deadline", http.StatusInternalServerError)
		return
	}

	var sinceID uint64
	rawSince := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if rawSince == "" {
		rawSince = strings.TrimSpace(r.URL.Query().Get("since"))
	}
	if rawSince != "" {
		parsed, err := strconv.ParseUint(rawSince, 10, 64)
		if err != nil {
			http.Error(w, "invalid Last-Event-ID or since parameter", http.StatusBadRequest)
			return
		}
		sinceID = parsed
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	replay, gap, evictedBefore, sub := bus.Subscribe(sinceID, 512)
	defer sub.Cancel()
	// A new dashboard displays a bounded recent feed. Reconnects still replay
	// every retained event after the explicit cursor.
	const dashboardHistory = 400
	if rawSince == "" && r.URL.Query().Get("initial") == "recent" && len(replay) > dashboardHistory {
		replay = replay[len(replay)-dashboardHistory:]
	}

	flush := func() error {
		err := rc.Flush()
		if errors.Is(err, http.ErrNotSupported) {
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
				return nil
			}
			return nil
		}
		return err
	}

	writeFrame := func(id uint64, eventName string, payload any) error {
		data, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		if id > 0 {
			if _, err := fmt.Fprintf(w, "id: %d\n", id); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, data); err != nil {
			return err
		}
		return nil
	}

	if _, err := fmt.Fprint(w, ": connected\n\n"); err != nil {
		return
	}
	if gap {
		stats := bus.Stats()
		if err := writeFrame(0, "stream_gap", map[string]any{
			"requested_since": sinceID,
			"evicted_before":  evictedBefore,
			"oldest_id":       stats.OldestID,
		}); err != nil {
			return
		}
	}
	for _, ev := range replay {
		if filter == nil || filter(ev) {
			if err := writeFrame(ev.ID, "raft_event", ev); err != nil {
				return
			}
		}
	}
	if err := flush(); err != nil {
		return
	}

	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-sub.Events:
			if !ok {
				return
			}
			if dropped := sub.Dropped.Swap(0); dropped > 0 {
				if err := writeFrame(0, "events_dropped", map[string]any{"dropped": dropped}); err != nil {
					return
				}
			}
			if filter == nil || filter(ev) {
				if err := writeFrame(ev.ID, "raft_event", ev); err != nil {
					return
				}
			}
			// Drain any immediately buffered events before flushing.
			for drained := 0; drained < 32; drained++ {
				select {
				case nextEv, ok := <-sub.Events:
					if !ok {
						_ = flush()
						return
					}
					if filter == nil || filter(nextEv) {
						if err := writeFrame(nextEv.ID, "raft_event", nextEv); err != nil {
							return
						}
					}
				default:
					drained = 32
				}
			}
			if err := flush(); err != nil {
				return
			}
		case <-ticker.C:
			stats := bus.Stats()
			if err := writeFrame(0, "heartbeat", map[string]any{
				"timestamp": time.Now().UTC(),
				"stats":     stats,
			}); err != nil {
				return
			}
			if err := flush(); err != nil {
				return
			}
		}
	}
}
