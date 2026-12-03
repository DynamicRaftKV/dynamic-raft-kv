package observability

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/storage"
)

type options struct {
	wal               *storage.WAL
	bus               *raft.EventBus
	traces            *TraceStore
	heartbeatInterval time.Duration
}

// Option configures optional observability attachments while preserving the
// existing Handler signature.
type Option func(*options)

// WithWAL attaches read-only WAL inspection stats to /debug/raft/wal and /metrics.
func WithWAL(w *storage.WAL) Option { return func(o *options) { o.wal = w } }

// WithEventBus attaches an EventBus for SSE (/events) and /debug/raft/events.
func WithEventBus(b *raft.EventBus) Option { return func(o *options) { o.bus = b } }

// WithTraceStore attaches request trace storage for /debug/raft/traces.
func WithTraceStore(t *TraceStore) Option { return func(o *options) { o.traces = t } }

// WithHeartbeatInterval overrides the SSE heartbeat interval (default 5s).
func WithHeartbeatInterval(d time.Duration) Option {
	return func(o *options) { o.heartbeatInterval = d }
}

// Handler adds read-only diagnostics without introducing networking into raft.
func Handler(node *raft.Node, dataDir string, next http.Handler, opts ...Option) http.Handler {
	var cfg options
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("GET /debug/raft", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(node.Diagnostics())
	})
	mux.HandleFunc("GET /debug/raft/log", func(w http.ResponseWriter, r *http.Request) {
		var from uint64
		if raw := r.URL.Query().Get("from"); raw != "" {
			parsed, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				http.Error(w, "invalid from parameter", http.StatusBadRequest)
				return
			}
			from = parsed
		}
		limit := 100
		if raw := r.URL.Query().Get("limit"); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 {
				http.Error(w, "invalid limit parameter", http.StatusBadRequest)
				return
			}
			limit = parsed
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(node.InspectLog(from, limit))
	})
	mux.HandleFunc("GET /debug/raft/wal", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		var walInfo *storage.WALStats
		if cfg.wal != nil {
			stats := cfg.wal.Inspect()
			walInfo = &stats
		} else {
			walPath := filepath.Join(dataDir, "raft.wal")
			var size int64
			if stat, err := os.Stat(walPath); err == nil {
				size = stat.Size()
			}
			walInfo = &storage.WALStats{
				Dir:           dataDir,
				FilePath:      walPath,
				FileSizeBytes: size,
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"wal":      walInfo,
			"snapshot": node.InspectSnapshot(),
		})
	})
	mux.HandleFunc("GET /debug/raft/events", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if cfg.bus == nil {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"events": []raft.Event{},
				"stats":  raft.EventBusStats{},
			})
			return
		}
		var since uint64
		if raw := r.URL.Query().Get("since"); raw != "" {
			parsed, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				http.Error(w, "invalid since parameter", http.StatusBadRequest)
				return
			}
			since = parsed
		}
		limit := 200
		if raw := r.URL.Query().Get("limit"); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 {
				http.Error(w, "invalid limit parameter", http.StatusBadRequest)
				return
			}
			limit = parsed
		}
		filter := ParseEventFilter(r)
		all, stats := cfg.bus.History(since, 0)
		filtered := make([]raft.Event, 0, len(all))
		for _, ev := range all {
			if filter(ev) {
				filtered = append(filtered, ev)
			}
		}
		if limit > 0 && len(filtered) > limit {
			filtered = filtered[len(filtered)-limit:]
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"events": filtered,
			"stats":  stats,
		})
	})
	mux.HandleFunc("GET /debug/raft/traces", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if cfg.traces == nil {
			_ = json.NewEncoder(w).Encode(map[string]any{"traces": []RequestTrace{}})
			return
		}
		reqID := r.URL.Query().Get("request_id")
		limit := 50
		if raw := r.URL.Query().Get("limit"); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 {
				http.Error(w, "invalid limit parameter", http.StatusBadRequest)
				return
			}
			limit = parsed
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"traces": cfg.traces.List(reqID, limit)})
	})
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, r *http.Request) {
		ServeSSE(w, r, cfg.bus, ParseEventFilter(r), cfg.heartbeatInterval)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if node.Err() != nil {
			http.Error(w, "stopped", 503)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.Header().Set("Cache-Control", "no-store")
		d := node.Diagnostics()
		metric := func(name, kind string, value uint64) {
			fmt.Fprintf(w, "# TYPE raftkv_%s %s\nraftkv_%s %d\n", name, kind, name, value)
		}
		metricInt := func(name, kind string, value int64) {
			fmt.Fprintf(w, "# TYPE raftkv_%s %s\nraftkv_%s %d\n", name, kind, name, value)
		}
		metric("term", "gauge", d.Term)
		metric("commit_index", "gauge", d.Commit)
		metric("applied_index", "gauge", d.Applied)
		metric("last_log_index", "gauge", d.LastIndex)
		metric("snapshot_index", "gauge", d.SnapshotIndex)
		metric("pending_proposals", "gauge", uint64(d.Pending))
		metric("uncommitted_entries", "gauge", d.UncommittedEntries)
		metric("uncommitted_bytes", "gauge", d.UncommittedBytes)
		metric("proposals_accepted_total", "counter", d.Accepted)
		metric("proposals_rejected_total", "counter", d.Rejected)
		metric("proposal_wait_timeouts_total", "counter", d.TimedOut)
		metric("elections_total", "counter", d.Elections)
		metric("leaderships_total", "counter", d.Leaderships)
		metric("rpc_append_entries_sent_total", "counter", d.AppendEntriesSent)
		metric("rpc_append_entries_failed_total", "counter", d.AppendEntriesFailed)
		metric("rpc_heartbeats_sent_total", "counter", d.HeartbeatsSent)
		metric("rpc_request_vote_sent_total", "counter", d.RequestVoteSent)
		metric("rpc_install_snapshot_sent_total", "counter", d.InstallSnapshotSent)
		metric("rpc_install_snapshot_failed_total", "counter", d.InstallSnapshotFailed)
		metric("wal_append_total", "counter", d.WALAppend.Count)
		metricInt("wal_append_duration_last_nanoseconds", "gauge", d.WALAppend.LastNs)
		metricInt("wal_append_duration_avg_nanoseconds", "gauge", d.WALAppend.AvgNs)
		metric("wal_hard_state_total", "counter", d.WALHardState.Count)
		metricInt("wal_hard_state_duration_last_nanoseconds", "gauge", d.WALHardState.LastNs)
		metric("snapshots_created_total", "counter", d.SnapshotDuration.Count)
		metricInt("snapshot_duration_last_nanoseconds", "gauge", d.SnapshotDuration.LastNs)
		metricInt("snapshot_duration_avg_nanoseconds", "gauge", d.SnapshotDuration.AvgNs)
		metricInt("commit_latency_last_nanoseconds", "gauge", d.CommitLatency.LastNs)
		metricInt("commit_latency_avg_nanoseconds", "gauge", d.CommitLatency.AvgNs)
		metricInt("election_duration_last_nanoseconds", "gauge", d.ElectionDuration.LastNs)
		leader := uint64(0)
		if d.Leader {
			leader = 1
		}
		metric("is_leader", "gauge", leader)
		if cfg.wal != nil {
			ws := cfg.wal.Inspect()
			metricInt("wal_bytes", "gauge", ws.FileSizeBytes)
			metric("wal_sync_total", "counter", ws.SyncCount)
			metricInt("wal_sync_last_nanoseconds", "gauge", ws.SyncLastNs)
			metricInt("wal_sync_avg_nanoseconds", "gauge", ws.SyncAvgNs)
			metricInt("wal_sync_max_nanoseconds", "gauge", ws.SyncMaxNs)
			metric("wal_compactions_total", "counter", ws.CompactionsTotal)
		} else if stat, err := os.Stat(filepath.Join(dataDir, "raft.wal")); err == nil {
			metric("wal_bytes", "gauge", uint64(stat.Size()))
		}
		if cfg.bus != nil {
			bs := cfg.bus.Stats()
			metric("events_emitted_total", "counter", bs.Emitted)
			metric("events_dropped_total", "counter", bs.IngestDropped+bs.SubscriberDropped)
			metric("events_ring_evicted_total", "counter", bs.RingEvicted)
			metric("events_buffered", "gauge", uint64(bs.Buffered))
		}
	})
	return mux
}
