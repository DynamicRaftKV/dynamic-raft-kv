package demo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
)

const (
	maxBenchmarkOperations      = 200
	maxCompareOpsPerScenario    = 60
	maxBenchmarkConcurrency     = 16
	maxBenchmarkDelayMs         = 250
	maxBenchmarkJitterMs        = 100
	defaultBenchmarkOperations  = 40
	defaultBenchmarkConcurrency = 4
	defaultBenchmarkDelayMs     = 40
	defaultBenchmarkJitterMs    = 15
	defaultBenchmarkScenario    = "healthy"
	defaultBenchmarkMix         = "put_get"
	benchmarkPerRequestTimeout  = 6 * time.Second
	benchmarkOverallRunTimeout  = 30 * time.Second
)

var benchSeq atomic.Uint64

type benchmarkRequest struct {
	Scenario    string `json:"scenario"`
	Mix         string `json:"mix"`
	Operations  int    `json:"operations"`
	Concurrency int    `json:"concurrency"`
	DelayMs     int    `json:"delay_ms"`
	JitterMs    int    `json:"jitter_ms"`
	Cleanup     *bool  `json:"cleanup,omitempty"`
	Format      string `json:"format,omitempty"`
}

type benchmarkDiagnosticsDelta struct {
	LeaderID               string  `json:"leader_id"`
	TermBefore             uint64  `json:"term_before"`
	TermAfter              uint64  `json:"term_after"`
	CommitBefore           uint64  `json:"commit_before"`
	CommitAfter            uint64  `json:"commit_after"`
	AppliedAfter           uint64  `json:"applied_after"`
	WALAppendAvgMs         float64 `json:"wal_append_avg_ms"`
	WALHardStateAvgMs      float64 `json:"wal_hard_state_avg_ms"`
	CommitLatencyAvgMs     float64 `json:"commit_latency_avg_ms"`
	SnapshotDurationAvgMs  float64 `json:"snapshot_duration_avg_ms"`
	ElectionLastMs         float64 `json:"election_last_ms"`
	AppendEntriesSentDelta uint64  `json:"append_entries_sent_delta"`
	AppendFailedDelta      uint64  `json:"append_failed_delta"`
	HeartbeatsDelta        uint64  `json:"heartbeats_delta"`
	WALAppendCountDelta    uint64  `json:"wal_append_count_delta"`
	CommitCountDelta       uint64  `json:"commit_count_delta"`
}

type benchmarkRunResult struct {
	Scenario         string                    `json:"scenario"`
	Label            string                    `json:"label"`
	TargetFollower   string                    `json:"target_follower,omitempty"`
	Skipped          bool                      `json:"skipped,omitempty"`
	SkipReason       string                    `json:"skip_reason,omitempty"`
	Operations       int                       `json:"operations"`
	Concurrency      int                       `json:"concurrency"`
	Mix              string                    `json:"mix"`
	DelayMs          int                       `json:"delay_ms,omitempty"`
	JitterMs         int                       `json:"jitter_ms,omitempty"`
	Succeeded        int                       `json:"succeeded"`
	Failed           int                       `json:"failed"`
	Timeouts         int                       `json:"timeouts"`
	SuccessRatePct   float64                   `json:"success_rate_pct"`
	DurationMs       int64                     `json:"duration_ms"`
	ThroughputOpsSec float64                   `json:"throughput_ops_sec"`
	P50Ms            float64                   `json:"p50_ms"`
	P95Ms            float64                   `json:"p95_ms"`
	P99Ms            float64                   `json:"p99_ms"`
	AvgMs            float64                   `json:"avg_ms"`
	MinMs            float64                   `json:"min_ms"`
	MaxMs            float64                   `json:"max_ms"`
	Diagnostics      benchmarkDiagnosticsDelta `json:"diagnostics"`
	ErrorsSample     []string                  `json:"errors_sample,omitempty"`
}

type benchmarkComparisonDelta struct {
	BaselineScenario   string  `json:"baseline_scenario"`
	ComparedScenario   string  `json:"compared_scenario"`
	ThroughputDeltaPct float64 `json:"throughput_delta_pct"`
	P95DeltaMs         float64 `json:"p95_delta_ms"`
	P99DeltaMs         float64 `json:"p99_delta_ms"`
}

type benchmarkReport struct {
	Suite          string                     `json:"suite"`
	GeneratedAt    string                     `json:"generated_at"`
	Scenario       string                     `json:"scenario"`
	Mix            string                     `json:"mix"`
	Operations     int                        `json:"operations"`
	Concurrency    int                        `json:"concurrency"`
	DelayMs        int                        `json:"delay_ms"`
	JitterMs       int                        `json:"jitter_ms"`
	Cancelled      bool                       `json:"cancelled"`
	FaultsEnabled  bool                       `json:"faults_enabled"`
	LeaderID       string                     `json:"leader_id"`
	ClusterVoters  int                        `json:"cluster_voters"`
	CleanedKeys    int                        `json:"cleaned_keys"`
	Runs           []benchmarkRunResult       `json:"runs"`
	Comparisons    []benchmarkComparisonDelta `json:"comparisons,omitempty"`
	MarkdownReport string                     `json:"markdown_report,omitempty"`
}

func (r benchmarkReport) formatMarkdown() string {
	var b strings.Builder
	b.WriteString("# Dynamic Raft KV — Phase 7 Performance & Stress Benchmark Report\n\n")
	fmt.Fprintf(&b, "- **Generated At:** %s\n", r.GeneratedAt)
	fmt.Fprintf(&b, "- **Scenario Mode:** `%s` | **Mix:** `%s` | **Ops/Run:** `%d` | **Concurrency:** `%d`\n", r.Scenario, r.Mix, r.Operations, r.Concurrency)
	fmt.Fprintf(&b, "- **Leader:** `%s` | **Voting Members:** `%d` | **Faults Enabled:** `%t` | **Cancelled:** `%t` | **Keys Cleaned:** `%d`\n\n", r.LeaderID, r.ClusterVoters, r.FaultsEnabled, r.Cancelled, r.CleanedKeys)

	b.WriteString("## Throughput & Latency Summary\n\n")
	b.WriteString("| Scenario | Throughput (ops/s) | Success % | Succeeded / Total | Fail / Timeout | P50 (ms) | P95 (ms) | P99 (ms) | Commit Avg (ms) | WAL Append Avg (ms) | Election Last (ms) | AE Sent / Failed Δ |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, run := range r.Runs {
		if run.Skipped {
			fmt.Fprintf(&b, "| %s | SKIPPED | — | — | — | — | — | — | — | — | — | %s |\n", run.Label, strings.ReplaceAll(run.SkipReason, "|", "\\|"))
			continue
		}
		fmt.Fprintf(&b, "| %s | %.1f | %.1f%% | %d / %d | %d / %d | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %d / %d |\n",
			run.Label,
			run.ThroughputOpsSec,
			run.SuccessRatePct,
			run.Succeeded, run.Operations,
			run.Failed, run.Timeouts,
			run.P50Ms, run.P95Ms, run.P99Ms,
			run.Diagnostics.CommitLatencyAvgMs,
			run.Diagnostics.WALAppendAvgMs,
			run.Diagnostics.ElectionLastMs,
			run.Diagnostics.AppendEntriesSentDelta,
			run.Diagnostics.AppendFailedDelta,
		)
	}
	if len(r.Comparisons) > 0 {
		b.WriteString("\n## Baseline vs Fault Comparison\n\n")
		b.WriteString("| Comparison | Throughput Change | P95 Delta (ms) | P99 Delta (ms) |\n")
		b.WriteString("|---|---:|---:|---:|\n")
		for _, c := range r.Comparisons {
			fmt.Fprintf(&b, "| `%s` vs `%s` | %+.1f%% | %+.2f | %+.2f |\n", c.ComparedScenario, c.BaselineScenario, c.ThroughputDeltaPct, c.P95DeltaMs, c.P99DeltaMs)
		}
	}
	return b.String()
}

type benchmarkCoordinator struct {
	mu     sync.Mutex
	active bool
	cancel context.CancelFunc
}

func (c *benchmarkCoordinator) acquire(parent context.Context) (context.Context, func(), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active {
		return nil, nil, errors.New("a benchmark run is already active; cancel or wait for completion")
	}
	ctx, cancel := context.WithTimeout(parent, benchmarkOverallRunTimeout)
	c.active = true
	c.cancel = cancel
	release := func() {
		cancel()
		c.mu.Lock()
		c.active = false
		c.cancel = nil
		c.mu.Unlock()
	}
	return ctx, release, nil
}

func (c *benchmarkCoordinator) cancelActive() bool {
	c.mu.Lock()
	cancel := c.cancel
	active := c.active
	c.mu.Unlock()
	if active && cancel != nil {
		cancel()
		return true
	}
	return false
}

func registerBenchmarkRoutes(mux *http.ServeMux, client, statusClient *http.Client, allPeers func() []raft.Peer, manager *LocalNodes, faultsEnabled bool) {
	coord := &benchmarkCoordinator{}

	mux.HandleFunc("POST /demo/api/cluster/benchmark/cancel", func(w http.ResponseWriter, r *http.Request) {
		cancelled := coord.cancelActive()
		data, _ := json.Marshal(map[string]any{"cancelled": cancelled})
		reply(w, http.StatusOK, data)
	})

	mux.HandleFunc("POST /demo/api/cluster/benchmark", func(w http.ResponseWriter, r *http.Request) {
		var req benchmarkRequest
		if r.Body != nil {
			raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
			if err != nil {
				fail(w, http.StatusBadRequest, err)
				return
			}
			if len(strings.TrimSpace(string(raw))) > 0 {
				dec := json.NewDecoder(strings.NewReader(string(raw)))
				dec.DisallowUnknownFields()
				if err := dec.Decode(&req); err != nil {
					fail(w, http.StatusBadRequest, err)
					return
				}
				if dec.Decode(new(any)) != io.EOF {
					fail(w, http.StatusBadRequest, fmt.Errorf("expected one JSON benchmark request"))
					return
				}
			}
		}

		if req.Scenario == "" {
			req.Scenario = defaultBenchmarkScenario
		}
		switch req.Scenario {
		case "healthy", "partitioned_follower", "artificial_latency", "compare_all":
		default:
			fail(w, http.StatusBadRequest, fmt.Errorf("unsupported scenario %q", req.Scenario))
			return
		}
		if req.Mix == "" {
			req.Mix = defaultBenchmarkMix
		}
		switch req.Mix {
		case "put_get", "put_only", "get_only", "mixed_crud":
		default:
			fail(w, http.StatusBadRequest, fmt.Errorf("unsupported mix %q", req.Mix))
			return
		}
		if req.Operations == 0 {
			req.Operations = defaultBenchmarkOperations
		}
		if req.Operations < 1 || req.Operations > maxBenchmarkOperations {
			fail(w, http.StatusBadRequest, fmt.Errorf("operations must be between 1 and %d", maxBenchmarkOperations))
			return
		}
		if req.Concurrency == 0 {
			req.Concurrency = defaultBenchmarkConcurrency
		}
		if req.Concurrency < 1 || req.Concurrency > maxBenchmarkConcurrency {
			fail(w, http.StatusBadRequest, fmt.Errorf("concurrency must be between 1 and %d", maxBenchmarkConcurrency))
			return
		}
		if req.DelayMs == 0 && (req.Scenario == "artificial_latency" || req.Scenario == "compare_all") {
			req.DelayMs = defaultBenchmarkDelayMs
		}
		if req.DelayMs < 0 || req.DelayMs > maxBenchmarkDelayMs {
			fail(w, http.StatusBadRequest, fmt.Errorf("delay_ms must be between 0 and %d", maxBenchmarkDelayMs))
			return
		}
		if req.JitterMs == 0 && req.DelayMs > 0 {
			req.JitterMs = defaultBenchmarkJitterMs
		}
		if req.JitterMs < 0 || req.JitterMs > maxBenchmarkJitterMs {
			fail(w, http.StatusBadRequest, fmt.Errorf("jitter_ms must be between 0 and %d", maxBenchmarkJitterMs))
			return
		}
		if (req.Scenario == "partitioned_follower" || req.Scenario == "artificial_latency") && !faultsEnabled {
			fail(w, http.StatusBadRequest, fmt.Errorf("fault injection is disabled; enable -EnableFaults or RAFTKV_DEMO_FAULTS=1"))
			return
		}

		format := req.Format
		if q := strings.TrimSpace(r.URL.Query().Get("format")); q != "" {
			format = q
		}
		switch strings.ToLower(strings.TrimSpace(format)) {
		case "", "json", "markdown", "md":
		default:
			fail(w, http.StatusBadRequest, fmt.Errorf("unsupported format %q", format))
			return
		}

		cleanup := true
		if req.Cleanup != nil {
			cleanup = *req.Cleanup
		}

		rows := probeCluster(r.Context(), statusClient, allPeers, manager)
		leader, errMsg := confirmedLeaderRow(rows)
		if leader == nil {
			fail(w, http.StatusConflict, fmt.Errorf("%s", errMsg))
			return
		}
		voters := 0
		for _, p := range leader.Status.Peers {
			if !p.Learner {
				voters++
			}
		}

		ops := req.Operations
		if req.Scenario == "compare_all" && ops > maxCompareOpsPerScenario {
			ops = maxCompareOpsPerScenario
		}

		ctx, release, err := coord.acquire(r.Context())
		if err != nil {
			fail(w, http.StatusConflict, err)
			return
		}
		defer release()

		runID := benchSeq.Add(1)
		createdKeys := map[string]struct{}{}
		var createdMu sync.Mutex
		recordKey := func(k string) {
			createdMu.Lock()
			createdKeys[k] = struct{}{}
			createdMu.Unlock()
		}

		report := benchmarkReport{
			Suite:         "Phase 7 RaftKV Workload & Latency Benchmark",
			GeneratedAt:   time.Now().UTC().Format(time.RFC3339),
			Scenario:      req.Scenario,
			Mix:           req.Mix,
			Operations:    ops,
			Concurrency:   req.Concurrency,
			DelayMs:       req.DelayMs,
			JitterMs:      req.JitterMs,
			FaultsEnabled: faultsEnabled,
			LeaderID:      leader.Peer.ID,
			ClusterVoters: voters,
		}

		var scenarios []string
		switch req.Scenario {
		case "compare_all":
			scenarios = []string{"healthy", "partitioned_follower", "artificial_latency"}
		default:
			scenarios = []string{req.Scenario}
		}

		for _, sc := range scenarios {
			if ctx.Err() != nil {
				report.Cancelled = true
				break
			}
			res := executeBenchmarkScenario(ctx, client, statusClient, allPeers, manager, faultsEnabled, sc, req.Mix, ops, req.Concurrency, req.DelayMs, req.JitterMs, runID, recordKey)
			report.Runs = append(report.Runs, res)
			if errors.Is(ctx.Err(), context.Canceled) {
				report.Cancelled = true
				break
			}
		}

		if len(report.Runs) >= 2 && !report.Runs[0].Skipped && report.Runs[0].ThroughputOpsSec > 0 {
			base := report.Runs[0]
			for _, other := range report.Runs[1:] {
				if other.Skipped {
					continue
				}
				pct := ((other.ThroughputOpsSec - base.ThroughputOpsSec) / base.ThroughputOpsSec) * 100
				report.Comparisons = append(report.Comparisons, benchmarkComparisonDelta{
					BaselineScenario:   base.Scenario,
					ComparedScenario:   other.Scenario,
					ThroughputDeltaPct: round2(pct),
					P95DeltaMs:         round2(other.P95Ms - base.P95Ms),
					P99DeltaMs:         round2(other.P99Ms - base.P99Ms),
				})
			}
		}

		if cleanup && len(createdKeys) > 0 {
			cleanCtx, cancelClean := context.WithTimeout(context.Background(), 4*time.Second)
			cleanRows := probeCluster(cleanCtx, statusClient, allPeers, manager)
			if l, _ := confirmedLeaderRow(cleanRows); l != nil {
				for k := range createdKeys {
					reqDel, err := http.NewRequestWithContext(cleanCtx, http.MethodDelete, strings.TrimRight(l.Peer.HTTPAddress, "/")+"/kv/"+url.PathEscape(k), nil)
					if err != nil {
						continue
					}
					if resp, err := client.Do(reqDel); err == nil {
						_ = resp.Body.Close()
						if resp.StatusCode == http.StatusOK {
							report.CleanedKeys++
						}
					}
				}
			}
			cancelClean()
		}

		md := report.formatMarkdown()
		report.MarkdownReport = md
		if strings.EqualFold(format, "markdown") || strings.EqualFold(format, "md") {
			w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Content-Disposition", `attachment; filename="raftkv-benchmark-report.md"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(md))
			return
		}
		data, _ := json.Marshal(report)
		reply(w, http.StatusOK, data)
	})
}

func executeBenchmarkScenario(
	ctx context.Context,
	client, statusClient *http.Client,
	allPeers func() []raft.Peer,
	manager *LocalNodes,
	faultsEnabled bool,
	scenario, mix string,
	ops, conc, delayMs, jitterMs int,
	runID uint64,
	recordKey func(string),
) benchmarkRunResult {
	res := benchmarkRunResult{
		Scenario:    scenario,
		Label:       scenarioLabel(scenario, delayMs, jitterMs),
		Operations:  ops,
		Concurrency: conc,
		Mix:         mix,
	}

	if (scenario == "partitioned_follower" || scenario == "artificial_latency") && !faultsEnabled {
		res.Skipped = true
		res.SkipReason = "Fault injection disabled (-EnableFaults not active)."
		return res
	}

	if faultsEnabled {
		healBenchmarkCluster(allPeers)
	}
	defer func() {
		if faultsEnabled {
			healBenchmarkCluster(allPeers)
			waitHealedSync(allPeers, manager)
		}
	}()

	rowsBefore := probeCluster(ctx, statusClient, allPeers, manager)
	leader, errMsg := confirmedLeaderRow(rowsBefore)
	if leader == nil {
		res.Skipped = true
		res.SkipReason = errMsg
		return res
	}

	// Find a healthy non-leader voter follower for fault comparison scenarios.
	var follower *clusterStatusRow
	for i := range rowsBefore {
		r := &rowsBefore[i]
		if r.Status == nil || r.Peer.ID == leader.Peer.ID {
			continue
		}
		if m, ok := memberInPeerList(leader.Status.Peers, r.Peer.ID); ok && !m.Learner {
			follower = r
			break
		}
	}

	if scenario == "partitioned_follower" {
		voters := 0
		for _, p := range leader.Status.Peers {
			if !p.Learner {
				voters++
			}
		}
		if voters < 3 || follower == nil {
			res.Skipped = true
			res.SkipReason = "Need >=3 voters and a reachable follower to partition while keeping quorum."
			return res
		}
		res.TargetFollower = follower.Peer.ID
		if err := postPeerFaultDirect(ctx, statusClient, follower.Peer, map[string]any{
			"action":      "partition",
			"ttl_seconds": 25,
		}); err != nil {
			res.Skipped = true
			res.SkipReason = fmt.Sprintf("Failed to partition follower %s: %v", follower.Peer.ID, err)
			return res
		}
	} else if scenario == "artificial_latency" {
		if follower == nil {
			res.Skipped = true
			res.SkipReason = "Need at least one reachable follower to inject transport latency."
			return res
		}
		res.TargetFollower = follower.Peer.ID
		res.DelayMs = delayMs
		res.JitterMs = jitterMs
		// Inject delay/jitter on leader -> follower so quorum replication directly measures link latency.
		if err := postPeerFaultDirect(ctx, statusClient, leader.Peer, map[string]any{
			"action":       "shape",
			"peer":         follower.Peer.ID,
			"delay_ms":     delayMs,
			"jitter_ms":    jitterMs,
			"drop_percent": 0,
			"ttl_seconds":  25,
		}); err != nil {
			res.Skipped = true
			res.SkipReason = fmt.Sprintf("Failed to shape leader->%s link: %v", follower.Peer.ID, err)
			return res
		}
	}

	// Pre-seed bounded slot keys outside the measured window when mix includes GET reads.
	slotCount := conc
	if slotCount < 4 {
		slotCount = 4
	}
	if mix == "get_only" || mix == "put_get" {
		for s := 0; s < slotCount; s++ {
			k := fmt.Sprintf("bench-%d-%d", runID, s)
			recordKey(k)
			if mix == "get_only" {
				body, _ := json.Marshal(map[string]string{"value": "seed-payload"})
				req, err := http.NewRequestWithContext(ctx, http.MethodPut, strings.TrimRight(leader.Peer.HTTPAddress, "/")+"/kv/"+k, bytes.NewReader(body))
				if err == nil {
					if resp, rerr := client.Do(req); rerr == nil {
						_ = resp.Body.Close()
					}
				}
			}
		}
	}

	diagBefore := leader.Diagnostics
	leaderURL := strings.TrimRight(leader.Peer.HTTPAddress, "/")

	var (
		idxSeq    atomic.Int64
		statMu    sync.Mutex
		latMs     = make([]float64, 0, ops)
		succeeded int
		failed    int
		timeouts  int
		errSample []string
	)
	started := time.Now()

	var wg sync.WaitGroup
	for w := 0; w < conc; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				seq := int(idxSeq.Add(1) - 1)
				if seq >= ops {
					return
				}
				op, key := pickBenchmarkOp(mix, seq, slotCount, runID)
				if op == http.MethodPut {
					recordKey(key)
				}
				var reqBody io.Reader
				if op == http.MethodPut {
					payload, _ := json.Marshal(map[string]string{"value": fmt.Sprintf("v-%d-%d", seq, worker)})
					reqBody = bytes.NewReader(payload)
				}
				rctx, cancel := context.WithTimeout(ctx, benchmarkPerRequestTimeout)
				req, err := http.NewRequestWithContext(rctx, op, leaderURL+"/kv/"+key, reqBody)
				t0 := time.Now()
				var ok bool
				var timedOut bool
				var failMsg string
				if err != nil {
					failMsg = err.Error()
				} else {
					if op == http.MethodPut {
						req.Header.Set("Content-Type", "application/json")
					}
					resp, err := client.Do(req)
					if err != nil {
						if errors.Is(err, context.DeadlineExceeded) || errors.Is(rctx.Err(), context.DeadlineExceeded) {
							timedOut = true
						}
						failMsg = err.Error()
					} else {
						_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
						_ = resp.Body.Close()
						if resp.StatusCode == http.StatusOK || ((op == http.MethodGet || op == http.MethodDelete) && resp.StatusCode == http.StatusNotFound) {
							ok = true
						} else if resp.StatusCode == http.StatusGatewayTimeout {
							timedOut = true
							failMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
						} else {
							failMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
						}
					}
				}
				cancel()
				durMs := float64(time.Since(t0).Nanoseconds()) / 1e6

				statMu.Lock()
				if ok {
					succeeded++
					latMs = append(latMs, durMs)
				} else {
					failed++
					if timedOut {
						timeouts++
					}
					if failMsg != "" && len(errSample) < 5 {
						errSample = append(errSample, failMsg)
					}
				}
				statMu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	elapsed := time.Since(started)
	res.DurationMs = elapsed.Milliseconds()
	res.Succeeded = succeeded
	res.Failed = failed
	res.Timeouts = timeouts
	res.ErrorsSample = errSample
	executed := succeeded + failed
	if executed > 0 {
		res.SuccessRatePct = round2(float64(succeeded) * 100 / float64(executed))
	}
	if elapsed > 0 {
		res.ThroughputOpsSec = round2(float64(succeeded) / elapsed.Seconds())
	}
	computeMsPercentiles(latMs, &res)

	rowsAfter := probeCluster(context.Background(), statusClient, allPeers, manager)
	var afterLeader *clusterStatusRow
	for i := range rowsAfter {
		if rowsAfter[i].Peer.ID == leader.Peer.ID {
			afterLeader = &rowsAfter[i]
			break
		}
	}
	delta := benchmarkDiagnosticsDelta{
		LeaderID:   leader.Peer.ID,
		TermBefore: leader.Status.Term,
	}
	if diagBefore != nil {
		delta.CommitBefore = diagBefore.Commit
	}
	if afterLeader != nil && afterLeader.Status != nil {
		delta.TermAfter = afterLeader.Status.Term
		delta.CommitAfter = afterLeader.Status.CommitIndex
		delta.AppliedAfter = afterLeader.Status.LastApplied
		if d := afterLeader.Diagnostics; d != nil {
			delta.WALAppendAvgMs = nsToMs(d.WALAppend.AvgNs)
			delta.WALHardStateAvgMs = nsToMs(d.WALHardState.AvgNs)
			delta.CommitLatencyAvgMs = nsToMs(d.CommitLatency.AvgNs)
			delta.SnapshotDurationAvgMs = nsToMs(d.SnapshotDuration.AvgNs)
			delta.ElectionLastMs = nsToMs(d.ElectionDuration.LastNs)
			if diagBefore != nil {
				if d.AppendEntriesSent >= diagBefore.AppendEntriesSent {
					delta.AppendEntriesSentDelta = d.AppendEntriesSent - diagBefore.AppendEntriesSent
				}
				if d.AppendEntriesFailed >= diagBefore.AppendEntriesFailed {
					delta.AppendFailedDelta = d.AppendEntriesFailed - diagBefore.AppendEntriesFailed
				}
				if d.HeartbeatsSent >= diagBefore.HeartbeatsSent {
					delta.HeartbeatsDelta = d.HeartbeatsSent - diagBefore.HeartbeatsSent
				}
				if d.WALAppend.Count >= diagBefore.WALAppend.Count {
					delta.WALAppendCountDelta = d.WALAppend.Count - diagBefore.WALAppend.Count
				}
				if d.CommitLatency.Count >= diagBefore.CommitLatency.Count {
					delta.CommitCountDelta = d.CommitLatency.Count - diagBefore.CommitLatency.Count
				}
			}
		}
	}
	res.Diagnostics = delta
	return res
}

func pickBenchmarkOp(mix string, seq, slotCount int, runID uint64) (string, string) {
	slot := seq % slotCount
	if mix == "put_get" {
		slot = (seq / 2) % slotCount
	} else if mix == "mixed_crud" {
		slot = (seq / 3) % slotCount
	}
	key := fmt.Sprintf("bench-%d-%d", runID, slot)
	switch mix {
	case "put_only":
		return http.MethodPut, key
	case "get_only":
		return http.MethodGet, key
	case "mixed_crud":
		switch seq % 3 {
		case 0:
			return http.MethodPut, key
		case 1:
			return http.MethodGet, key
		default:
			return http.MethodDelete, key
		}
	default: // put_get
		if seq%2 == 0 {
			return http.MethodPut, key
		}
		return http.MethodGet, key
	}
}

func scenarioLabel(sc string, delayMs, jitterMs int) string {
	switch sc {
	case "partitioned_follower":
		return "Partitioned follower"
	case "artificial_latency":
		return fmt.Sprintf("Artificial latency (%dms ±%dms)", delayMs, jitterMs)
	default:
		return "Healthy cluster"
	}
}

func postPeerFaultDirect(ctx context.Context, client *http.Client, p raft.Peer, body any) error {
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(p.HTTPAddress, "/")+"/debug/raft/faults", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func healBenchmarkCluster(allPeers func() []raft.Peer) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c := &http.Client{Timeout: 1500 * time.Millisecond}
	for _, p := range allPeers() {
		_ = postPeerFaultDirect(ctx, c, p, map[string]any{"action": "heal"})
	}
}

func waitHealedSync(allPeers func() []raft.Peer, manager *LocalNodes) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c := &http.Client{Timeout: 800 * time.Millisecond}
	for attempt := 0; attempt < 15; attempt++ {
		if ctx.Err() != nil {
			return
		}
		rows := probeCluster(ctx, c, allPeers, manager)
		leader, _ := confirmedLeaderRow(rows)
		if leader != nil {
			synced := true
			for _, p := range leader.Status.Peers {
				if row := findStatusRow(rows, p.ID); row != nil && row.Status != nil {
					if row.Status.LastApplied < leader.Status.CommitIndex {
						synced = false
						break
					}
				}
			}
			if synced {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func computeMsPercentiles(vals []float64, out *benchmarkRunResult) {
	if len(vals) == 0 {
		return
	}
	sorted := append([]float64(nil), vals...)
	sort.Float64s(sorted)
	var sum float64
	for _, v := range sorted {
		sum += v
	}
	out.MinMs = round2(sorted[0])
	out.MaxMs = round2(sorted[len(sorted)-1])
	out.AvgMs = round2(sum / float64(len(sorted)))
	out.P50Ms = round2(percentileSorted(sorted, 0.50))
	out.P95Ms = round2(percentileSorted(sorted, 0.95))
	out.P99Ms = round2(percentileSorted(sorted, 0.99))
}

func percentileSorted(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func nsToMs(ns int64) float64 {
	if ns <= 0 {
		return 0
	}
	return round2(float64(ns) / 1e6)
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
