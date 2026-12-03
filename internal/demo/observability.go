package demo

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/observability"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
)

var demoReqSeq atomic.Uint64

func resolveDemoRequestID(incoming string) string {
	if len(incoming) > 0 && len(incoming) <= 64 {
		valid := true
		for i := 0; i < len(incoming); i++ {
			c := incoming[i]
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.') {
				valid = false
				break
			}
		}
		if valid {
			return incoming
		}
	}
	var b [6]byte
	if _, err := rand.Read(b[:]); err == nil {
		return fmt.Sprintf("req-%x-%d", b[:], demoReqSeq.Add(1))
	}
	return fmt.Sprintf("req-%d-%d", time.Now().UnixNano(), demoReqSeq.Add(1))
}

// clusterObservability aggregates real SSE events, request traces, and
// read-only log/WAL/snapshot inspection across allowlisted cluster peers.
type clusterObservability struct {
	ctx               context.Context
	allPeers          func() []raft.Peer
	lookup            func(string) (raft.Peer, bool)
	client            *http.Client
	streamClient      *http.Client
	bus               *raft.EventBus
	traces            *observability.TraceStore
	heartbeatInterval time.Duration

	mu       sync.Mutex
	started  bool
	watchers map[string]context.CancelFunc
}

func newClusterObservability(ctx context.Context, allPeers func() []raft.Peer, lookup func(string) (raft.Peer, bool), client *http.Client) *clusterObservability {
	if ctx == nil {
		ctx = context.Background()
	}
	bus := raft.NewEventBus(8192)
	traces := observability.NewTraceStore(512)
	stopTraces := traces.AttachBus(bus)
	go func() {
		<-ctx.Done()
		stopTraces()
		bus.Close()
	}()
	streamTransport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   2 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ResponseHeaderTimeout: 3 * time.Second,
	}
	co := &clusterObservability{
		ctx:          ctx,
		allPeers:     allPeers,
		lookup:       lookup,
		client:       client,
		streamClient: &http.Client{Transport: streamTransport, CheckRedirect: client.CheckRedirect},
		bus:          bus,
		traces:       traces,
		watchers:     make(map[string]context.CancelFunc),
	}
	go func() {
		<-ctx.Done()
		streamTransport.CloseIdleConnections()
	}()
	return co
}

func (co *clusterObservability) ensureWatchers() {
	peers := co.allPeers()
	co.mu.Lock()
	defer co.mu.Unlock()
	if co.ctx.Err() != nil {
		return
	}
	if !co.started {
		co.started = true
		go co.reconcileLoop()
	}
	active := make(map[string]bool, len(peers))
	for _, p := range peers {
		active[p.ID] = true
		if _, exists := co.watchers[p.ID]; !exists {
			wctx, cancel := context.WithCancel(co.ctx)
			co.watchers[p.ID] = cancel
			go co.watchPeer(wctx, p)
		}
	}
	for id, cancel := range co.watchers {
		if !active[id] {
			cancel()
			delete(co.watchers, id)
		}
	}
}

func (co *clusterObservability) reconcileLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-co.ctx.Done():
			co.mu.Lock()
			for id, cancel := range co.watchers {
				cancel()
				delete(co.watchers, id)
			}
			co.mu.Unlock()
			return
		case <-ticker.C:
			co.ensureWatchers()
		}
	}
}

func (co *clusterObservability) watchPeer(ctx context.Context, p raft.Peer) {
	base := strings.TrimRight(p.HTTPAddress, "/")
	var lastID string
	down := false
	backoff := 400 * time.Millisecond

	for {
		if ctx.Err() != nil {
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/events", nil)
		if err != nil {
			return
		}
		req.Header.Set("Accept", "text/event-stream")
		if lastID != "" {
			req.Header.Set("Last-Event-ID", lastID)
		}
		resp, err := co.streamClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			if resp != nil {
				resp.Body.Close()
			}
			if !down {
				down = true
				var errMsg string
				if err != nil {
					errMsg = err.Error()
				} else {
					errMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
				}
				co.bus.Emit(raft.Event{
					Timestamp: time.Now().UTC(),
					NodeID:    p.ID,
					Type:      "bridge_peer_unreachable",
					Category:  "bridge",
					Error:     errMsg,
					Attributes: map[string]any{
						"source": "cluster_bridge",
					},
				})
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < 2*time.Second {
				backoff *= 2
			}
			continue
		}

		if down {
			down = false
			co.bus.Emit(raft.Event{
				Timestamp: time.Now().UTC(),
				NodeID:    p.ID,
				Type:      "bridge_peer_reconnected",
				Category:  "bridge",
				Attributes: map[string]any{
					"source":        "cluster_bridge",
					"last_event_id": lastID,
				},
			})
		}
		backoff = 400 * time.Millisecond

		co.consumeSSE(ctx, p.ID, resp.Body, &lastID)
		resp.Body.Close()
	}
}

func (co *clusterObservability) consumeSSE(ctx context.Context, peerID string, body io.Reader, lastID *string) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 2<<20)

	var eventType, eventID string
	var dataLines []string

	dispatch := func() {
		if len(dataLines) == 0 {
			eventType = ""
			eventID = ""
			return
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		if eventID != "" {
			*lastID = eventID
		}
		switch eventType {
		case "raft_event":
			var ev raft.Event
			if err := json.Unmarshal([]byte(payload), &ev); err == nil {
				if ev.NodeID == "" {
					ev.NodeID = peerID
				}
				if ev.ID > 0 {
					if ev.Attributes == nil {
						ev.Attributes = map[string]any{}
					}
					ev.Attributes["node_event_id"] = ev.ID
				}
				ev.ID = 0
				co.bus.Emit(ev)
			}
		case "stream_gap", "events_dropped":
			var info map[string]any
			_ = json.Unmarshal([]byte(payload), &info)
			if info == nil {
				info = map[string]any{}
			}
			info["source"] = "cluster_bridge"
			co.bus.Emit(raft.Event{
				Timestamp:  time.Now().UTC(),
				NodeID:     peerID,
				Type:       "bridge_" + eventType,
				Category:   "bridge",
				Attributes: info,
			})
		}
		eventType = ""
		eventID = ""
	}

	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		line := scanner.Text()
		if line == "" {
			dispatch()
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, val, found := strings.Cut(line, ":")
		if !found {
			field = line
			val = ""
		} else {
			val = strings.TrimPrefix(val, " ")
		}
		switch field {
		case "event":
			eventType = val
		case "id":
			eventID = val
		case "data":
			dataLines = append(dataLines, val)
		}
	}
}

func (co *clusterObservability) proxyGet(w http.ResponseWriter, r *http.Request, p raft.Peer, pathWithQuery string) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, strings.TrimRight(p.HTTPAddress, "/")+pathWithQuery, nil)
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	resp, err := co.client.Do(req)
	if err != nil {
		fail(w, http.StatusServiceUnavailable, fmt.Errorf("node %s unreachable", p.ID))
		return
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	reply(w, resp.StatusCode, data)
}

func (co *clusterObservability) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /demo/api/cluster/events", func(w http.ResponseWriter, r *http.Request) {
		co.ensureWatchers()
		observability.ServeSSE(w, r, co.bus, observability.ParseEventFilter(r), co.heartbeatInterval)
	})
	mux.HandleFunc("GET /demo/api/cluster/events/history", func(w http.ResponseWriter, r *http.Request) {
		co.ensureWatchers()
		var since uint64
		if raw := r.URL.Query().Get("since"); raw != "" {
			parsed, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				fail(w, http.StatusBadRequest, fmt.Errorf("invalid since parameter"))
				return
			}
			since = parsed
		}
		limit := 200
		if raw := r.URL.Query().Get("limit"); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 {
				fail(w, http.StatusBadRequest, fmt.Errorf("invalid limit parameter"))
				return
			}
			limit = parsed
		}
		filter := observability.ParseEventFilter(r)
		all, stats := co.bus.History(since, 0)
		filtered := make([]raft.Event, 0, len(all))
		for _, ev := range all {
			if filter(ev) {
				filtered = append(filtered, ev)
			}
		}
		if limit > 0 && len(filtered) > limit {
			filtered = filtered[len(filtered)-limit:]
		}
		data, _ := json.Marshal(map[string]any{
			"events": filtered,
			"stats":  stats,
		})
		reply(w, http.StatusOK, data)
	})
	mux.HandleFunc("GET /demo/api/cluster/logs", func(w http.ResponseWriter, r *http.Request) {
		nodeID := r.URL.Query().Get("node")
		p, ok := co.lookup(nodeID)
		if !ok {
			fail(w, http.StatusBadRequest, fmt.Errorf("unknown configured node"))
			return
		}
		q := url.Values{}
		if from := r.URL.Query().Get("from"); from != "" {
			q.Set("from", from)
		}
		if limit := r.URL.Query().Get("limit"); limit != "" {
			q.Set("limit", limit)
		}
		path := "/debug/raft/log"
		if encoded := q.Encode(); encoded != "" {
			path += "?" + encoded
		}
		co.proxyGet(w, r, p, path)
	})
	mux.HandleFunc("GET /demo/api/cluster/wal", func(w http.ResponseWriter, r *http.Request) {
		nodeID := r.URL.Query().Get("node")
		p, ok := co.lookup(nodeID)
		if !ok {
			fail(w, http.StatusBadRequest, fmt.Errorf("unknown configured node"))
			return
		}
		co.proxyGet(w, r, p, "/debug/raft/wal")
	})
	mux.HandleFunc("GET /demo/api/cluster/traces", func(w http.ResponseWriter, r *http.Request) {
		co.ensureWatchers()
		nodeID := r.URL.Query().Get("node")
		reqID := r.URL.Query().Get("request_id")
		limit := 50
		if raw := r.URL.Query().Get("limit"); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 {
				fail(w, http.StatusBadRequest, fmt.Errorf("invalid limit parameter"))
				return
			}
			limit = parsed
		}
		if nodeID != "" {
			p, ok := co.lookup(nodeID)
			if !ok {
				fail(w, http.StatusBadRequest, fmt.Errorf("unknown configured node"))
				return
			}
			q := url.Values{}
			if reqID != "" {
				q.Set("request_id", reqID)
			}
			q.Set("limit", strconv.Itoa(limit))
			co.proxyGet(w, r, p, "/debug/raft/traces?"+q.Encode())
			return
		}
		traces := co.traces.List(reqID, limit)
		data, _ := json.Marshal(map[string]any{"traces": traces})
		reply(w, http.StatusOK, data)
	})
}
