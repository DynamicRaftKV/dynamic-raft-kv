package demo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
)

// NewClusterHandler keeps the sandbox separate and bridges only explicitly
// configured nodes. It never follows redirects to arbitrary hosts.
func NewClusterHandler(sm state.StateMachine, peers []raft.Peer, managers ...*LocalNodes) http.Handler {
	var manager *LocalNodes
	if len(managers) > 0 {
		manager = managers[0]
	}
	return NewClusterConsole(context.Background(), sm, peers, manager, false)
}

// NewClusterConsole creates the demo cluster HTTP handler with lifecycle-bound
// SSE event aggregation and read-only log/WAL/trace endpoints.
func NewClusterConsole(ctx context.Context, sm state.StateMachine, peers []raft.Peer, manager *LocalNodes, autoWatch ...bool) http.Handler {
	return ClusterConsole(ctx, sm, peers, manager, len(autoWatch) == 0 || autoWatch[0], false)
}

func ClusterConsole(ctx context.Context, sm state.StateMachine, peers []raft.Peer, manager *LocalNodes, watch, faults bool) http.Handler {
	allPeers := func() []raft.Peer {
		out := append([]raft.Peer(nil), peers...)
		if manager != nil {
			configured := map[string]bool{}
			for _, p := range peers {
				configured[p.ID] = true
			}
			for _, p := range manager.Peers() {
				if !configured[p.ID] {
					out = append(out, p)
				}
			}
		}
		return out
	}
	lookup := func(id string) (raft.Peer, bool) {
		for _, p := range allPeers() {
			if p.ID == id {
				return p, true
			}
		}
		return raft.Peer{}, false
	}
	client := &http.Client{Timeout: 6 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	statusClient := &http.Client{Timeout: 700 * time.Millisecond, CheckRedirect: client.CheckRedirect}
	obs := newClusterObservability(ctx, allPeers, lookup, client)
	if watch {
		obs.ensureWatchers()
	}
	mux := http.NewServeMux()
	mux.Handle("/", NewHandler(sm))
	if manager != nil {
		manager.routesWithHook(mux, obs.ensureWatchers)
	}
	obs.routes(mux)
	if faults {
		registerFaultRoutes(mux, client, statusClient, allPeers)
	}
	registerStorageVerificationRoutes(mux)
	registerVerificationRoutes(mux)
	registerBenchmarkRoutes(mux, client, statusClient, allPeers, manager, faults)
	registerMembershipTransitionRoutes(mux, client, statusClient, allPeers, lookup, manager, obs)
	mux.HandleFunc("GET /demo/api/cluster/capabilities", func(w http.ResponseWriter, r *http.Request) {
		data, _ := json.Marshal(map[string]bool{
			"local_processes":        manager != nil,
			"observability_sse":      true,
			"log_wal_inspection":     true,
			"request_tracing":        true,
			"membership_transitions": true,
			"fault_injection":        faults,
			"storage_verification":   true,
			"verification_suite":     true,
			"benchmark_runner":       true,
		})
		reply(w, 200, data)
	})
	mux.HandleFunc("GET /demo/api/cluster/status", func(w http.ResponseWriter, r *http.Request) {
		obs.ensureWatchers()
		rows := probeCluster(r.Context(), statusClient, allPeers, manager)
		if faults {
			attachClusterFaults(r.Context(), statusClient, rows)
		}
		data, _ := json.Marshal(rows)
		reply(w, 200, data)
	})
	mux.HandleFunc("POST /demo/api/cluster/command", func(w http.ResponseWriter, r *http.Request) {
		var command struct {
			Node      string `json:"node"`
			Operation string `json:"operation"`
			Key       string `json:"key"`
			Value     string `json:"value"`
			Member    string `json:"member"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&command); err != nil {
			fail(w, 400, err)
			return
		}
		if decoder.Decode(new(any)) != io.EOF {
			fail(w, 400, fmt.Errorf("expected one command"))
			return
		}
		p, ok := lookup(command.Node)
		if !ok {
			fail(w, 400, fmt.Errorf("unknown configured node"))
			return
		}
		var method, path string
		var payload any
		switch command.Operation {
		case "PUT", "GET", "DELETE":
			if command.Key == "" || command.Key == "." || command.Key == ".." {
				fail(w, 400, fmt.Errorf("enter a valid key"))
				return
			}
			method, path = command.Operation, "/kv/"+url.PathEscape(command.Key)
			if method == "PUT" {
				payload = map[string]string{"value": command.Value}
			}
		case "join", "promote", "remove":
			member, ok := lookup(command.Member)
			if !ok {
				fail(w, 400, fmt.Errorf("unknown configured member"))
				return
			}
			method, path = "POST", "/cluster/"+command.Operation
			if command.Operation == "join" {
				payload = map[string]string{"id": member.ID, "grpc_address": member.GRPCAddress, "http_address": member.HTTPAddress}
			} else {
				payload = map[string]string{"id": member.ID}
			}
		default:
			fail(w, 400, fmt.Errorf("unsupported operation"))
			return
		}
		data, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(r.Context(), method, strings.TrimRight(p.HTTPAddress, "/")+path, bytes.NewReader(data))
		if err != nil {
			fail(w, 400, err)
			return
		}
		reqID := resolveDemoRequestID(r.Header.Get("X-Request-ID"))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", reqID)
		w.Header().Set("X-Request-ID", reqID)
		isKV := command.Operation == "PUT" || command.Operation == "GET" || command.Operation == "DELETE"
		if isKV {
			obs.traces.BeginRequest(reqID, command.Operation, command.Key, time.Now().UTC())
		}
		resp, err := client.Do(req)
		if err != nil {
			msg := "node unavailable; outcome may be unknown, refresh status"
			if isKV {
				obs.traces.EndRequest(reqID, 503, "", msg, time.Now().UTC())
			}
			fail(w, 503, fmt.Errorf("%s", msg))
			return
		}
		defer resp.Body.Close()
		if upstreamReqID := resp.Header.Get("X-Request-ID"); upstreamReqID != "" {
			w.Header().Set("X-Request-ID", upstreamReqID)
		}
		if resp.StatusCode == 307 {
			msg := "leader changed; refresh and submit to the current leader"
			if isKV {
				obs.traces.EndRequest(reqID, 409, resp.Header.Get("Location"), msg, time.Now().UTC())
			}
			fail(w, 409, fmt.Errorf("%s", msg))
			return
		}
		result, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		if err != nil {
			if isKV {
				obs.traces.EndRequest(reqID, 502, "", err.Error(), time.Now().UTC())
			}
			fail(w, 502, err)
			return
		}
		if isKV {
			obs.traces.EndRequest(reqID, resp.StatusCode, "", "", time.Now().UTC())
		}
		reply(w, resp.StatusCode, result)
	})
	return http.NewCrossOriginProtection().Handler(mux)
}
