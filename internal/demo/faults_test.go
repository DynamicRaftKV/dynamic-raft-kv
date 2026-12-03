package demo

import (
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/transport"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFaultConsoleToNode(t *testing.T) {
	node := httptest.NewServer(NodeFaultHandler(http.NotFoundHandler(), new(transport.Faults)))
	defer node.Close()
	mux := http.NewServeMux()
	registerFaultRoutes(mux, node.Client(), func() []raft.Peer { return []raft.Peer{{ID: "a", HTTPAddress: node.URL}} })
	for _, tc := range []struct {
		body, host string
		status     int
	}{
		{`{"node":"a","action":"partition","ttl_seconds":1}`, "localhost:8080", 200},
		{`{"node":"unknown","action":"partition","ttl_seconds":1}`, "localhost:8080", 400},
		{`{"action":"heal"}`, "external.test:8080", 403},
		{`{"action":"heal"}`, "127.0.0.1:8080", 200},
	} {
		req := httptest.NewRequest("POST", "/demo/api/cluster/faults", strings.NewReader(tc.body))
		req.Host = tc.host
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%s: got %d: %s", tc.body, w.Code, w.Body.String())
		}
	}
}
