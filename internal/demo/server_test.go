package demo

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
)

func TestDemoUsesRealEngineAndRestores(t *testing.T) {
	h := NewHandler(state.NewStore())
	call := func(method, path, body string, want int) []byte {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, bytes.NewBufferString(body)))
		if w.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body)
		}
		return w.Body.Bytes()
	}
	call("GET", "/demo/", "", 200)
	for _, asset := range []string{
		"/demo/style.css",
		"/demo/cluster.css",
		"/demo/showcase.css",
		"/demo/process.css",
		"/demo/app.js",
		"/demo/cluster-model.js",
		"/demo/cluster.js",
		"/demo/demonstrations.js",
		"/demo/process-model.js",
		"/demo/process.js",
		"/demo/topology.js",
		"/demo/observability-ui.js",
		"/demo/lab-ui.js",
		"/demo/presenter.js",
	} {
		call("GET", asset, "", 200)
	}
	html := string(call("GET", "/demo/", "", 200))
	for _, marker := range []string{
		"process-scenario",
		"auto-membership",
		"cluster-topology-svg",
		"topo-alert-banner",
		"topo-msg-counters",
		"live-put-journey",
		"journey-pipeline",
		"node-inspector",
		"replication-bars",
		"sse-feed",
		"trace-waterfall",
		"log-table-body",
		"storage-commit-split",
		"storage-verify-btn",
		"wal-details",
		"fault-process-list",
		"perf-node-table",
		"perf-scenario",
		"perf-compare-table",
		"perf-export-json",
		"guided-demo-card",
		"guided-demo-run-all",
		"guided-demo-recover",
		"verify-run-all",
		"verify-run-backend",
		"verify-sim-results",
		"delete-node",
		"delete-node-dialog",
	} {
		if !strings.Contains(html, marker) {
			t.Fatalf("index.html missing required showcase element %q", marker)
		}
	}
	call("POST", "/demo/api/command", `{"op":"PUT","key":"demo","value":"before"}`, 200)
	snapshot := call("GET", "/demo/api/snapshot", "", 200)
	call("POST", "/demo/api/command", `{"op":"PUT","key":"demo","value":"after"}`, 200)
	call("POST", "/demo/api/restore", string(snapshot), 200)
	result := call("POST", "/demo/api/command", `{"op":"GET","key":"demo"}`, 200)
	var got state.Result
	if err := json.Unmarshal(result, &got); err != nil || got.Value != "before" || !got.Found {
		t.Fatalf("restore result %s: %v", result, err)
	}
	call("POST", "/demo/api/command", `{"op":"CAS","key":"demo"}`, 400)
	call("POST", "/demo/api/restore", `{"version":2,"data":{}}`, 400)
	view := call("GET", "/demo/api/state", "", 200)
	var status struct {
		Commands int `json:"commands"`
		Snapshot struct {
			Data map[string]string `json:"data"`
		} `json:"snapshot"`
	}
	if err := json.Unmarshal(view, &status); err != nil {
		t.Fatal(err)
	}
	if status.Commands != 3 || status.Snapshot.Data["demo"] != "before" {
		t.Fatalf("unexpected state: %s", view)
	}
}

func TestDemoRejectsCrossOriginMutation(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "http://localhost/demo/api/command", bytes.NewBufferString(`{"op":"PUT","key":"a"}`))
	r.Header.Set("Origin", "https://unrelated.example")
	r.Header.Set("Sec-Fetch-Site", "cross-site")
	w := httptest.NewRecorder()
	NewHandler(state.NewStore()).ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("cross-origin mutation: %d", w.Code)
	}
}
