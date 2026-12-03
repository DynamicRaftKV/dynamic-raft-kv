package demo

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
)

func TestStorageVerificationEndpointPassesInIsolatedTempDir(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := ClusterConsole(ctx, state.NewStore(), nil, nil, false, false)

	// Reject cross-origin verification trigger.
	bad := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/storage/verify", nil)
	bad.Host = "127.0.0.1:8080"
	bad.Header.Set("Origin", "https://evil.example")
	bad.Header.Set("Sec-Fetch-Site", "cross-site")
	bw := httptest.NewRecorder()
	h.ServeHTTP(bw, bad)
	if bw.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-origin verify, got %d", bw.Code)
	}

	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/storage/verify", nil)
	req.Host = "127.0.0.1:8080"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("storage verify failed: HTTP %d %s", w.Code, w.Body.String())
	}
	var report storageVerifyReport
	if err := json.Unmarshal(w.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Overall != "PASSED" || report.TotalCount != 9 || report.PassedCount != 9 || !report.IsolatedTemp {
		t.Fatalf("expected 9/9 passed isolated storage checks, got %+v", report)
	}
}
