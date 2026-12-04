package demo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
)

func TestPhase6VerificationEndpointJSONAndMarkdown(t *testing.T) {
	ctx := t.Context()
	h := ClusterConsole(ctx, state.NewStore(), nil, nil, false, false)

	// 1. Capabilities flag should advertise verification_suite: true.
	capReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/demo/api/cluster/capabilities", nil)
	capW := httptest.NewRecorder()
	h.ServeHTTP(capW, capReq)
	if capW.Code != http.StatusOK {
		t.Fatalf("capabilities failed: %d", capW.Code)
	}
	var caps map[string]bool
	if err := json.Unmarshal(capW.Body.Bytes(), &caps); err != nil {
		t.Fatal(err)
	}
	if !caps["verification_suite"] || !caps["storage_verification"] {
		t.Fatalf("expected verification capabilities true, got %+v", caps)
	}

	// 2. Reject cross-origin verification request.
	bad := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/verify", strings.NewReader(`{"seed":11,"rounds":8}`))
	bad.Header.Set("Origin", "https://evil.example")
	bad.Header.Set("Sec-Fetch-Site", "cross-site")
	badW := httptest.NewRecorder()
	h.ServeHTTP(badW, bad)
	if badW.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-origin verify, got %d", badW.Code)
	}

	// 3. Reject out-of-range bounds cleanly.
	invalid := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/verify", strings.NewReader(`{"rounds":999}`))
	invalidW := httptest.NewRecorder()
	h.ServeHTTP(invalidW, invalid)
	if invalidW.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for excessive rounds, got %d", invalidW.Code)
	}

	// 4. Execute full verification suite in JSON mode.
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/verify", strings.NewReader(`{"seed":2026,"rounds":10,"drop_rate_pct":15}`))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("verify JSON failed: HTTP %d %s", w.Code, w.Body.String())
	}
	var res verifySuiteResponse
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if !res.Isolated || res.Overall != "PASSED" || res.TotalCount != 13 || res.PassedCount != 13 || res.Seed != 2026 {
		t.Fatalf("unexpected verification result: %+v", res)
	}
	if !strings.Contains(res.MarkdownReport, "# Dynamic Raft KV — Phase 6 Verification Report") {
		t.Fatalf("missing embedded markdown report: %q", res.MarkdownReport)
	}

	// 5. Execute raw Markdown format response.
	mdReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/demo/api/cluster/verify?format=markdown", strings.NewReader(`{"seed":42,"rounds":8}`))
	mdW := httptest.NewRecorder()
	h.ServeHTTP(mdW, mdReq)
	if mdW.Code != http.StatusOK {
		t.Fatalf("verify markdown failed: HTTP %d %s", mdW.Code, mdW.Body.String())
	}
	if ct := mdW.Header().Get("Content-Type"); !strings.Contains(ct, "text/markdown") {
		t.Fatalf("expected text/markdown content-type, got %q", ct)
	}
	if !strings.Contains(mdW.Body.String(), "**PASSED**") || !strings.Contains(mdW.Body.String(), "`42`") {
		t.Fatalf("unexpected markdown body:\n%s", mdW.Body.String())
	}
}
