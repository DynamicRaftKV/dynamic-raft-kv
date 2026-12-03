package demo

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
)

type verifySuiteRequest struct {
	Seed        int64  `json:"seed"`
	Rounds      int    `json:"rounds"`
	DropRatePct int    `json:"drop_rate_pct"`
	Format      string `json:"format,omitempty"`
}

type verifySuiteResponse struct {
	raft.VerificationReport
	Isolated       bool   `json:"isolated"`
	MarkdownReport string `json:"markdown_report,omitempty"`
}

func registerVerificationRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /demo/api/cluster/verify", func(w http.ResponseWriter, r *http.Request) {
		var req verifySuiteRequest
		if r.Body != nil {
			limited := io.LimitReader(r.Body, 64<<10)
			raw, err := io.ReadAll(limited)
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
					fail(w, http.StatusBadRequest, fmt.Errorf("expected single JSON verification request"))
					return
				}
			}
		}
		if req.Rounds < 0 || req.Rounds > 80 {
			fail(w, http.StatusBadRequest, fmt.Errorf("rounds must be between 0 and 80"))
			return
		}
		if req.DropRatePct < 0 || req.DropRatePct > 50 {
			fail(w, http.StatusBadRequest, fmt.Errorf("drop_rate_pct must be between 0 and 50"))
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

		report := raft.RunVerificationSuite(r.Context(), raft.VerificationConfig{
			Seed:        req.Seed,
			Rounds:      req.Rounds,
			DropRatePct: req.DropRatePct,
		})
		md := report.FormatMarkdown()
		if strings.EqualFold(format, "markdown") || strings.EqualFold(format, "md") {
			w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Content-Disposition", `attachment; filename="raftkv-verification-report.md"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(md))
			return
		}
		data, _ := json.Marshal(verifySuiteResponse{
			VerificationReport: report,
			Isolated:           true,
			MarkdownReport:     md,
		})
		reply(w, http.StatusOK, data)
	})
}
