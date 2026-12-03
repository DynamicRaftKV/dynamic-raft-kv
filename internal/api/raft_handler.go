package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/state"
)

// NewRaftHandler serves KV operations through consensus, including GET. Reads
// therefore require a leader and quorum; there is no stale local-read fallback.
// Membership operations use serialized durable configuration entries.
func NewRaftHandler(node raft.RaftNode, tracers ...RequestTracer) http.Handler {
	var tracer RequestTracer
	if len(tracers) > 0 {
		tracer = tracers[0]
	}
	mux := http.NewServeMux()
	operate := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		reqID := resolveRequestID(r.Header.Get("X-Request-ID"))
		w.Header().Set("X-Request-ID", reqID)
		key := r.PathValue("key")
		if tracer != nil {
			tracer.BeginRequest(reqID, r.Method, key, time.Now().UTC())
		}
		finish := func(status int, redirect, errMsg string) {
			if tracer != nil {
				tracer.EndRequest(reqID, status, redirect, errMsg, time.Now().UTC())
			}
		}
		command := state.Command{Op: state.OpType(r.Method), Key: key}
		if r.Method == http.MethodPut {
			r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
			var body PutRequest
			if !decode(r, &body) || body.Value == nil {
				msg := "expected one JSON object with string value, at most 1 MiB"
				respondError(w, 400, msg)
				finish(400, "", msg)
				return
			}
			command.Value = *body.Value
		}
		data, err := state.EncodeCommand(command)
		if err != nil {
			respondError(w, 400, err.Error())
			finish(400, "", err.Error())
			return
		}
		if tracer != nil {
			tracer.MarkEncoded(reqID, time.Now().UTC())
		}
		ctx, cancel := context.WithTimeout(raft.WithRequestID(r.Context(), reqID), 5*time.Second)
		defer cancel()
		result, err := node.Propose(ctx, data)
		if err != nil {
			switch {
			case errors.Is(err, raft.ErrBusy):
				w.Header().Set("Retry-After", "1")
				respondError(w, 429, err.Error())
				finish(429, "", err.Error())
			case errors.Is(err, raft.ErrNotLeader):
				address := node.Status().LeaderHTTPAddress
				if address != "" {
					if !strings.Contains(address, "://") {
						address = "http://" + address
					}
					base, parseErr := url.Parse(address)
					if parseErr == nil && base.Host != "" && (base.Scheme == "http" || base.Scheme == "https") && base.User == nil && base.RawQuery == "" && base.Fragment == "" {
						location := strings.TrimRight(base.String(), "/") + r.URL.EscapedPath()
						if r.URL.RawQuery != "" {
							location += "?" + r.URL.RawQuery
						}
						w.Header().Set("Location", location)
						msg := "retry at leader; an earlier proposal may have committed"
						respondError(w, http.StatusTemporaryRedirect, msg)
						finish(http.StatusTemporaryRedirect, location, msg)
						return
					}
				}
				msg := "leader unavailable; proposal outcome may be unknown"
				respondError(w, 503, msg)
				finish(503, "", msg)
			case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
				msg := "proposal wait ended; outcome may be unknown"
				respondError(w, 504, msg)
				finish(504, "", msg)
			case errors.Is(err, state.ErrInvalidCommand):
				respondError(w, 400, err.Error())
				finish(400, "", err.Error())
			case errors.Is(err, raft.ErrProposalTooLarge):
				respondError(w, http.StatusRequestEntityTooLarge, err.Error())
				finish(http.StatusRequestEntityTooLarge, "", err.Error())
			default:
				msg := "node unavailable; proposal outcome may be unknown"
				respondError(w, 503, msg)
				finish(503, "", msg)
			}
			return
		}
		var decoded state.Result
		if err := json.Unmarshal(result, &decoded); err != nil {
			msg := "invalid state-machine result"
			respondError(w, 500, msg)
			finish(500, "", msg)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		statusCode := http.StatusOK
		if command.Op == state.OpGet && !decoded.Found {
			statusCode = http.StatusNotFound
			w.WriteHeader(statusCode)
		}
		_, _ = w.Write(result)
		finish(statusCode, "", "")
	}
	mux.HandleFunc("PUT /kv/{key}", operate)
	mux.HandleFunc("GET /kv/{key}", operate)
	mux.HandleFunc("DELETE /kv/{key}", operate)
	mux.HandleFunc("GET /cluster/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(node.Status())
	})
	mux.HandleFunc("POST /cluster/join", membershipHandler(node, "add_learner"))
	mux.HandleFunc("POST /cluster/promote", membershipHandler(node, "promote"))
	mux.HandleFunc("POST /cluster/remove", membershipHandler(node, "remove"))
	return mux
}
