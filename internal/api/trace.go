package api

import (
	"crypto/rand"
	"fmt"
	"sync/atomic"
	"time"
)

// RequestTracer records HTTP-level request pipeline milestones without
// affecting consensus or mutating client responses.
type RequestTracer interface {
	BeginRequest(requestID, method, key string, at time.Time)
	MarkEncoded(requestID string, at time.Time)
	EndRequest(requestID string, status int, redirect, errMsg string, at time.Time)
}

var requestSeq atomic.Uint64

func resolveRequestID(incoming string) string {
	if isValidRequestID(incoming) {
		return incoming
	}
	var b [6]byte
	if _, err := rand.Read(b[:]); err == nil {
		return fmt.Sprintf("req-%x-%d", b[:], requestSeq.Add(1))
	}
	return fmt.Sprintf("req-%d-%d", time.Now().UnixNano(), requestSeq.Add(1))
}

func isValidRequestID(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}
