package demo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/transport"
)

func faultInput(w http.ResponseWriter, r *http.Request, v any) bool {
	host, _, err := net.SplitHostPort(r.Host)
	if err != nil || (host != "127.0.0.1" && host != "localhost") {
		fail(w, 403, errors.New("local console host required"))
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if dec.Decode(v) != nil || dec.Decode(new(any)) != io.EOF {
		fail(w, 400, errors.New("invalid fault request"))
		return false
	}
	return true
}

func NodeFaultHandler(next http.Handler, f *transport.Faults) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("GET /debug/raft/faults", func(w http.ResponseWriter, r *http.Request) {
		data, _ := json.Marshal(f.Active())
		reply(w, 200, data)
	})
	mux.HandleFunc("POST /debug/raft/faults", func(w http.ResponseWriter, r *http.Request) {
		var rule transport.FaultRule
		if !faultInput(w, r, &rule) {
			return
		}
		if err := f.Configure(rule); err != nil {
			fail(w, 400, err)
			return
		}
		reply(w, 200, []byte(`{"ok":true}`))
	})
	return http.NewCrossOriginProtection().Handler(mux)
}

func attachClusterFaults(ctx context.Context, client *http.Client, rows []clusterStatusRow) {
	var wg sync.WaitGroup
	for i := range rows {
		if rows[i].Status == nil {
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(rows[idx].Peer.HTTPAddress, "/")+"/debug/raft/faults", nil)
			if err != nil {
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				return
			}
			defer resp.Body.Close()
			var fs transport.FaultStatus
			if resp.StatusCode == 200 && json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&fs) == nil && fs.Active {
				rows[idx].Fault = &fs
			}
		}(i)
	}
	wg.Wait()
}

func registerFaultRoutes(mux *http.ServeMux, client *http.Client, statusClient *http.Client, peers func() []raft.Peer) {
	mux.HandleFunc("GET /demo/api/cluster/faults", func(w http.ResponseWriter, r *http.Request) {
		list := peers()
		rows := make([]clusterStatusRow, len(list))
		for i, p := range list {
			rows[i] = clusterStatusRow{Peer: p, Status: &raft.NodeStatus{ID: p.ID}}
		}
		attachClusterFaults(r.Context(), statusClient, rows)
		active := make(map[string]transport.FaultStatus)
		for _, row := range rows {
			if row.Fault != nil && row.Fault.Active {
				active[row.Peer.ID] = *row.Fault
			}
		}
		data, _ := json.Marshal(map[string]any{"faults": active})
		reply(w, 200, data)
	})
	mux.HandleFunc("POST /demo/api/cluster/faults", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Node string `json:"node"`
			transport.FaultRule
		}
		if !faultInput(w, r, &in) {
			return
		}
		data, _ := json.Marshal(in.FaultRule)
		var failed []string
		count := 0
		for _, p := range peers() {
			if in.Action != "heal" && p.ID != in.Node {
				continue
			}
			count++
			req, err := http.NewRequestWithContext(r.Context(), "POST", strings.TrimRight(p.HTTPAddress, "/")+"/debug/raft/faults", bytes.NewReader(data))
			if err != nil {
				failed = append(failed, p.ID)
				continue
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				failed = append(failed, p.ID)
				continue
			}
			resp.Body.Close()
			if resp.StatusCode != 200 {
				failed = append(failed, fmt.Sprintf("%s (HTTP %d)", p.ID, resp.StatusCode))
			}
		}
		if count == 0 {
			fail(w, 400, errors.New("unknown target node"))
			return
		}
		if len(failed) > 0 {
			fail(w, 502, fmt.Errorf("fault control unconfirmed on %s", strings.Join(failed, ", ")))
			return
		}
		reply(w, 200, []byte(`{"ok":true}`))
	})
}
