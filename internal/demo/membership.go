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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/transport"
)

type clusterStatusRow struct {
	Peer        raft.Peer              `json:"peer"`
	Status      *raft.NodeStatus       `json:"status,omitempty"`
	Error       string                 `json:"error,omitempty"`
	Diagnostics *raft.Diagnostics      `json:"diagnostics,omitempty"`
	Fault       *transport.FaultStatus `json:"fault,omitempty"`
	Managed     bool                   `json:"managed"`
	Deletable   bool                   `json:"deletable,omitempty"`
}

func probeCluster(ctx context.Context, statusClient *http.Client, allPeers func() []raft.Peer, manager *LocalNodes) []clusterStatusRow {
	peers := allPeers()
	managed := map[string]bool{}
	deletable := map[string]bool{}
	if manager != nil {
		for _, p := range manager.Peers() {
			managed[p.ID] = true
			if manager.CanDelete(p.ID) {
				deletable[p.ID] = true
			}
		}
	}
	probe := func(p raft.Peer) clusterStatusRow {
		item := clusterStatusRow{Peer: p, Managed: managed[p.ID], Deletable: deletable[p.ID]}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(p.HTTPAddress, "/")+"/cluster/status", nil)
		if req == nil {
			item.Error = "Invalid configured address"
			return item
		}
		resp, err := statusClient.Do(req)
		if err != nil {
			item.Error = "Offline or unreachable"
			return item
		}
		var status raft.NodeStatus
		if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&status) != nil {
			item.Error = "Status unavailable"
		} else {
			item.Status = &status
		}
		resp.Body.Close()
		if item.Status != nil {
			diagReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(p.HTTPAddress, "/")+"/debug/raft", nil)
			if diagReq != nil {
				if result, e := statusClient.Do(diagReq); e == nil {
					var d raft.Diagnostics
					if result.StatusCode == 200 && json.NewDecoder(io.LimitReader(result.Body, 1<<20)).Decode(&d) == nil {
						item.Diagnostics = &d
					}
					result.Body.Close()
				}
			}
		}
		return item
	}
	rows := make([]clusterStatusRow, len(peers))
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	for i, p := range peers {
		wg.Add(1)
		go func(idx int, peer raft.Peer) {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			rows[idx] = probe(peer)
		}(i, p)
	}
	wg.Wait()
	return rows
}

func confirmedLeaderRow(rows []clusterStatusRow) (*clusterStatusRow, string) {
	observed := make([]clusterStatusRow, 0, len(rows))
	relevantIDs := map[string]bool{}
	var reportedLeaders []clusterStatusRow
	for _, r := range rows {
		if r.Status == nil {
			continue
		}
		observed = append(observed, r)
		if r.Status.Role == raft.Leader {
			reportedLeaders = append(reportedLeaders, r)
			relevantIDs[r.Peer.ID] = true
			for _, p := range r.Status.Peers {
				relevantIDs[p.ID] = true
			}
			for _, p := range r.Status.OutgoingVoters {
				relevantIDs[p.ID] = true
			}
		}
	}
	if len(observed) == 0 {
		return nil, "no cluster nodes are currently reachable"
	}
	var highestTerm uint64
	for _, r := range observed {
		if len(reportedLeaders) > 0 && !relevantIDs[r.Peer.ID] {
			continue
		}
		if r.Status.Term > highestTerm {
			highestTerm = r.Status.Term
		}
	}
	var matchIdx []int
	for i := range rows {
		r := rows[i]
		if r.Status != nil && r.Status.Role == raft.Leader && r.Status.Term == highestTerm {
			matchIdx = append(matchIdx, i)
		}
	}
	if len(matchIdx) == 0 {
		return nil, fmt.Sprintf("no confirmed leader at term %d; wait for election", highestTerm)
	}
	if len(matchIdx) > 1 {
		return nil, fmt.Sprintf("conflicting leaders observed at term %d; wait for election to settle", highestTerm)
	}
	leader := rows[matchIdx[0]]
	return &leader, ""
}

func findStatusRow(rows []clusterStatusRow, id string) *clusterStatusRow {
	for i := range rows {
		if rows[i].Peer.ID == id {
			return &rows[i]
		}
	}
	return nil
}

func memberInPeerList(peers []raft.Peer, id string) (raft.Peer, bool) {
	for _, p := range peers {
		if p.ID == id {
			return p, true
		}
	}
	return raft.Peer{}, false
}

func isLearnerSynced(leader *clusterStatusRow, target *clusterStatusRow, id string) (bool, string) {
	if target == nil || target.Status == nil {
		return false, fmt.Sprintf("learner %s is unreachable", id)
	}
	if target.Status.Term != leader.Status.Term {
		return false, fmt.Sprintf("learner %s is at term %d (waiting for leader term %d)", id, target.Status.Term, leader.Status.Term)
	}
	if target.Status.LastApplied < leader.Status.CommitIndex {
		return false, fmt.Sprintf("learner %s applied %d / leader commit %d", id, target.Status.LastApplied, leader.Status.CommitIndex)
	}
	if leader.Diagnostics != nil && leader.Diagnostics.PeerProgress != nil {
		if prog, ok := leader.Diagnostics.PeerProgress[id]; ok {
			if prog.MatchIndex < leader.Diagnostics.LastIndex {
				return false, fmt.Sprintf("leader matched %d / %d entries for %s", prog.MatchIndex, leader.Diagnostics.LastIndex, id)
			}
		}
	}
	return true, ""
}

type transitionStage struct {
	Step      string `json:"step"`
	Status    string `json:"status"`
	RequestID string `json:"request_id,omitempty"`
	Detail    string `json:"detail,omitempty"`
}

func registerMembershipTransitionRoutes(
	mux *http.ServeMux,
	client *http.Client,
	statusClient *http.Client,
	allPeers func() []raft.Peer,
	lookup func(string) (raft.Peer, bool),
	manager *LocalNodes,
	obs *clusterObservability,
) {
	postLeaderOp := func(ctx context.Context, leaderHTTP, op, reqID string, payload any) (int, error) {
		body, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(leaderHTTP, "/")+"/cluster/"+op, bytes.NewReader(body))
		if err != nil {
			return http.StatusBadRequest, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", reqID)
		resp, err := client.Do(req)
		if err != nil {
			return http.StatusServiceUnavailable, fmt.Errorf("leader request failed: %w", err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if resp.StatusCode == http.StatusTemporaryRedirect {
			return http.StatusConflict, errors.New("leader changed during transition; refresh status before retrying")
		}
		if resp.StatusCode >= 400 {
			var errObj struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal(raw, &errObj)
			msg := strings.TrimSpace(errObj.Error)
			if msg == "" {
				msg = strings.TrimSpace(string(raw))
			}
			if msg == "" {
				msg = fmt.Sprintf("membership %s failed with HTTP %d", op, resp.StatusCode)
			}
			return resp.StatusCode, errors.New(msg)
		}
		return resp.StatusCode, nil
	}

	mux.HandleFunc("POST /demo/api/cluster/membership/transition", func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil || (host != "127.0.0.1" && host != "localhost") {
			fail(w, http.StatusForbidden, errors.New("local console host required"))
			return
		}
		// The transition wait may exceed the regular 10-second HTTP write deadline.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(35 * time.Second))
		if obs != nil {
			obs.ensureWatchers()
		}
		var in struct {
			Action    string `json:"action"`
			Member    string `json:"member"`
			TimeoutMs int    `json:"timeout_ms,omitempty"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&in); err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		if dec.Decode(new(any)) != io.EOF {
			fail(w, http.StatusBadRequest, errors.New("expected one JSON transition request"))
			return
		}
		if in.Action != "join" && in.Action != "promote" && in.Action != "remove" && in.Action != "admit_and_promote" {
			fail(w, http.StatusBadRequest, errors.New("unsupported membership transition action"))
			return
		}
		targetPeer, ok := lookup(in.Member)
		if !ok {
			fail(w, http.StatusBadRequest, errors.New("unknown configured or managed member"))
			return
		}
		timeout := 15 * time.Second
		if in.TimeoutMs > 0 {
			timeout = time.Duration(in.TimeoutMs) * time.Millisecond
			if timeout < 2*time.Second {
				timeout = 2 * time.Second
			}
			if timeout > 30*time.Second {
				timeout = 30 * time.Second
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()

		rows := probeCluster(ctx, statusClient, allPeers, manager)
		leader, leaderErr := confirmedLeaderRow(rows)
		if leader == nil {
			fail(w, http.StatusConflict, errors.New(leaderErr))
			return
		}
		if leader.Status.MembershipPending {
			fail(w, http.StatusConflict, errors.New("membership transition already in progress; wait until stable"))
			return
		}
		if leader.Diagnostics != nil && slices.Contains(leader.Diagnostics.RetiredIDs, in.Member) {
			fail(w, http.StatusConflict, fmt.Errorf("%s is permanently retired after removal and cannot rejoin; create a fresh node instead", in.Member))
			return
		}

		currentMember, inCluster := memberInPeerList(leader.Status.Peers, in.Member)
		targetRow := findStatusRow(rows, in.Member)
		baseReqID := resolveDemoRequestID(r.Header.Get("X-Request-ID"))
		w.Header().Set("X-Request-ID", baseReqID)

		var stages []transitionStage
		switch in.Action {
		case "join":
			if inCluster {
				fail(w, http.StatusConflict, fmt.Errorf("%s is already a cluster member", in.Member))
				return
			}
			if targetRow == nil || targetRow.Status == nil {
				fail(w, http.StatusConflict, fmt.Errorf("target node %s is unreachable; start or restart it before joining", in.Member))
				return
			}
			reqID := baseReqID + "-join"
			code, err := postLeaderOp(ctx, leader.Peer.HTTPAddress, "join", reqID, map[string]string{
				"id":           targetPeer.ID,
				"grpc_address": targetPeer.GRPCAddress,
				"http_address": targetPeer.HTTPAddress,
			})
			if err != nil {
				fail(w, code, err)
				return
			}
			stages = append(stages, transitionStage{Step: "join_learner", Status: "committed", RequestID: reqID, Detail: fmt.Sprintf("%s admitted as learner", in.Member)})

		case "promote":
			if !inCluster {
				fail(w, http.StatusConflict, fmt.Errorf("%s must join as a learner before promotion", in.Member))
				return
			}
			if !currentMember.Learner {
				fail(w, http.StatusConflict, fmt.Errorf("%s is already a voting member", in.Member))
				return
			}
			if synced, reason := isLearnerSynced(leader, targetRow, in.Member); !synced {
				fail(w, http.StatusConflict, fmt.Errorf("unsafe promotion: %s", reason))
				return
			}
			reqID := baseReqID + "-promote"
			code, err := postLeaderOp(ctx, leader.Peer.HTTPAddress, "promote", reqID, map[string]string{"id": in.Member})
			if err != nil {
				fail(w, code, err)
				return
			}
			stages = append(stages, transitionStage{Step: "promote_voter", Status: "proposed", RequestID: reqID, Detail: "joint consensus proposed"})

		case "admit_and_promote":
			if inCluster && !currentMember.Learner {
				fail(w, http.StatusConflict, fmt.Errorf("%s is already a voting member", in.Member))
				return
			}
			if !inCluster {
				if targetRow == nil || targetRow.Status == nil {
					fail(w, http.StatusConflict, fmt.Errorf("target node %s is unreachable; start or restart it before admitting", in.Member))
					return
				}
				joinReqID := baseReqID + "-join"
				code, err := postLeaderOp(ctx, leader.Peer.HTTPAddress, "join", joinReqID, map[string]string{
					"id":           targetPeer.ID,
					"grpc_address": targetPeer.GRPCAddress,
					"http_address": targetPeer.HTTPAddress,
				})
				if err != nil {
					fail(w, code, err)
					return
				}
				stages = append(stages, transitionStage{Step: "join_learner", Status: "committed", RequestID: joinReqID, Detail: fmt.Sprintf("%s admitted as learner", in.Member)})
			} else {
				stages = append(stages, transitionStage{Step: "join_learner", Status: "already_learner", Detail: fmt.Sprintf("%s already learner", in.Member)})
			}

			// Wait for log/snapshot synchronization on both leader match index and learner apply index.
			var lastSyncReason string
			synced := false
			for ctx.Err() == nil {
				curRows := probeCluster(ctx, statusClient, allPeers, manager)
				curLeader, _ := confirmedLeaderRow(curRows)
				if curLeader != nil && !curLeader.Status.MembershipPending {
					leader = curLeader
					curTarget := findStatusRow(curRows, in.Member)
					okSync, reason := isLearnerSynced(curLeader, curTarget, in.Member)
					if okSync {
						synced = true
						stages = append(stages, transitionStage{Step: "log_sync", Status: "caught_up", Detail: fmt.Sprintf("applied %d / term %d", curTarget.Status.LastApplied, curTarget.Status.Term)})
						break
					}
					lastSyncReason = reason
				}
				select {
				case <-ctx.Done():
				case <-time.After(120 * time.Millisecond):
				}
			}
			if !synced {
				if lastSyncReason == "" {
					lastSyncReason = "timed out waiting for learner catch-up"
				}
				fail(w, http.StatusGatewayTimeout, fmt.Errorf("learner catch-up incomplete before promote: %s", lastSyncReason))
				return
			}

			promReqID := baseReqID + "-promote"
			code, err := postLeaderOp(ctx, leader.Peer.HTTPAddress, "promote", promReqID, map[string]string{"id": in.Member})
			if err != nil {
				fail(w, code, err)
				return
			}
			stages = append(stages, transitionStage{Step: "promote_voter", Status: "proposed", RequestID: promReqID, Detail: "joint consensus proposed"})

		case "remove":
			if !inCluster {
				fail(w, http.StatusConflict, fmt.Errorf("%s is not currently a cluster member", in.Member))
				return
			}
			if !currentMember.Learner {
				voters := 0
				remainingOnline := 0
				for _, p := range leader.Status.Peers {
					if p.Learner {
						continue
					}
					voters++
					if p.ID != in.Member {
						row := findStatusRow(rows, p.ID)
						if row != nil && row.Status != nil {
							remainingOnline++
						}
					}
				}
				if voters <= 1 {
					fail(w, http.StatusConflict, errors.New("unsafe removal: cannot remove the last remaining voter"))
					return
				}
				newTotal := voters - 1
				newRequired := newTotal/2 + 1
				if remainingOnline < newRequired {
					fail(w, http.StatusConflict, fmt.Errorf("unsafe removal: removing %s leaves %d of %d voters online (%d required for quorum)", in.Member, remainingOnline, newTotal, newRequired))
					return
				}
			}
			remReqID := baseReqID + "-remove"
			code, err := postLeaderOp(ctx, leader.Peer.HTTPAddress, "remove", remReqID, map[string]string{"id": in.Member})
			if err != nil {
				fail(w, code, err)
				return
			}
			stages = append(stages, transitionStage{Step: "remove_member", Status: "proposed", RequestID: remReqID, Detail: "removal entry proposed"})
		}

		// For actions entering joint consensus (or completing promotion/removal), settle cleanly.
		var finalStatus *raft.NodeStatus
		var finalLeaderID string
		settleDeadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(settleDeadline) && ctx.Err() == nil {
			curRows := probeCluster(ctx, statusClient, allPeers, manager)
			curLeader, _ := confirmedLeaderRow(curRows)
			if curLeader != nil && !curLeader.Status.MembershipPending {
				p, exists := memberInPeerList(curLeader.Status.Peers, in.Member)
				settled := (in.Action == "join" && exists && p.Learner) ||
					((in.Action == "promote" || in.Action == "admit_and_promote") && exists && !p.Learner) ||
					(in.Action == "remove" && !exists)
				if settled {
					finalStatus = curLeader.Status
					finalLeaderID = curLeader.Peer.ID
					break
				}
			}
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
			}
		}
		if finalStatus == nil {
			fail(w, http.StatusGatewayTimeout, fmt.Errorf("membership transition %s proposed; inspect status for joint-consensus completion", in.Action))
			return
		}
		if in.Action == "promote" || in.Action == "admit_and_promote" || in.Action == "remove" {
			stages = append(stages, transitionStage{Step: "joint_finalized", Status: "stable", Detail: fmt.Sprintf("membership finalized at index %d (leader %s)", finalStatus.ConfigurationIndex, finalLeaderID)})
		}

		data, _ := json.Marshal(map[string]any{
			"ok":        true,
			"action":    in.Action,
			"member":    in.Member,
			"leader_id": finalLeaderID,
			"stages":    stages,
			"status":    finalStatus,
		})
		reply(w, http.StatusOK, data)
	})
}
