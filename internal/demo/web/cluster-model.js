'use strict';
// Status is advisory: reachability from the console does not prove that peers
// can communicate with each other or that a read can currently commit.
function activeFault(row) {
  return row?.fault && row.fault.active ? row.fault : null;
}

function isFullPartition(row) {
  const f = activeFault(row);
  return !!(f && ((f.action === 'partition' && !f.peer) || (f.action === 'shape' && !f.peer && (f.drop_percent || 0) >= 100)));
}

function isLinkPartitioned(row, peerId) {
  const f = activeFault(row);
  if (!f) return false;
  if (f.action === 'partition') return !f.peer || f.peer === peerId;
  if (f.action === 'shape' && (f.drop_percent || 0) >= 100) return !f.peer || f.peer === peerId;
  return false;
}

function summarizeCluster(rows) {
  const observed = rows.filter(r => r.status);
  const byId = new Map(rows.map(r => [r.peer.id, r]));
  const candidates = observed.filter(r => r.status.role === 'candidate');
  // A retired process can keep campaigning with increasing terms. Only peers
  // in an observed leader's configuration can contradict its leadership.
  // Include outgoing voters during joint consensus.
  const reportedLeaders = observed.filter(r => r.status.role === 'leader');
  const relevantIDs = new Set(reportedLeaders.flatMap(r => [r.peer.id, ...r.status.peers.map(p => p.id), ...(r.status.outgoing_voters || []).map(p => p.id)]));
  const relevant = reportedLeaders.length ? observed.filter(r => relevantIDs.has(r.peer.id)) : observed;
  const term = Math.max(0, ...relevant.map(r => r.status.term));
  const leaders = observed.filter(r => r.status.role === 'leader' && r.status.term === term);
  const leader = leaders.length === 1 ? leaders[0] : null;
  const partitionedOnline = observed.filter(r => isFullPartition(r)).map(r => r.peer.id);
  const activeFaults = observed.filter(r => activeFault(r)).map(r => ({ id: r.peer.id, fault: activeFault(r) }));
  if (!leader) {
    return {
      leader: null,
      available: 0,
      required: 0,
      votersCount: 0,
      highestTerm: term,
      quorumLost: observed.length > 0,
      electionInProgress: candidates.length > 0,
      candidates: candidates.map(c => c.peer.id),
      partitioned: partitionedOnline,
      activeFaults,
      message: leaders.length > 1
        ? 'Conflicting leader reports. Wait for a fresh observation.'
        : candidates.length > 0
          ? `Leader election in progress at term ${term} (${candidates.map(c => c.peer.id).join(', ')} campaigning).`
          : 'No leader confirmed at the newest observed term. Waiting for election.'
    };
  }
  const voters = leader.status.peers.filter(p => !p.learner);
  const communicating = [];
  const voterPartitioned = [];
  for (const p of voters) {
    const r = byId.get(p.id);
    if (!r?.status) continue;
    if (p.id === leader.peer.id) {
      if (isFullPartition(leader)) voterPartitioned.push(p.id);
      communicating.push(p.id);
      continue;
    }
    if (isFullPartition(r) || isLinkPartitioned(r, leader.peer.id) || isLinkPartitioned(leader, p.id)) {
      voterPartitioned.push(p.id);
      continue;
    }
    communicating.push(p.id);
  }
  const available = communicating.length;
  const required = Math.floor(voters.length / 2) + 1;
  const quorumLost = available < required;
  const partSuffix = partitionedOnline.length
    ? ` (${partitionedOnline.length} partitioned: ${partitionedOnline.join(', ')})`
    : voterPartitioned.length
      ? ` (${voterPartitioned.length} link-isolated)`
      : '';
  return {
    leader,
    available,
    required,
    votersCount: voters.length,
    highestTerm: term,
    quorumLost,
    electionInProgress: candidates.length > 0,
    candidates: candidates.map(c => c.peer.id),
    partitioned: partitionedOnline,
    voterPartitioned,
    activeFaults,
    message: leader.status.membership_pending
      ? 'Membership transition in progress. Both voter sets must satisfy their quorum rules.'
      : quorumLost
        ? `${available} of ${voters.length} voters can communicate${partSuffix}; ${required} required. Quorum lost — operations may time out.`
        : `${available} of ${voters.length} voters can communicate${partSuffix}; ${required} required.` + (partitionedOnline.length ? ' Majority quorum active while isolated node(s) remain HTTP-reachable.' : ' Only a successful command confirms quorum progress.')
  };
}

function readyToPromote(rows, id) {
  const leader = summarizeCluster(rows).leader, s = leader?.status;
  const member = s?.peers.find(p => p.id === id), node = rows.find(r => r.peer.id === id)?.status;
  const prog = leader?.diagnostics?.peer_progress?.[id];
  const leaderLast = leader?.diagnostics?.LastIndex;
  const logSynced = !(prog && typeof leaderLast === 'number' && prog.match_index < leaderLast);
  return !!(s && !s.membership_pending && member?.learner && node && node.term === s.term && node.last_applied >= s.commit_index && logSynced);
}

function membershipHint(rows, memberId) {
  const summary = summarizeCluster(rows || []), leader = summary.leader, s = leader?.status;
  if (!memberId || !s) return { state: 'unknown', text: 'Waiting for a confirmed leader.', canJoin: false, canPromote: false, canRemove: false };
  const retired = new Set(leader.diagnostics?.retired_ids || []);
  if (retired.has(memberId)) {
    return {
      state: 'retired',
      text: `${memberId} was permanently removed and its identity is retired (cannot rejoin; create a fresh node instead).`,
      canJoin: false, canPromote: false, canRemove: false
    };
  }
  const member = s.peers.find(p => p.id === memberId);
  const row = (rows || []).find(r => r.peer.id === memberId);
  if (!member) {
    return row?.status
      ? { state: 'not_member', text: `${memberId} is reachable and unadmitted (ready to Join as learner).`, canJoin: true, canPromote: false, canRemove: false }
      : { state: 'offline_unadmitted', text: `${memberId} is offline and not an admitted member.`, canJoin: false, canPromote: false, canRemove: false };
  }
  if (member.learner) {
    const prog = leader.diagnostics?.peer_progress?.[memberId];
    const syncNote = prog ? ` · matched ${prog.match_index}/${leader.diagnostics?.LastIndex ?? s.commit_index}` : '';
    if (readyToPromote(rows, memberId)) {
      return {
        state: 'learner_ready',
        text: `${memberId} is a caught-up learner at term ${s.term}${syncNote} — ready to Promote to voter.`,
        canJoin: false, canPromote: true, canRemove: true
      };
    }
    return {
      state: 'learner_syncing',
      text: `${memberId} is a learner synchronizing (applied ${row?.status?.last_applied ?? '?'} / commit ${s.commit_index}${syncNote}).`,
      canJoin: false, canPromote: false, canRemove: true
    };
  }
  const voters = s.peers.filter(p => !p.learner);
  if (voters.length <= 1) {
    return { state: 'last_voter', text: `${memberId} is the only active voting member and cannot be removed.`, canJoin: false, canPromote: false, canRemove: false };
  }
  const onlineSet = new Set((rows || []).filter(r => r.status).map(r => r.peer.id));
  const remainingOnline = voters.filter(p => p.id !== memberId && onlineSet.has(p.id)).length;
  const newTotal = voters.length - 1;
  const newRequired = Math.floor(newTotal / 2) + 1;
  if (remainingOnline < newRequired) {
    return {
      state: 'voter_quorum_risk',
      text: `${memberId} is an active voter; removal blocked until enough voters are online (${remainingOnline}/${newTotal} would remain, ${newRequired} required).`,
      canJoin: false, canPromote: false, canRemove: false
    };
  }
  return {
    state: 'voter',
    text: `${memberId} is an active voting member (removal leaves ${remainingOnline}/${newTotal} online voters, ${newRequired} required).`,
    canJoin: false, canPromote: false, canRemove: true
  };
}

// checkElectionSafety verifies no two distinct relevant voters claim leadership
// in the same term based on actual observed node statuses.
function checkElectionSafety(rows) {
  const observed = (rows || []).filter(r => r && r.status);
  const leadersByTerm = new Map();
  const reportedLeaders = observed.filter(r => r.status.role === 'leader');
  const memberIDs = new Set(reportedLeaders.flatMap(r => [r.peer.id, ...(r.status.peers || []).map(p => p.id), ...(r.status.outgoing_voters || []).map(p => p.id)]));
  for (const row of observed) {
    const s = row.status;
    if (s.role !== 'leader') continue;
    if (memberIDs.size > 0 && !memberIDs.has(row.peer.id)) continue;
    if (!leadersByTerm.has(s.term)) leadersByTerm.set(s.term, new Set());
    leadersByTerm.get(s.term).add(s.id || row.peer.id);
  }
  const conflicts = [];
  for (const [term, ids] of leadersByTerm.entries()) {
    if (ids.size > 1) conflicts.push({ term, leaders: [...ids] });
  }
  return {
    ok: conflicts.length === 0,
    observedCount: observed.length,
    conflicts,
    summary: summarizeCluster(rows)
  };
}

// checkLogMatching verifies that for any two node log inspections, committed
// entries sharing the same index have identical term, kind, operation, and key.
function checkLogMatching(inspections) {
  const valid = (inspections || []).filter(l => l && Array.isArray(l.entries));
  const byIndex = new Map();
  const mismatches = [];
  for (const log of valid) {
    const nodeId = log.node_id || 'unknown';
    for (const e of log.entries) {
      if (!e.committed) continue;
      const sig = `${e.term}|${e.kind}|${e.operation || ''}|${e.key || ''}|${e.member_op || ''}|${e.member_id || ''}`;
      if (!byIndex.has(e.index)) {
        byIndex.set(e.index, { sig, nodeId, entry: e });
      } else {
        const prev = byIndex.get(e.index);
        if (prev.sig !== sig) {
          mismatches.push({
            index: e.index,
            first: { nodeId: prev.nodeId, term: prev.entry.term, kind: prev.entry.kind },
            second: { nodeId, term: e.term, kind: e.kind }
          });
        }
      }
    }
  }
  return {
    ok: mismatches.length === 0,
    checkedNodes: valid.length,
    checkedIndices: byIndex.size,
    mismatches
  };
}

// computePercentiles computes real summary statistics from nanosecond durations.
function computePercentiles(durationsNs) {
  const sorted = (durationsNs || []).filter(n => typeof n === 'number' && Number.isFinite(n) && n >= 0).slice().sort((a, b) => a - b);
  const count = sorted.length;
  if (count === 0) {
    return { count: 0, minNs: 0, p50Ns: 0, p95Ns: 0, p99Ns: 0, maxNs: 0, avgNs: 0 };
  }
  const pct = p => sorted[Math.min(count - 1, Math.max(0, Math.ceil(count * p) - 1))];
  const sum = sorted.reduce((acc, v) => acc + v, 0);
  return {
    count,
    minNs: sorted[0],
    p50Ns: pct(0.50),
    p95Ns: pct(0.95),
    p99Ns: pct(0.99),
    maxNs: sorted[count - 1],
    avgNs: Math.round(sum / count)
  };
}

// classifyMessageEvent maps a real Raft SSE event to its actual wire sender,
// receiver, message kind, and acknowledgement status without fabricating traffic.
function classifyMessageEvent(ev) {
  if (!ev || !ev.node_id || !ev.peer_id || ev.node_id === ev.peer_id) return null;
  const attrs = ev.attributes || {};
  switch (ev.type) {
    case 'vote_requested':
      return { from: ev.node_id, to: ev.peer_id, kind: 'election', code: 'RV', label: 'RequestVote', direction: 'request', term: ev.term ?? 0, durationNs: ev.duration_ns || 0 };
    case 'vote_granted':
      return { from: ev.node_id, to: ev.peer_id, kind: 'election', code: 'VOTE+', label: 'Vote Granted', direction: 'ack', success: true, term: ev.term ?? 0, durationNs: ev.duration_ns || 0 };
    case 'vote_denied':
      return { from: ev.node_id, to: ev.peer_id, kind: 'election', code: 'VOTE-', label: 'Vote Denied', direction: 'ack', success: false, term: ev.term ?? 0, durationNs: ev.duration_ns || 0 };
    case 'vote_response':
      return { from: ev.peer_id, to: ev.node_id, kind: 'election', code: attrs.granted ? 'V-ACK' : 'V-NACK', label: attrs.granted ? 'Vote ACK' : 'Vote NACK', direction: 'ack', success: !!attrs.granted, term: ev.term ?? 0, durationNs: ev.duration_ns || 0 };
    case 'append_entries_sent':
      return { from: ev.node_id, to: ev.peer_id, kind: 'replication', code: `AE(${attrs.entry_count ?? 1})`, label: `AppendEntries (${attrs.entry_count ?? 1})`, direction: 'request', entryCount: attrs.entry_count ?? 1, term: ev.term ?? 0, requestId: ev.request_id || '', durationNs: ev.duration_ns || 0 };
    case 'append_entries_response': {
      const ok = attrs.success !== false;
      return { from: ev.peer_id, to: ev.node_id, kind: ok ? 'replication' : 'error', code: ok ? 'ACK' : 'NACK', label: ok ? 'Replication ACK' : 'Replication NACK', direction: 'ack', success: ok, matchedIndex: attrs.matched_index, entryCount: attrs.entry_count ?? 0, term: ev.term ?? 0, requestId: ev.request_id || '', durationNs: ev.duration_ns || 0 };
    }
    case 'append_entries_rejected':
      return { from: ev.node_id, to: ev.peer_id, kind: 'error', code: 'REJ', label: `Append Rejected (${attrs.reason || 'conflict'})`, direction: 'ack', success: false, term: ev.term ?? 0, durationNs: ev.duration_ns || 0 };
    case 'heartbeat_sent':
      return { from: ev.node_id, to: ev.peer_id, kind: 'heartbeat', code: 'HB', label: 'Heartbeat', direction: 'request', term: ev.term ?? 0, durationNs: ev.duration_ns || 0 };
    case 'heartbeat_response': {
      const ok = attrs.success !== false;
      return { from: ev.peer_id, to: ev.node_id, kind: 'heartbeat', code: 'HB-OK', label: 'Heartbeat ACK', direction: 'ack', success: ok, term: ev.term ?? 0, durationNs: ev.duration_ns || 0 };
    }
    case 'snapshot_chunk_sent':
      return { from: ev.node_id, to: ev.peer_id, kind: 'snapshot', code: 'SNAP', label: 'InstallSnapshot', direction: 'request', term: ev.term ?? 0, durationNs: ev.duration_ns || 0 };
    case 'snapshot_installed':
      return { from: ev.node_id, to: ev.peer_id, kind: 'snapshot', code: 'SNAP-OK', label: 'Snapshot Installed', direction: 'ack', success: true, term: ev.term ?? 0, durationNs: ev.duration_ns || 0 };
    case 'rpc_error':
      return { from: ev.node_id, to: ev.peer_id, kind: 'error', code: 'ERR', label: `${attrs.rpc || 'RPC'} Error`, direction: 'request', success: false, error: ev.error || '', term: ev.term ?? 0, requestId: ev.request_id || '', durationNs: ev.duration_ns || 0 };
    default:
      return null;
  }
}

// buildTopologyModel lays out observed cluster nodes on a circle and surfaces
// only real active links seen in recent SSE events within windowMs.
function buildTopologyModel(rows, recentEvents, nowMs, windowMs = 4500) {
  const list = rows || [];
  const summary = summarizeCluster(list);
  const leader = summary.leader;
  const leaderStatus = leader?.status;
  const cx = 350, cy = 224, radius = list.length <= 3 ? 120 : list.length <= 5 ? 140 : 152;
  const retiredSet = new Set(leader?.diagnostics?.retired_ids || []);
  const nodes = list.map((row, i) => {
    const angle = (-Math.PI / 2) + (2 * Math.PI * i) / Math.max(1, list.length);
    const s = row.status;
    const member = leaderStatus?.peers?.find(p => p.id === row.peer.id);
    const selfMember = s?.peers?.find(p => p.id === row.peer.id);
    const outgoing = leaderStatus?.outgoing_voters?.find(p => p.id === row.peer.id);
    const retired = retiredSet.has(row.peer.id);
    const f = activeFault(row);
    const fullPartition = !!(s && isFullPartition(row));
    let state = 'offline';
    if (s) {
      if (retired) state = 'retired';
      else if (fullPartition) state = 'partitioned';
      else if (leaderStatus && !member && !outgoing) state = 'not_member';
      else if (member?.learner || (!leaderStatus && (row.peer.learner || selfMember?.learner))) state = 'learner';
      else state = s.role || 'follower';
    }
    return {
      id: row.peer.id,
      x: Math.round(cx + radius * Math.cos(angle)),
      y: Math.round(cy + radius * Math.sin(angle)),
      state,
      selfRole: s?.role ?? null,
      retired,
      partitioned: fullPartition,
      fault: f,
      hasLinkFault: !!(s && f && (f.peer || f.action === 'shape')),
      term: s?.term ?? null,
      commitIndex: s?.commit_index ?? null,
      lastApplied: s?.last_applied ?? null,
      lastIndex: row.diagnostics?.LastIndex ?? null,
      snapshotIndex: row.diagnostics?.SnapshotIndex ?? null,
      matchIndex: leader?.diagnostics?.peer_progress?.[row.peer.id]?.match_index ?? null,
      managed: !!row.managed,
      outgoing: !!outgoing,
      isLeader: leader?.peer?.id === row.peer.id
    };
  });

  const cutoff = (nowMs || Date.now()) - windowMs;
  const edges = new Map();
  for (const ev of (recentEvents || [])) {
    const msg = classifyMessageEvent(ev);
    if (!msg) continue;
    const ts = Date.parse(ev.timestamp);
    if (Number.isFinite(ts) && ts < cutoff) continue;
    const key = `${msg.from}->${msg.to}:${msg.direction}`;
    edges.set(key, {
      from: msg.from,
      to: msg.to,
      kind: msg.kind,
      code: msg.code,
      label: msg.label,
      direction: msg.direction,
      type: ev.type,
      timestamp: ev.timestamp
    });
  }
  const faultLinks = [];
  for (const row of list) {
    const f = activeFault(row);
    if (!f || !row.status || !f.peer) continue;
    faultLinks.push({
      from: row.peer.id,
      to: f.peer,
      action: f.action,
      delayMs: f.delay_ms || 0,
      jitterMs: f.jitter_ms || 0,
      dropPercent: f.drop_percent || 0,
      remainingMs: f.remaining_ms || 0
    });
  }
  return { nodes, edges: [...edges.values()], faultLinks, summary };
}

function formatVerificationReportMarkdown(report) {
  if (!report) return '';
  const lines = [
    '# Dynamic Raft KV — Verification Report',
    '',
    `- **Generated:** ${report.generatedAt || new Date().toISOString()}`,
    `- **Overall Result:** ${report.overall || 'unknown'}`,
    `- **Passed:** ${report.passedCount ?? 0} / ${report.totalCount ?? 0}`,
    ''
  ];
  if (report.clusterSummary) {
    lines.push(`- **Observed Cluster:** ${report.clusterSummary}`);
    lines.push('');
  }
  lines.push('| Check | Status | Duration (ms) | Evidence |');
  lines.push('|---|---|---:|---|');
  for (const item of (report.checks || [])) {
    const safeEvidence = String(item.evidence || '').replace(/\|/g, '\\|').replace(/\r?\n/g, ' ');
    lines.push(`| ${item.name} | ${item.status} | ${item.durationMs ?? 0} | ${safeEvidence} |`);
  }
  lines.push('');
  if (report.backend && Array.isArray(report.backend.checks)) {
    const b = report.backend;
    const sim = b.simulation || {};
    lines.push('## Phase 6 Backend Consensus & Fault Simulation');
    lines.push('');
    lines.push(`- **Result:** ${b.overall || 'unknown'} (${b.passed_count ?? 0}/${b.total_count ?? 0} in ${b.duration_ms ?? 0} ms)`);
    lines.push(`- **Deterministic Seed / Rounds:** ${b.seed ?? sim.seed ?? 0} / ${b.rounds ?? sim.rounds ?? 0}`);
    lines.push(`- **Simulation Telemetry:** ${sim.ticks_executed ?? 0} ticks, highest term ${sim.highest_term ?? 0}, ${sim.proposals_committed ?? 0}/${sim.proposals_attempted ?? 0} commits, ${sim.partitions_injected ?? 0} partitions, ${sim.packets_dropped ?? 0} dropped RPCs, ${sim.restarts_executed ?? 0} restarts, ${sim.snapshots_installed ?? 0} snapshots, ${sim.safety_checks_run ?? 0} safety audits`);
    lines.push('');
    lines.push('| Backend Check | Category | Status | Duration (ms) | Evidence |');
    lines.push('|---|---|---|---:|---|');
    for (const item of b.checks) {
      const st = item.passed ? 'PASS' : 'FAIL';
      const detail = String(item.passed ? item.evidence : (item.error || item.evidence || '')).replace(/\|/g, '\\|').replace(/\r?\n/g, ' ');
      lines.push(`| ${item.name} | ${item.category || 'raft'} | ${st} | ${item.duration_ms ?? 0} | ${detail} |`);
    }
    lines.push('');
  }
  return lines.join('\n');
}

function formatBenchmarkReportMarkdown(report) {
  if (!report) return '';
  if (report.markdown_report) return report.markdown_report;
  const lines = [
    '# Dynamic Raft KV — Benchmark Report',
    '',
    `- **Generated:** ${report.generated_at || new Date().toISOString()}`,
    `- **Scenario:** ${report.scenario || 'healthy'} · **Mix:** ${report.mix || 'put_get'} · **Ops:** ${report.operations ?? 0} · **Concurrency:** ${report.concurrency ?? 0}`,
    ''
  ];
  lines.push('| Scenario | Throughput (ops/s) | Success % | Fail/Timeout | P50 / P95 / P99 (ms) |');
  lines.push('|---|---:|---:|---:|---|');
  for (const run of (report.runs || [])) {
    if (run.skipped) {
      lines.push(`| ${run.label || run.scenario} | SKIPPED | — | — | ${run.skip_reason || 'Skipped'} |`);
      continue;
    }
    lines.push(`| ${run.label || run.scenario} | ${(run.throughput_ops_sec ?? 0).toFixed(1)} | ${(run.success_rate_pct ?? 0).toFixed(1)}% | ${run.failed ?? 0} / ${run.timeouts ?? 0} | ${run.p50_ms ?? 0} / ${run.p95_ms ?? 0} / ${run.p99_ms ?? 0} |`);
  }
  lines.push('');
  return lines.join('\n');
}

function canDeleteLocalNode(rows, memberId) {
  const row = (rows || []).find(r => r?.peer?.id === memberId);
  if (!row || !row.deletable) {
    return {
      allowed: false,
      needsMembershipRemove: false,
      reason: 'Only dynamically created console nodes (local-*) can be deleted from disk.'
    };
  }
  const leader = summarizeCluster(rows || []).leader;
  if (!leader?.status) {
    const listedAsMember = (rows || []).some(r => r?.status?.peers?.some(p => p.id === memberId));
    if (listedAsMember) {
      return {
        allowed: false,
        needsMembershipRemove: true,
        reason: `Wait for an elected leader before deleting active cluster member ${memberId}.`
      };
    }
    return {
      allowed: true,
      needsMembershipRemove: false,
      reason: `${memberId} is not an active cluster member; its process and local WAL data will be deleted.`
    };
  }
  const inCluster = (leader.status.peers || []).some(p => p.id === memberId);
  if (!inCluster) {
    return {
      allowed: true,
      needsMembershipRemove: false,
      reason: `${memberId} is outside active membership; its process and local WAL data will be deleted.`
    };
  }
  const hint = membershipHint(rows, memberId);
  if (!hint.canRemove) {
    return { allowed: false, needsMembershipRemove: true, reason: hint.text };
  }
  return {
    allowed: true,
    needsMembershipRemove: true,
    reason: `${memberId} will first be safely removed from Raft membership (retiring its ID), then stopped and deleted from disk.`
  };
}

if (typeof module !== 'undefined') {
  module.exports = {
    activeFault,
    isFullPartition,
    summarizeCluster,
    readyToPromote,
    membershipHint,
    canDeleteLocalNode,
    checkElectionSafety,
    checkLogMatching,
    computePercentiles,
    classifyMessageEvent,
    buildTopologyModel,
    formatVerificationReportMarkdown,
    formatBenchmarkReportMarkdown
  };
}
