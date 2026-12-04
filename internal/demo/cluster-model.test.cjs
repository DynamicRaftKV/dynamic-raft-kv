const { test } = require('node:test');
const assert = require('node:assert/strict');
const {
 summarizeCluster,
 readyToPromote,
 membershipHint,
 checkElectionSafety,
 checkLogMatching,
 computePercentiles,
 classifyMessageEvent,
 buildTopologyModel,
 formatVerificationReportMarkdown
} = require('./web/cluster-model.js');

const peers = [1, 2, 3].map(id => ({ id: String(id), learner: false }));
const row = (id, role, term, extra = {}) => ({
 peer: { id: String(id) },
 status: { role, term, peers, ...extra }
});

test('an isolated old leader is not selected over a newer term', () => {
 assert.equal(summarizeCluster([row(1, 'leader', 1), row(2, 'candidate', 2)]).leader, null);
});

test('contradictory same-term leaders are not presented as authoritative', () => {
 assert.equal(summarizeCluster([row(1, 'leader', 2), row(2, 'leader', 2)]).leader, null);
});

test('reachable leader alone does not imply quorum', () => {
 const s = summarizeCluster([row(1, 'leader', 2), { peer: peers[1] }]);
 assert.equal(s.available, 1);
 assert.equal(s.required, 2);
 assert.match(s.message, /may time out/);
});

test('joint membership avoids a misleading single-majority summary', () => {
 const r = row(1, 'leader', 2);
 r.status.membership_pending = true;
 assert.match(summarizeCluster([r]).message, /Both voter sets/);
});

test('missing observations clear the leader', () => assert.equal(summarizeCluster([]).leader, null));

test('automatic promotion waits for a current caught-up learner and stable membership', () => {
 const leader = row(1, 'leader', 3);
 leader.status.peers = [...peers, { id: '4', learner: true }];
 leader.status.commit_index = 10;
 const learner = row(4, 'follower', 3);
 learner.status.last_applied = 9;
 assert.equal(readyToPromote([leader, learner], '4'), false);
 learner.status.last_applied = 10;
 assert.equal(readyToPromote([leader, learner], '4'), true);
 leader.status.membership_pending = true;
 assert.equal(readyToPromote([leader, learner], '4'), false);
 leader.status.membership_pending = false;
 learner.status.term = 2;
 assert.equal(readyToPromote([leader, learner], '4'), false);
 assert.equal(readyToPromote([leader], '4'), false);
 assert.equal(readyToPromote([leader, learner], 'unknown'), false);
});

test('retired high-term process cannot hide a current leader', () => {
 const leader = row(1, 'leader', 3), retired = row(4, 'candidate', 1000);
 assert.equal(summarizeCluster([leader, retired]).leader, leader);
 leader.status.outgoing_voters = [{ id: '4' }];
 assert.equal(summarizeCluster([leader, retired]).leader, null);
});

test('election safety detects split-brain leaders in same term and passes single leader', () => {
 const valid = checkElectionSafety([row(1, 'leader', 4), row(2, 'follower', 4), row(3, 'follower', 4)]);
 assert.equal(valid.ok, true);
 const split = checkElectionSafety([row(1, 'leader', 4), row(2, 'leader', 4)]);
 assert.equal(split.ok, false);
 assert.equal(split.conflicts[0].term, 4);
 assert.equal(split.conflicts[0].leaders.length, 2);
});

test('log matching detects mismatched committed entries across nodes', () => {
 const okRes = checkLogMatching([
  { node_id: 'node1', entries: [{ index: 1, term: 1, kind: 'noop', committed: true }, { index: 2, term: 1, kind: 'command', operation: 'PUT', key: 'a', committed: true }] },
  { node_id: 'node2', entries: [{ index: 1, term: 1, kind: 'noop', committed: true }, { index: 2, term: 1, kind: 'command', operation: 'PUT', key: 'a', committed: true }] }
 ]);
 assert.equal(okRes.ok, true);
 assert.equal(okRes.checkedIndices, 2);

 const badRes = checkLogMatching([
  { node_id: 'node1', entries: [{ index: 2, term: 1, kind: 'command', operation: 'PUT', key: 'a', committed: true }] },
  { node_id: 'node2', entries: [{ index: 2, term: 2, kind: 'command', operation: 'PUT', key: 'a', committed: true }] }
 ]);
 assert.equal(badRes.ok, false);
 assert.equal(badRes.mismatches[0].index, 2);
});

test('computePercentiles handles empty and populated nanosecond arrays', () => {
 assert.deepEqual(computePercentiles([]), { count: 0, minNs: 0, p50Ns: 0, p95Ns: 0, p99Ns: 0, maxNs: 0, avgNs: 0 });
 const stats = computePercentiles([100, 200, 300, 400, 500, 600, 700, 800, 900, 1000]);
 assert.equal(stats.count, 10);
 assert.equal(stats.minNs, 100);
 assert.equal(stats.p50Ns, 500);
 assert.equal(stats.p95Ns, 1000);
 assert.equal(stats.maxNs, 1000);
 assert.equal(stats.avgNs, 550);
});

test('buildTopologyModel derives nodes and real recent edges without fabricating links', () => {
 const now = Date.parse('2026-12-03T15:00:05Z');
 const rows = [
  row(1, 'leader', 2, { commit_index: 5, last_applied: 5 }),
  row(2, 'follower', 2, { commit_index: 5, last_applied: 5 }),
  { peer: { id: '3' } }
 ];
 const events = [
  { node_id: '1', peer_id: '2', type: 'append_entries_sent', timestamp: '2026-12-03T15:00:04Z' },
  { node_id: '1', peer_id: '3', type: 'rpc_error', timestamp: '2026-12-03T15:00:00Z' } // stale (>4s)
 ];
 const topo = buildTopologyModel(rows, events, now, 4000);
 assert.equal(topo.nodes.length, 3);
 assert.equal(topo.nodes[0].state, 'leader');
 assert.equal(topo.nodes[2].state, 'offline');
 assert.equal(topo.edges.length, 1);
 assert.equal(topo.edges[0].kind, 'replication');
});

test('formatVerificationReportMarkdown produces structured table', () => {
 const md = formatVerificationReportMarkdown({
  generatedAt: '2026-12-03T15:00:00Z',
  overall: 'PASSED',
  passedCount: 2,
  totalCount: 2,
  clusterSummary: 'node1 leader term 1',
  checks: [{ name: 'Election Safety', status: 'PASS', durationMs: 12, evidence: '1 leader in term 1' }]
 });
 assert.match(md, /PASSED/);
 assert.match(md, /Election Safety \| PASS \| 12/);
});

test('classifyMessageEvent maps response ACKs from responder back to requester and separates directional edges', () => {
 const hbOut = classifyMessageEvent({ node_id: 'node1', peer_id: 'node2', type: 'heartbeat_sent', term: 2 });
 assert.equal(hbOut.from, 'node1');
 assert.equal(hbOut.to, 'node2');
 assert.equal(hbOut.direction, 'request');

 const repAck = classifyMessageEvent({ node_id: 'node1', peer_id: 'node2', type: 'append_entries_response', term: 2, attributes: { success: true, matched_index: 9 } });
 assert.equal(repAck.from, 'node2');
 assert.equal(repAck.to, 'node1');
 assert.equal(repAck.direction, 'ack');
 assert.equal(repAck.code, 'ACK');

 const now = Date.parse('2026-12-03T15:00:05Z');
 const topo = buildTopologyModel(
  [row(1, 'leader', 2, { peers: [...peers, { id: '4', learner: true }] }), { peer: { id: '4', learner: true }, status: { role: 'follower', term: 2, peers: [...peers, { id: '4', learner: true }] } }],
  [
   { node_id: '1', peer_id: '4', type: 'append_entries_sent', timestamp: '2026-12-03T15:00:04Z' },
   { node_id: '1', peer_id: '4', type: 'append_entries_response', timestamp: '2026-12-03T15:00:04.100Z', attributes: { success: true } }
  ],
  now,
  4500
 );
 assert.equal(topo.nodes[1].state, 'learner');
 assert.equal(topo.edges.length, 2);
 assert.equal(topo.edges[0].from, '1');
 assert.equal(topo.edges[1].from, '4');
 assert.equal(topo.summary.quorumLost, true);
});

test('membershipHint identifies retired IDs, learner sync lag, and unsafe removals', () => {
 const leader = row(1, 'leader', 4, { peers: [...peers, { id: '4', learner: true }], commit_index: 12, last_applied: 12 });
 leader.diagnostics = { LastIndex: 12, retired_ids: ['retired-node'], peer_progress: { '4': { match_index: 10, next_index: 11, learner: true } } };
 const learner = row(4, 'follower', 4, { commit_index: 12, last_applied: 12 });
 const retiredHint = membershipHint([leader, row(2, 'follower', 4), row(3, 'follower', 4), learner, { peer: { id: 'retired-node' }, status: { role: 'follower', term: 1, peers } }], 'retired-node');
 assert.equal(retiredHint.state, 'retired');
 assert.equal(retiredHint.canJoin, false);

 // Even when learner reports last_applied=12, leader peer_progress match_index=10 gates promotion until caught up.
 assert.equal(readyToPromote([leader, learner], '4'), false);
 const syncHint = membershipHint([leader, learner], '4');
 assert.equal(syncHint.state, 'learner_syncing');

 // Unsafe voter removal when node 3 is offline: removing node 2 leaves 1/2 voters online (<2 required).
 const unsafeRemove = membershipHint([leader, row(2, 'follower', 4), { peer: { id: '3' } }], '2');
 assert.equal(unsafeRemove.state, 'voter_quorum_risk');
 assert.equal(unsafeRemove.canRemove, false);

  // Retired node is marked retired in topology model.
  const topo = buildTopologyModel([leader, { peer: { id: 'retired-node' }, status: { role: 'follower', term: 1, peers } }], [], Date.now());
  assert.equal(topo.nodes[1].state, 'retired');
 });

 test('summarizeCluster and buildTopologyModel distinguish online partitioned nodes and update quorum counts', () => {
  const n1 = row(1, 'leader', 3);
  const n2 = row(2, 'follower', 3);
  const n3 = row(3, 'follower', 3);
  // Partition both followers while keeping HTTP reachable: HTTP=3/3 yet communicating=1/3 -> quorum lost!
  n2.fault = { active: true, action: 'partition', remaining_ms: 9000 };
  n3.fault = { active: true, action: 'partition', remaining_ms: 9000 };
  const sLost = summarizeCluster([n1, n2, n3]);
  assert.equal(sLost.available, 1);
  assert.equal(sLost.required, 2);
  assert.equal(sLost.quorumLost, true);
  assert.deepEqual(sLost.partitioned, ['2', '3']);

  const topo = buildTopologyModel([n1, n2, n3], [], Date.now());
  assert.equal(topo.nodes[1].state, 'partitioned');
  assert.equal(topo.nodes[2].state, 'partitioned');

  // Directed asymmetric link fault between n1 -> n3 with offline n2 keeps communicating=2/3 unless dropped 100%.
  delete n3.fault;
  n2.fault = { active: true, action: 'shape', peer: '1', delay_ms: 200, jitter_ms: 50, drop_percent: 25, remaining_ms: 5000 };
  const sShaped = summarizeCluster([n1, n2, { peer: { id: '3' } }]);
  assert.equal(sShaped.available, 2);
  assert.equal(sShaped.quorumLost, false);
  n2.fault.drop_percent = 100;
  assert.equal(summarizeCluster([n1, n2, { peer: { id: '3' } }]).quorumLost, true);
  const shapedTopo = buildTopologyModel([n1, n2, n3], [], Date.now());
  assert.equal(shapedTopo.faultLinks.length, 1);
  assert.equal(shapedTopo.faultLinks[0].from, '2');
  assert.equal(shapedTopo.faultLinks[0].to, '1');
 });

test('formatVerificationReportMarkdown includes Phase 6 backend simulation section', () => {
 const md = formatVerificationReportMarkdown({
  generatedAt: '2026-12-04T00:00:00Z',
  overall: 'PASSED',
  passedCount: 7,
  totalCount: 7,
  clusterSummary: '3/3 reachable voters.',
  checks: [{ name: '1. Quorum', status: 'PASS', durationMs: 12, evidence: '3/3 reachable' }],
  backend: {
   overall: 'PASSED',
   passed_count: 12,
   total_count: 12,
   duration_ms: 410,
   seed: 20261204,
   rounds: 16,
   simulation: {
    seed: 20261204,
    rounds: 16,
    ticks_executed: 320,
    highest_term: 9,
    proposals_committed: 17,
    proposals_attempted: 17,
    partitions_injected: 6,
    packets_dropped: 22,
    restarts_executed: 2,
    snapshots_installed: 1,
    safety_checks_run: 320
   },
   checks: [
    { name: 'Election Safety', category: 'safety', passed: true, duration_ms: 5, evidence: '1 leader per term' }
   ]
  }
 });
 assert.match(md, /Phase 6 Backend Consensus & Fault Simulation/);
 assert.match(md, /20261204 \/ 16/);
 assert.match(md, /320 ticks, highest term 9/);
 assert.match(md, /\| Election Safety \| safety \| PASS \| 5 \| 1 leader per term \|/);
});

test('formatBenchmarkReportMarkdown formats runs cleanly when backend markdown omitted', () => {
 const { canDeleteLocalNode, formatBenchmarkReportMarkdown } = require('./web/cluster-model.js');
 const md = formatBenchmarkReportMarkdown({
  scenario: 'compare_all',
  mix: 'put_get',
  operations: 40,
  concurrency: 4,
  runs: [
   { label: 'Healthy cluster', throughput_ops_sec: 120.5, success_rate_pct: 100, failed: 0, timeouts: 0, p50_ms: 4.1, p95_ms: 8.2, p99_ms: 9.5 },
   { label: 'Partitioned follower', skipped: true, skip_reason: 'faults off' }
  ]
 });
 assert.match(md, /\| Healthy cluster \| 120\.5 \| 100\.0% \| 0 \/ 0 \| 4\.1 \/ 8\.2 \/ 9\.5 \|/);
 assert.match(md, /\| Partitioned follower \| SKIPPED \| — \| — \| faults off \|/);
});

test('canDeleteLocalNode enforces deletable flag, membership removal order, and quorum safety', () => {
 const { canDeleteLocalNode } = require('./web/cluster-model.js');
 const basePeers = [{ id: '1', learner: false }, { id: '2', learner: false }, { id: '3', learner: false }];
 const n1 = { peer: { id: '1' }, status: { id: '1', role: 'leader', term: 2, peers: basePeers }, deletable: false };
 const n2 = { peer: { id: '2' }, status: { id: '2', role: 'follower', term: 2, peers: basePeers }, deletable: false };
 const n3 = { peer: { id: '3' }, status: { id: '3', role: 'follower', term: 2, peers: basePeers }, deletable: false };
 const local = { peer: { id: 'local-a1' }, status: { id: 'local-a1', role: 'follower', term: 2, peers: basePeers }, deletable: true };

 // Seed node cannot be deleted.
 assert.equal(canDeleteLocalNode([n1, n2, n3], '2').allowed, false);

 // Unadmitted local-* node deletes directly without membership removal.
 const direct = canDeleteLocalNode([n1, n2, n3, local], 'local-a1');
 assert.equal(direct.allowed, true);
 assert.equal(direct.needsMembershipRemove, false);

 // Admitted local learner requires safe membership removal first.
 const peersWithLearner = [...basePeers, { id: 'local-a1', learner: true }];
 const l1 = { ...n1, status: { ...n1.status, peers: peersWithLearner } };
 const learnerRes = canDeleteLocalNode([l1, n2, n3, local], 'local-a1');
 assert.equal(learnerRes.allowed, true);
 assert.equal(learnerRes.needsMembershipRemove, true);

 // Admitted local voter blocked if remaining voters would lack quorum.
 const peersWithVoter = [...basePeers, { id: 'local-a1', learner: false }];
 const lv1 = { ...n1, status: { ...n1.status, peers: peersWithVoter } };
 const n2Down = { peer: { id: '2' } };
 const n3Down = { peer: { id: '3' } };
 const blocked = canDeleteLocalNode([lv1, n2Down, n3Down, local], 'local-a1');
 assert.equal(blocked.allowed, false);
 assert.equal(blocked.needsMembershipRemove, true);

 // No confirmed leader blocks deleting an active member until leader recovers.
 const noLeader = canDeleteLocalNode([{ peer: { id: '2' }, status: { role: 'follower', term: 2, peers: peersWithVoter } }, local], 'local-a1');
 assert.equal(noLeader.allowed, false);
});
