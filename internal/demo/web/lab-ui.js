'use strict';
(function () {
 let capabilities = { local_processes: false };
 let lastReport = null;

 function fmtMs(ns) {
  if (!ns || ns <= 0) return '0.00 ms';
  return `${(ns / 1000000).toFixed(2)} ms`;
 }

 async function loadCapabilities() {
  try {
   capabilities = await request('cluster/capabilities');
  } catch (_) {
   capabilities = { local_processes: false };
  }
  const note = $('fault-capability-note'), tBadge = $('fault-transport-badge');
  const netBtns = ['fault-isolate-btn', 'fault-heal-all', 'fault-apply-net'].map(id => $(id)).filter(Boolean);
  if (capabilities.fault_injection) {
   if (note) note.textContent = 'Network experiments are enabled. Applying a rule replaces the previous rule on the selected node.';
   if (tBadge) { tBadge.textContent = 'Enabled'; tBadge.className = 'status-tag passed'; }
   netBtns.forEach(b => b.disabled = false);
  } else {
   if (note) note.textContent = 'To enable network experiments, launch the local demo with RAFTKV_DEMO_FAULTS=1.';
   if (tBadge) { tBadge.textContent = 'Disabled'; tBadge.className = 'status-tag draft'; }
   netBtns.forEach(b => b.disabled = true);
  }
  if ($('verify-backend-cap')) {
   $('verify-backend-cap').textContent = capabilities.verification_suite ? 'Live + Backend Suite' : 'Live Checks (Phase 6 suite pending)';
  }
 }

 async function applyFault(action) {
  const out = $('fault-feedback');
  const node = $('fault-target-node').value;
  const ttl = Number($('fault-ttl').value);
  const data = {action};
  if (action !== 'heal') {
   if (!node || !Number.isInteger(ttl) || ttl < 1 || ttl > 120) {
    out.textContent = 'Select a node and a duration between 1 and 120 seconds.';
    return;
   }
   Object.assign(data, {node, ttl_seconds: ttl});
  }
  if (action === 'shape') Object.assign(data, {peer: $('fault-peer').value, delay_ms: Number($('fault-delay-ms').value), jitter_ms: Number($('fault-jitter').value), drop_percent: Number($('fault-drop-pct').value)});
  try {
   await request('cluster/faults', data);
   out.textContent = action === 'heal' ? 'All configured nodes acknowledged Heal.' : `${node} acknowledged ${action} for ${ttl} seconds.`;
   if (typeof refreshCluster === 'function') await refreshCluster();
  } catch (err) { out.textContent = err.message; }
 }
 $('fault-partition-form').onsubmit = e => { e.preventDefault(); applyFault('partition'); };
 $('fault-link-form').onsubmit = e => { e.preventDefault(); applyFault('shape'); };
 $('fault-heal-all').onclick = () => applyFault('heal');

 function renderFaultView(rows) {
  const procBox = $('fault-process-list'), impact = $('fault-impact-summary');
  if (procBox) {
   procBox.replaceChildren();
   const managed = (rows || []).filter(r => r.managed);
   if (managed.length === 0) {
    procBox.append(clusterText('p', 'No console-managed managed nodes yet. Use "Create node" in Live cluster to create crash/restartable nodes.', 'subdued'));
   } else {
    for (const r of managed) {
     const item = document.createElement('div');
     item.className = 'inline-actions';
     item.style.marginBottom = '10px';
     item.append(clusterText('strong', `${r.peer.id} (${r.status ? r.status.role : 'offline'})`, 'mono'));
     for (const act of ['crash', 'restart']) {
      const btn = clusterText('button', act === 'crash' ? 'Crash process' : 'Restart process', 'button secondary');
      btn.type = 'button';
      btn.onclick = () => processAction(r.peer.id, act);
      item.append(btn);
     }
     procBox.append(item);
    }
   }
  }
  if (impact) {
   const s = summarizeCluster(rows || []);
   const offline = (rows || []).filter(r => !r.status).map(r => r.peer.id);
   const partitioned = (rows || []).filter(r => r.status && isFullPartition(r)).map(r => r.peer.id);
   const faultRows = (rows || []).filter(r => r.status && r.fault?.active);
   const rpcErrs = (window.recentClusterEvents || []).filter(ev => ev.type === 'rpc_error' || ev.type === 'bridge_peer_unreachable').slice(-5);
   impact.replaceChildren();
   impact.append(clusterText('p', s.message));
   impact.append(clusterText('p', `Offline processes: ${offline.length ? offline.join(', ') : 'none'} · Partitioned (online): ${partitioned.length ? partitioned.join(', ') : 'none'}`, 'mono subdued'));
   if (faultRows.length > 0) {
    for (const r of faultRows) {
     const f = r.fault;
     const secs = Math.max(1, Math.ceil((f.remaining_ms || 0) / 1000));
     const desc = `${r.peer.id}: ${f.action.toUpperCase()}${f.peer ? ' -> ' + f.peer : ' (all peers)'}` +
      (f.delay_ms || f.jitter_ms ? ` · delay ${f.delay_ms || 0}ms ±${f.jitter_ms || 0}ms` : '') +
      (f.drop_percent ? ` · ${f.drop_percent}% drop` : '') + ` · ${secs}s left`;
     impact.append(clusterText('div', desc, 'mono'));
    }
   } else {
    impact.append(clusterText('p', 'Active fault rules: none', 'mono subdued'));
   }
   if (rpcErrs.length > 0) {
    for (const e of rpcErrs) impact.append(clusterText('div', `${e.node_id} · ${e.type} · ${e.error || ''}`, 'mono subdued'));
   }
  }
 }

 async function refreshPerformance() {
  const rows = clusterRows || [];
  const tbody = $('perf-node-table');
  if (tbody) {
   tbody.replaceChildren();
   for (const r of rows) {
    const tr = document.createElement('tr'), d = r.diagnostics, s = r.status;
    tr.append(
     clusterText('td', r.peer.id, 'mono'),
     clusterText('td', s ? s.role : 'offline'),
     clusterText('td', d?.commit_latency ? fmtMs(d.commit_latency.avg_ns) : '—', 'mono'),
     clusterText('td', d?.wal_append ? fmtMs(d.wal_append.avg_ns) : '—', 'mono'),
     clusterText('td', d?.wal_hard_state ? fmtMs(d.wal_hard_state.avg_ns) : '—', 'mono'),
     clusterText('td', d?.snapshot_duration ? fmtMs(d.snapshot_duration.avg_ns) : '—', 'mono'),
     clusterText('td', d?.election_duration ? fmtMs(d.election_duration.last_ns) : '—', 'mono'),
     clusterText('td', d ? `${d.append_entries_sent ?? 0} / ${d.append_entries_failed ?? 0}` : '—', 'mono')
    );
    tbody.append(tr);
   }
  }
  const leaderDiag = summarizeCluster(rows).leader?.diagnostics;
  if ($('perf-wal-commit')) {
   $('perf-wal-commit').textContent = leaderDiag
    ? `${fmtMs(leaderDiag.commit_latency?.avg_ns)} / ${fmtMs(leaderDiag.wal_append?.avg_ns)}`
    : '—';
  }
  try {
   const trRes = await request('cluster/traces?limit=80');
   const traces = (trRes.traces || []).filter(t => t.finished_at && t.total_duration_ns > 0);
   const stats = computePercentiles(traces.map(t => t.total_duration_ns));
   if ($('perf-p50-p95')) $('perf-p50-p95').textContent = stats.count > 0 ? `${fmtMs(stats.p50Ns)} / ${fmtMs(stats.p95Ns)}` : '—';
   if ($('perf-trace-count')) $('perf-trace-count').textContent = `${stats.count} completed traces (P99 ${fmtMs(stats.p99Ns)})`;
   renderLatencyChart(traces.slice(0, 24).reverse());
  } catch (_) {}
 }

 function renderLatencyChart(traces) {
  const svg = $('perf-latency-chart');
  if (!svg) return;
  svg.replaceChildren();
  if (!traces || traces.length === 0) {
   const t = document.createElementNS('http://www.w3.org/2000/svg', 'text');
   t.setAttribute('x', '280'); t.setAttribute('y', '105'); t.setAttribute('text-anchor', 'middle');
   t.setAttribute('fill', '#64748b'); t.setAttribute('font-size', '13');
   t.textContent = 'Run commands or workload probe to record trace latencies.';
   svg.append(t);
   return;
  }
  const maxMs = Math.max(1, ...traces.map(t => t.total_duration_ns / 1000000));
  const w = 520, h = 150, barW = Math.max(6, Math.floor(w / traces.length) - 4);
  traces.forEach((tr, i) => {
   const ms = tr.total_duration_ns / 1000000;
   const bh = Math.max(4, Math.round((ms / maxMs) * h));
   const rect = document.createElementNS('http://www.w3.org/2000/svg', 'rect');
   rect.setAttribute('x', String(24 + i * (barW + 4)));
   rect.setAttribute('y', String(170 - bh));
   rect.setAttribute('width', String(barW));
   rect.setAttribute('height', String(bh));
   rect.setAttribute('rx', '2');
   rect.setAttribute('fill', tr.outcome === 'committed' ? '#167953' : '#b45309');
   const title = document.createElementNS('http://www.w3.org/2000/svg', 'title');
   title.textContent = `${tr.method} ${tr.key}: ${ms.toFixed(2)} ms (${tr.outcome})`;
   rect.append(title);
   svg.append(rect);
  });
 }

 $('perf-refresh')?.addEventListener('click', refreshPerformance);
 $('perf-workload-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const leader = summarizeCluster(clusterRows || []).leader;
  if (!leader) { toast('No leader available for workload probe.', true); return; }
  const mix = $('perf-mix').value;
  const count = Math.min(100, Math.max(1, parseInt($('perf-count').value, 10) || 10));
  const conc = Math.min(8, Math.max(1, parseInt($('perf-concurrency').value, 10) || 1));
  const btn = $('perf-run-btn'), status = $('perf-run-status');
  btn.disabled = true; status.textContent = 'Running real measured workload…';
  const durations = [];
  let errors = 0, idx = 0;
  const start = performance.now();

  async function worker() {
   while (idx < count) {
    const i = idx++;
    const pairSlot = mix === 'put_get' ? Math.floor(i / 2) % 10 : i % 10;
    const key = `perf-probe-${pairSlot}`;
    const op = mix === 'get_only' ? 'GET' : mix === 'put_only' ? 'PUT' : (i % 2 === 0 ? 'PUT' : 'GET');
    const t0 = performance.now();
    try {
     const resp = await fetch('/demo/api/cluster/command', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ node: leader.peer.id, operation: op, key, value: op === 'PUT' ? 'measured-payload' : '' }),
      signal: AbortSignal.timeout(10000)
     });
     if (resp.ok || (op === 'GET' && resp.status === 404)) {
      durations.push((performance.now() - t0) * 1000000);
     } else {
      errors++;
     }
    } catch (_) { errors++; }
   }
  }
  await Promise.all(Array.from({ length: conc }, () => worker()));
  const elapsedSec = Math.max(0.001, (performance.now() - start) / 1000);
  const stats = computePercentiles(durations);
  const rps = (durations.length / elapsedSec).toFixed(1);
  if ($('perf-throughput')) $('perf-throughput').textContent = `${rps} req/s`;
  if ($('perf-workload-note')) $('perf-workload-note').textContent = `${durations.length} ok, ${errors} err · P50 ${fmtMs(stats.p50Ns)} · P95 ${fmtMs(stats.p95Ns)}`;
  status.textContent = `Completed ${count} ops in ${elapsedSec.toFixed(2)}s (${rps} req/s, ${errors} errors).`;
  btn.disabled = false;
  await refreshPerformance();
 });

 function renderBackendVerifyResults(rep) {
 const box = $('verify-sim-results'), st = $('verify-sim-status'), tel = $('verify-sim-telemetry');
 if (!rep) return;
 if (st) {
  st.textContent = `${rep.overall} (${rep.passed_count}/${rep.total_count} · ${rep.duration_ms} ms)`;
  st.className = 'status-tag ' + (rep.overall === 'PASSED' ? 'passed' : 'failed');
 }
 if (tel && rep.simulation) {
  const s = rep.simulation;
  tel.textContent = `Seed ${s.seed} · ${s.rounds} rounds · ${s.ticks_executed} ticks · max term ${s.highest_term} · ${s.proposals_committed}/${s.proposals_attempted} commits · ${s.partitions_injected} partitions · ${s.packets_dropped} drops · ${s.restarts_executed} restarts · ${s.snapshots_installed} snapshots · ${s.safety_checks_run} safety audits`;
 }
 if (!box) return;
 box.replaceChildren();
 for (const c of (rep.checks || [])) {
  const row = document.createElement('div'); row.className = 'verify-row';
  const badgeCls = c.passed ? 'ok' : 'err';
  row.append(
   clusterText('strong', `${c.name} [${c.category}]`),
   clusterText('span', c.passed ? 'PASS' : 'FAIL', 'badge ' + badgeCls),
   clusterText('span', `${c.duration_ms ?? 0} ms`, 'mono subdued'),
   clusterText('span', c.passed ? c.evidence : (c.error || c.evidence), 'subdued')
  );
  box.append(row);
 }
}

function renderVerifyResults(report) {
  const box = $('verify-results'), overall = $('verify-overall'), pre = $('verify-report-preview');
  if (!box) return;
  box.replaceChildren();
  for (const c of report.checks) {
   const row = document.createElement('div'); row.className = 'verify-row';
   const cls = c.status === 'PASS' ? 'ok' : c.status === 'SKIP' ? 'warn' : 'err';
   row.append(
    clusterText('strong', c.name),
    clusterText('span', c.status, 'badge ' + cls),
    clusterText('span', `${c.durationMs} ms`, 'mono subdued'),
    clusterText('span', c.evidence, 'subdued')
   );
   box.append(row);
  }
  if (overall) {
   overall.textContent = `${report.overall} (${report.passedCount}/${report.totalCount})`;
   overall.className = 'status-tag ' + (report.overall === 'PASSED' ? 'passed' : 'failed');
  }
  if (pre) pre.textContent = formatVerificationReportMarkdown(report);
  $('verify-export-json').disabled = false;
  $('verify-export-md').disabled = false;
 }

 $('verify-run-all')?.addEventListener('click', async () => {
  const btn = $('verify-run-all'); btn.disabled = true;
  const checks = [];
  const add = async (name, fn) => {
   const t0 = performance.now();
   try {
    const res = await fn();
    checks.push({ name, status: res.status || 'PASS', durationMs: Math.round(performance.now() - t0), evidence: res.evidence });
   } catch (err) {
    checks.push({ name, status: 'FAIL', durationMs: Math.round(performance.now() - t0), evidence: err.message });
   }
  };

  await refreshCluster();
  const rows = clusterRows || [];

  await add('1. Election Safety (Single Leader / Term)', async () => {
   const res = checkElectionSafety(rows);
   if (!res.ok) throw new Error('Multiple leaders observed: ' + JSON.stringify(res.conflicts));
   if (!res.summary.leader) throw new Error(res.summary.message);
   return { evidence: `Leader ${res.summary.leader.peer.id} at term ${res.summary.leader.status.term}; ${res.observedCount} nodes checked.` };
  });

  await add('2. Log Matching (Committed Prefix)', async () => {
   const online = rows.filter(r => r.status);
   const logs = await Promise.all(online.map(r => request(`cluster/logs?node=${encodeURIComponent(r.peer.id)}&limit=100`)));
   const res = checkLogMatching(logs);
   if (!res.ok) throw new Error(`Log mismatch at index ${res.mismatches[0].index}`);
   return { evidence: `Verified ${res.checkedIndices} committed indices match across ${res.checkedNodes} nodes.` };
  });

  await add('3. Consensus CRUD + Trace Pipeline', async () => {
   const leader = summarizeCluster(rows).leader;
   if (!leader) throw new Error('No confirmed leader');
   const key = 'verify-' + Date.now();
   const val = 'ok-' + Math.random().toString(36).slice(2, 8);
   const putRes = await requestDetailed('cluster/command', { node: leader.peer.id, operation: 'PUT', key, value: val });
   const getRes = await request('cluster/command', { node: leader.peer.id, operation: 'GET', key });
   if (!getRes.found || getRes.value !== val) throw new Error('Readback value mismatch');
   await request('cluster/command', { node: leader.peer.id, operation: 'DELETE', key });
   const delCheck = await fetch('/demo/api/cluster/command', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ node: leader.peer.id, operation: 'GET', key }),
    signal: AbortSignal.timeout(10000)
   });
   if (delCheck.status !== 404) throw new Error(`Expected GET 404 after DELETE, got HTTP ${delCheck.status}`);
   let traceInfo = '';
   if (putRes.requestId) {
    await new Promise(r => setTimeout(r, 120));
    const tr = await request(`cluster/traces?request_id=${encodeURIComponent(putRes.requestId)}`);
    const stages = tr.traces?.[0]?.stages?.map(s => s.stage) || [];
    traceInfo = ` · Trace ${putRes.requestId} stages=[${stages.join('→')}]`;
   }
   return { evidence: `PUT/GET/DELETE/404 verified for ${key}${traceInfo}` };
  });

  await add('4. Replication Progress & Catch-up', async () => {
   const leader = summarizeCluster(rows).leader;
   if (!leader) throw new Error('No confirmed leader');
   const targetCommit = leader.status.commit_index;
   const admitted = leader.status.peers.map(p => p.id);
   const deadline = Date.now() + 4000;
   let behind = admitted;
   while (Date.now() < deadline) {
    await refreshCluster();
    behind = admitted.filter(id => {
     const s = (clusterRows || []).find(r => r.peer.id === id)?.status;
     return !s || s.last_applied < targetCommit;
    });
    if (behind.length === 0) break;
    await new Promise(r => setTimeout(r, 150));
   }
   if (behind.length > 0) throw new Error(`Nodes behind commit ${targetCommit}: ${behind.join(', ')}`);
   return { evidence: `All ${admitted.length} admitted nodes applied through commit index ${targetCommit}.` };
  });

  await add('5. WAL & Snapshot Telemetry Integrity', async () => {
   const online = rows.filter(r => r.status);
   const wals = await Promise.all(online.map(r => request(`cluster/wal?node=${encodeURIComponent(r.peer.id)}`)));
   for (const item of wals) {
    if (item.wal?.magic_header !== 'RAFTKV01') throw new Error('Unexpected WAL magic header');
    if (item.wal?.poisoned) throw new Error(`WAL poisoned on ${item.wal?.dir}`);
   }
   return { evidence: `Verified RAFTKV01 header & healthy unpoisoned WAL on ${wals.length} nodes.` };
  });

  await add('6. Storage & Durability Verification Suite (Phase 5)', async () => {
   if (!capabilities.storage_verification) {
    return { status: 'SKIP', evidence: 'Backend storage verification endpoint disabled.' };
   }
   const rep = await request('cluster/storage/verify', {});
   if (rep.overall !== 'PASSED' || rep.passed_count !== rep.total_count) {
    throw new Error(`Storage suite failed: ${rep.passed_count}/${rep.total_count}`);
   }
   return { evidence: `Passed ${rep.passed_count}/${rep.total_count} isolated WAL/partial-write/corruption/snapshot/compaction/crash checks in ${rep.duration_ms} ms.` };
  });

  let backendReport = null;
  await add('7. Backend Simulation & 11-Property Suite (Phase 6)', async () => {
   if (!capabilities.verification_suite) {
    return { status: 'SKIP', evidence: 'Backend simulator/storage suite endpoint activates in Phase 6.' };
   }
   const seed = Number($('verify-sim-seed')?.value) || 20261204;
   const rounds = Math.min(80, Math.max(4, Number($('verify-sim-rounds')?.value) || 16));
   backendReport = await request('cluster/verify', { seed, rounds, drop_rate_pct: 15 });
   renderBackendVerifyResults(backendReport);
   if (backendReport.overall !== 'PASSED' || backendReport.passed_count !== backendReport.total_count) {
    throw new Error(`Backend suite failed: ${backendReport.passed_count}/${backendReport.total_count}`);
   }
   const sim = backendReport.simulation || {};
   return {
    evidence: `Passed ${backendReport.passed_count}/${backendReport.total_count} checks (seed ${backendReport.seed}, ${sim.ticks_executed ?? 0} ticks, ${sim.safety_checks_run ?? 0} safety audits) in ${backendReport.duration_ms} ms.`
   };
  });

  const failed = checks.some(c => c.status === 'FAIL');
  const passedCount = checks.filter(c => c.status === 'PASS').length;
  lastReport = {
   generatedAt: new Date().toISOString(),
   overall: failed ? 'FAILED' : 'PASSED',
   passedCount,
   totalCount: checks.length,
   clusterSummary: summarizeCluster(clusterRows || []).message,
   checks,
   backend: backendReport
  };
  renderVerifyResults(lastReport);
  btn.disabled = false;
 });

 $('verify-run-backend')?.addEventListener('click', async () => {
  const btn = $('verify-run-backend'), st = $('verify-sim-status');
  btn.disabled = true;
  if (st) { st.textContent = 'Running...'; st.className = 'status-tag'; }
  try {
   const seed = Number($('verify-sim-seed')?.value) || 20261204;
   const rounds = Math.min(80, Math.max(4, Number($('verify-sim-rounds')?.value) || 16));
   const rep = await request('cluster/verify', { seed, rounds, drop_rate_pct: 15 });
   renderBackendVerifyResults(rep);
   if (lastReport) {
    lastReport.backend = rep;
   } else {
    lastReport = {
     generatedAt: rep.generated_at || new Date().toISOString(),
     overall: rep.overall,
     passedCount: rep.passed_count,
     totalCount: rep.total_count,
     clusterSummary: summarizeCluster(clusterRows || []).message,
     checks: (rep.checks || []).map(c => ({
      name: c.name,
      status: c.passed ? 'PASS' : 'FAIL',
      durationMs: c.duration_ms ?? 0,
      evidence: c.passed ? c.evidence : (c.error || c.evidence)
     })),
     backend: rep
    };
   }
   const pre = $('verify-report-preview');
   if (pre) pre.textContent = formatVerificationReportMarkdown(lastReport);
   if ($('verify-export-json')) $('verify-export-json').disabled = false;
   if ($('verify-export-md')) $('verify-export-md').disabled = false;
  } catch (err) {
   if (st) { st.textContent = 'FAILED: ' + err.message; st.className = 'status-tag failed'; }
  } finally {
   btn.disabled = false;
  }
 });

 function downloadText(name, mime, text) {
  const url = URL.createObjectURL(new Blob([text], { type: mime }));
  const a = document.createElement('a'); a.href = url; a.download = name; a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
 }
 $('verify-export-json')?.addEventListener('click', () => {
  if (lastReport) downloadText('raftkv-verification-report.json', 'application/json', JSON.stringify(lastReport, null, 2));
 });
 $('verify-export-md')?.addEventListener('click', () => {
  if (lastReport) downloadText('raftkv-verification-report.md', 'text/markdown', formatVerificationReportMarkdown(lastReport));
 });

 window.addEventListener('raftkv:clusterupdate', ev => {
  const rows = ev.detail?.rows || [];
  renderFaultView(rows);
  if (!$('view-performance')?.hidden) refreshPerformance();
 });
 window.addEventListener('raftkv:viewchange', ev => {
  if (ev.detail?.view === 'faults') renderFaultView(clusterRows || []);
  if (ev.detail?.view === 'performance') refreshPerformance();
 });

 loadCapabilities();
})();
